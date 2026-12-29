use std::ops::Deref;
use std::sync::Arc;

use crate::error::{Error, ErrorKind};
use crate::result::Result;
use crate::runtime::{Context, FromSystem, System};

/// Extracts a shared system resource
///
/// This extractor will look for a resource of type `<R>` for the [Worker](`crate::worker::Worker`) and
/// provides read-only access to the resource by dereferencing `Res<R>`.
///
/// Resources are not required for planning, so a worker can find workflows without its
/// resources configured (e.g. in tests). Only use the resource inside the IO part of a handler
/// (see [`with_io`](`crate::task::with_io`)). When the task runs, extraction fails if the resource is not configured.
///
/// # Example
///
/// Multiple `Res` extractors can be used in the same handler, but since `Worker` indexes resources
/// by `TypeId`, extracting the same resource twice will result in two references of the same
/// resource.
///
/// ```rust,no_run
/// use mahler::{
///     state::State,
///     extract::Res,
///     job::update,
///     worker::{Worker, Ready}
/// };
///
/// // A shared resource type
/// struct MyConnection {/* ... */};
///
/// // Another resource
/// struct MyConfig {/* ... */};
///
/// #[derive(State)]
/// struct SystemState {/* ... */};
///
/// fn multiple_resources(conn: Res<MyConnection>, config: Res<MyConfig>) {
///     // a reference to the resources configured in the Worker below
///     // can be access within the Job handler
/// }
///
/// let mut worker: Worker<SystemState, Ready> = Worker::new()
///     .job("/{foo}/{bar}", update(multiple_resources))
///     .resource(MyConnection {/* .. */})
///     .resource(MyConfig {/* .. */})
///     .initial_state(SystemState {/* ... */})
///     .unwrap();
/// ```
///
/// There is nothing that prevents you from making a resource editable behind a `RwLock` (for
/// instance), however, this may interfere with workflow execution.
///
/// ```rust,no_run
/// use tokio::sync::RwLock;
/// use std::ops::Deref;
/// use mahler::{
///     state::State,
///     extract::{View, Res},
///     task::{IO, with_io},
///     job::update,
///     worker::{Worker, Ready}
/// };
///
/// // An editable resource
/// struct MyConfig(RwLock<String>);
/// impl MyConfig {
///     pub fn new(s: impl Into<String>) -> Self {
///         MyConfig(RwLock::new(s.into()))
///     }
/// }
///
/// impl Deref for MyConfig {
///     type Target = RwLock<String>;
///
///     fn deref(&self) -> &Self::Target {
///         &self.0
///     }
/// }
///
/// #[derive(State)]
/// struct SystemState {/* ... */};
///
/// fn edit_resources(view: View<i32>, config: Res<MyConfig>) -> IO<i32> {
///     // update view
///     with_io(view, |view| async move {
///         // this is a valid use case but it may interfere with the workflow execution
///         // if there are multiple writers running concurrently
///         let mut conf = config.write().await;
///         *conf = String::from("bar");
///
///         Ok(view)
///     })
/// }
///
/// let worker: Worker<SystemState, Ready> = Worker::new()
///     .job("/{foo}/{bar}", update(edit_resources))
///     .resource(MyConfig::new("foo"))
///     .initial_state(SystemState {/* ... */})
///     .unwrap();
/// ```
#[derive(Debug)]
pub struct Res<R>(Option<Arc<R>>);

// derived Clone would require `R: Clone`, cloning the `Arc` does not
impl<R> Clone for Res<R> {
    fn clone(&self) -> Self {
        Res(self.0.clone())
    }
}

impl<R> Res<R> {
    /// Return a reference to the resource, or `None` if the resource is not
    /// configured on the Worker
    pub(crate) fn as_inner_ref(&self) -> Option<&R> {
        self.0.as_deref()
    }
}

impl<R> Deref for Res<R> {
    type Target = R;

    /// # Panics
    ///
    /// Panics if the resource is not configured on the Worker. This can only happen
    /// during planning.
    fn deref(&self) -> &R {
        self.as_inner_ref().unwrap_or_else(|| {
            panic!(
                "resource {} is not available, do NOT read resources during planning",
                std::any::type_name::<R>()
            )
        })
    }
}

/// Resources are not required for planning, so extraction only fails with
/// [`ErrorKind::MissingResource`] when the task runs and the resource was not
/// configured on the Worker.
impl<R: Send + Sync + 'static> FromSystem for Res<R> {
    fn from_system(system: &System, context: &Context) -> Result<Self> {
        let resource = system.resource::<R>();
        if resource.is_none() && context.is_running() {
            return Err(Error::new(
                ErrorKind::MissingResource,
                format!("no resource of type {}", std::any::type_name::<R>()),
            ));
        }
        Ok(Res(resource))
    }
}
