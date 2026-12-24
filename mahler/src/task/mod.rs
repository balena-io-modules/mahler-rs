//! Types and traits for declaring and operating with Tasks
mod effect;
mod handler;
mod into_result;
mod io;

use std::fmt::{self, Display};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tracing::warn;

use crate::description::{DescribeFn, Description};
use crate::error::Error;
use crate::json::{Patch, Path};
use crate::result::Result;
use crate::runtime::{Channel, Context, System};
use crate::serde::Serialize;

pub(crate) use into_result::*;

pub use crate::runtime::Id;
pub use handler::*;
pub use io::*;

// Re-export the enforce macro
pub use crate::enforce;

pub mod prelude {
    //! Core types and traits for setting up tasks
    pub use super::handler::*;
    pub use super::io::*;
    pub use super::Task;
    pub use crate::enforce;
}

type ActionOutput = Pin<Box<dyn Future<Output = Result<Patch>> + Send>>;
type DryRun = Arc<dyn Fn(&System, &Context) -> Result<Patch> + Send + Sync>;
type Run = Arc<dyn Fn(&System, &Context) -> ActionOutput + Send + Sync>;
type Expand = Arc<dyn Fn(&System, &Context) -> Result<Vec<Task>> + Send + Sync>;

#[derive(Clone)]
enum Kind {
    /// An atomic task
    Action {
        /// Whether the action only accesses the state at its own path
        scoped: bool,
        dry_run: DryRun,
        run: Run,
    },
    /// A compound task, i.e. a task that can be expanded into child tasks
    Method { expand: Expand },
}

/// The application of a [`Handler`] to a context
///
/// A task is either atomic (an action), or compound (a method), that
/// expands into other tasks.
#[derive(Clone)]
pub struct Task {
    id: Id,
    context: Context,
    describe: DescribeFn,
    kind: Kind,
}

impl fmt::Debug for Task {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(if self.is_method() { "Method" } else { "Action" })
            .field("id", &self.id)
            .field("context", &self.context)
            .finish()
    }
}

fn default_description(id: Id, ctx: &Context) -> String {
    format!("{}({})", id, ctx.path)
}

impl Task {
    fn new(id: Id, kind: Kind) -> Self {
        Self {
            id,
            context: Context::default(),
            describe: Arc::new(move |context: &Context| Ok(default_description(id, context))),
            kind,
        }
    }

    pub(crate) fn action<H, T>(handler: H, scoped: bool) -> Self
    where
        H: Handler<T, Patch>,
    {
        let dry_run_handler = handler.clone();
        Self::new(
            handler.id(),
            Kind::Action {
                scoped,
                dry_run: Arc::new(move |system: &System, context: &Context| {
                    dry_run_handler.call(system, context).pure()
                }),
                run: Arc::new(move |system: &System, context: &Context| {
                    Box::pin(handler.call(system, context).run())
                }),
            },
        )
    }

    pub(crate) fn method<H, T>(handler: H) -> Self
    where
        H: Handler<T, Vec<Task>>,
    {
        Self::new(
            handler.id(),
            Kind::Method {
                expand: Arc::new(move |system: &System, context: &Context| {
                    handler.call(system, context).pure()
                }),
            },
        )
    }

    /// Get the unique identifier for the task
    ///
    /// The task id is the [`Handler`] type name
    pub fn id(&self) -> Id {
        self.id
    }

    /// Return true if the task is a method
    pub fn is_method(&self) -> bool {
        matches!(self.kind, Kind::Method { .. })
    }

    pub(crate) fn context(&self) -> &Context {
        &self.context
    }

    pub(crate) fn context_mut(&mut self) -> &mut Context {
        &mut self.context
    }

    /// Get the task operational domain, i.e. the path the task modifies/accesses
    ///
    /// Unscoped actions and methods may access the whole state, so their domain is the root
    pub(crate) fn domain(&self) -> Path {
        match self.kind {
            Kind::Action { scoped: true, .. } => self.context.path.clone(),
            _ => Path::default(),
        }
    }

    /// Simulate the effect of the action on the system
    pub(crate) fn dry_run(&self, system: &System) -> Result<Patch> {
        debug_assert!(matches!(&self.kind, Kind::Action { .. }));
        match &self.kind {
            Kind::Action { dry_run, .. } => dry_run(system, &self.context),
            Kind::Method { .. } => Err(Error::internal(format!("{self} is not an action"))),
        }
    }

    /// Run the action on the system and return a list of changes
    pub(crate) async fn run(&self, system: &System, channel: Channel) -> Result<Patch> {
        debug_assert!(matches!(&self.kind, Kind::Action { .. }));
        match &self.kind {
            Kind::Action { run, .. } => {
                let context = self.context.clone().with_channel(channel);
                run(system, &context).await
            }
            Kind::Method { .. } => Err(Error::internal(format!("{self} is not an action"))),
        }
    }

    /// Expand the method into its component tasks
    pub(crate) fn expand(&self, system: &System) -> Result<Vec<Task>> {
        debug_assert!(matches!(&self.kind, Kind::Method { .. }));
        match &self.kind {
            Kind::Method { expand } => expand(system, &self.context),
            Kind::Action { .. } => Err(Error::internal(format!("{self} is not a method"))),
        }
    }

    /// Set a target for the task
    ///
    /// This returns a result with an error if the serialization of the target fails
    pub fn try_target<S: Serialize>(mut self, target: S) -> Result<Self> {
        self.context.target_override = Some(serde_json::to_value(target)?);
        Ok(self)
    }

    /// Set a target for the task
    ///
    /// # Panics
    ///
    /// This function will panic if the serialization of the target fails
    ///
    /// ```rust
    /// use mahler::task::Handler;
    ///
    /// fn foo() {}
    ///
    /// let task = foo.into_task().with_target(10);
    /// ```
    pub fn with_target<S: Serialize>(self, target: S) -> Self {
        self.try_target(target)
            .expect("task target should be serializable")
    }

    /// Set an argument for the task
    ///
    /// ```rust
    /// use mahler::task::Handler;
    ///
    /// fn foo() {}
    ///
    /// // Assign the value of the `foo` path argument to the task.
    /// let task = foo.into_task().with_arg("foo", "123");
    /// ```
    pub fn with_arg(mut self, key: impl AsRef<str>, value: impl Into<String>) -> Self {
        self.context = self.context.with_arg(key, value);
        self
    }

    /// Set a path for the task
    ///
    /// This is called by the planner, the path is obtained by finding the task by id on the
    /// planner domain and replacing the arguments set by the user
    pub(crate) fn with_path(mut self, path: impl AsRef<str>) -> Self {
        self.context = self.context.with_path(path);
        self
    }

    /// Set a context for the task
    pub(crate) fn with_context(self, context: Context) -> Self {
        Self { context, ..self }
    }

    /// Set a description for the task
    ///
    /// Task descriptions are set via [Job::with_description](`crate::job::Job::with_description`)
    /// or [Handler::with_description](`crate::task::Handler::with_description`)
    pub(crate) fn with_description<D, T>(self, description: D) -> Self
    where
        D: Description<T>,
    {
        Self {
            describe: Arc::new(move |ctx| description.call(ctx)),
            ..self
        }
    }
}

impl Display for Task {
    /// Human readable description for the Task
    ///
    /// The description will be obtained from the [`Description`] handler set by calling
    /// [Job::with_description](`crate::job::Job::with_description`). If no description is set it defaults to `<task.id>(<task.path>)`
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        (self.describe)(&self.context)
            .inspect_err(|e| warn!("failed to expand description for task {}: {}", self.id, e))
            .unwrap_or_else(|_| default_description(self.id, &self.context))
            .fmt(f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use pretty_assertions::assert_eq;
    use serde::{Deserialize, Serialize};
    use serde_json::{from_value, json};
    use std::collections::HashMap;
    use thiserror::Error;
    use tokio::time::{sleep, Duration};

    use crate::error::ErrorKind;
    use crate::extract::{System as Sys, Target, View};
    use crate::runtime::System;
    use crate::state::State;

    #[derive(Error, Debug)]
    #[error("some error happened")]
    struct SomeError;

    fn plus_one(mut counter: View<i32>, Target(tgt): Target<i32>) -> View<i32> {
        if *counter < tgt {
            *counter += 1;
        }

        // Update implements IntoResult
        counter
    }

    fn plus_one_async_with_effect(mut counter: View<i32>, Target(tgt): Target<i32>) -> IO<i32> {
        if *counter < tgt {
            *counter += 1;
        }

        with_io(counter, |counter| async {
            sleep(Duration::from_millis(10)).await;
            Ok(counter)
        })
    }

    fn plus_one_async_with_error(
        mut counter: View<i32>,
        Target(tgt): Target<i32>,
    ) -> IO<i32, SomeError> {
        if *counter < tgt {
            *counter += 1;
        }

        with_io(counter, |_| async {
            sleep(Duration::from_millis(10)).await;
            Err(SomeError)
        })
    }

    #[test]
    fn it_gets_metadata_from_function() {
        assert_eq!(plus_one.id().to_string(), "mahler::task::tests::plus_one");
    }

    #[test]
    fn identical_closures_have_different_ids() {
        let closure_a = |mut counter: View<i32>, Target(tgt): Target<i32>| -> View<i32> {
            if *counter < tgt {
                *counter += 1;
            }
            counter
        };
        let closure_b = |mut counter: View<i32>, Target(tgt): Target<i32>| -> View<i32> {
            if *counter < tgt {
                *counter += 1;
            }
            counter
        };

        // Each closure is a distinct type in Rust, so TypeId-based Id must differ
        assert_ne!(closure_a.id(), closure_b.id());
    }

    #[test]
    fn it_allows_to_describe_a_task() {
        let task = plus_one.into_task().with_description(|| "+1");
        assert_eq!(task.to_string(), "+1");

        let task = plus_one
            .into_task()
            .with_description(|Target(tgt): Target<i32>| format!("+1 until {tgt}"));

        // The target has not been assigned so the default description is returned
        assert_eq!(task.to_string(), "mahler::task::tests::plus_one()");

        let task = task.with_target(2);
        // Now the description can be used
        assert_eq!(task.to_string(), "+1 until 2");
    }

    #[test]
    fn it_identifies_task_scoping_based_on_args() {
        let task = plus_one.with_target(1);
        assert_eq!(task.with_path("/a").domain(), Path::from_static("/a"));

        #[derive(Serialize, Deserialize, Debug)]
        struct State {
            numbers: HashMap<String, i32>,
        }

        fn plus_one_sys(
            mut counter: View<i32>,
            Target(tgt): Target<i32>,
            Sys(_): Sys<State>,
        ) -> View<i32> {
            if *counter < tgt {
                *counter += 1;
            }

            // Update implements IntoResult
            counter
        }

        // The plus_one_sys uses the System extractor so
        // it is not scoped
        let task = plus_one_sys.with_target(1);
        assert_eq!(task.with_path("/numbers/a").domain(), Path::default());
    }

    #[tokio::test]
    async fn it_runs_async_actions() {
        let system = System::try_from(0).unwrap();
        let task = plus_one.with_target(1);

        {
            // Run the action
            let changes = task.run(&system, Channel::default()).await.unwrap();

            // The referenced value was modified
            assert_eq!(
                changes,
                from_value::<Patch>(json!([
                  { "op": "replace", "path": "", "value": 1 },
                ]))
                .unwrap()
            );
        }
    }

    #[tokio::test]
    async fn it_allows_extending_actions_with_effect() {
        let system = System::try_from(0).unwrap();
        let task = plus_one_async_with_effect.with_target(1);

        {
            // Run the action
            let changes = task.run(&system, Channel::default()).await.unwrap();

            // The referenced value was modified
            assert_eq!(
                changes,
                from_value::<Patch>(json!([
                  { "op": "replace", "path": "", "value": 1 },
                ]))
                .unwrap()
            );
        }
    }

    #[tokio::test]
    async fn it_allows_actions_returning_runtime_errors() {
        let system = System::try_from(0).unwrap();
        let task = plus_one_async_with_error.with_target(1);

        {
            let res = task.run(&system, Channel::default()).await;
            assert!(res.is_err());
            assert_eq!(res.unwrap_err().to_string(), "some error happened");
        }
    }

    #[test]
    fn it_allows_to_dry_run_actions_returning_error() {
        let system = System::try_from(1).unwrap();
        let task = plus_one_async_with_error.with_target(2);

        {
            let changes = task.dry_run(&system).unwrap();
            assert_eq!(
                changes,
                from_value::<Patch>(json!([
                  { "op": "replace", "path": "", "value": 2 },
                ]))
                .unwrap()
            );
        }
    }

    #[test]
    fn it_allows_to_dry_run_pure_actions() {
        let system = System::try_from(1).unwrap();
        let task = plus_one.with_target(2);

        {
            let changes = task.dry_run(&system).unwrap();
            assert_eq!(
                changes,
                from_value::<Patch>(json!([
                  { "op": "replace", "path": "", "value": 2 },
                ]))
                .unwrap()
            );
        }
    }

    #[test]
    fn it_allows_to_dry_run_async_actions() {
        let system = System::try_from(1).unwrap();
        let task = plus_one_async_with_effect.with_target(2);

        {
            let changes = task.dry_run(&system).unwrap();
            assert_eq!(
                changes,
                from_value::<Patch>(json!([
                  { "op": "replace", "path": "", "value": 2 },
                ]))
                .unwrap()
            );
        }
    }

    // State needs to be clone in order for Target to implement IntoSystem
    #[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
    struct MySystem {
        counters: HashMap<String, i32>,
    }

    impl State for MySystem {
        type Target = Self;
    }

    fn update_counter(mut counter: View<i32>, tgt: Target<i32>) -> View<i32> {
        if *counter < *tgt {
            *counter += 1;
        }

        // Update implements IntoResult
        counter
    }

    fn remove_counter(counter: View<i32>) -> IO<Option<i32>> {
        with_io(counter, |counter| async move {
            // The IO operation still has access to the value before it is deleted
            assert_eq!(*counter, 1);
            Ok(counter)
        })
        .map(View::delete)
    }

    #[tokio::test]
    async fn it_allows_changing_the_view_type_after_io() {
        let state = MySystem {
            counters: [("a".to_string(), 1), ("b".to_string(), 0)].into(),
        };
        let system = System::try_from(state).unwrap();
        let task = remove_counter.into_task().with_path("/counters/a");
        let expected = from_value::<Patch>(json!([
          { "op": "remove", "path": "/counters/a" },
        ]))
        .unwrap();

        assert_eq!(task.dry_run(&system).unwrap(), expected);
        assert_eq!(
            task.run(&system, Channel::default()).await.unwrap(),
            expected
        );
    }

    #[tokio::test]
    async fn it_modifies_system_sub_elements() {
        let state = MySystem {
            counters: [("a".to_string(), 0), ("b".to_string(), 0)].into(),
        };

        let system = System::try_from(state).unwrap();
        let task = update_counter.with_target(2).with_path("/counters/a");

        {
            // Run the action
            let changes = task.run(&system, Channel::default()).await.unwrap();

            // Only the referenced value was modified
            assert_eq!(
                changes,
                from_value::<Patch>(json!([
                  { "op": "replace", "path": "/counters/a", "value": 1 },
                ]))
                .unwrap()
            );
        }
    }

    fn plus_two_with_option(counter: View<i32>, Target(tgt): Target<i32>) -> Option<[Task; 2]> {
        if tgt - *counter > 1 {
            return Some([
                plus_one.into_task().with_target(tgt),
                plus_one.into_task().with_target(tgt),
            ]);
        }

        None
    }

    #[test]
    fn it_catches_condition_failure_in_methods_returning_option() {
        let task = plus_two_with_option.with_target(1);
        let system = System::try_from(0).unwrap();

        {
            let res = task.expand(&system);
            assert!(res.is_err());
            let e = res.unwrap_err();

            assert_eq!(e.kind(), ErrorKind::ConditionNotMet);
        }
    }
}
