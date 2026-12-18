use crate::result::Result;
use crate::runtime::{Channel, Context, FromSystem, System as SystemState};
use crate::serde::de::DeserializeOwned;

/// Extracts the global system state managed by the [Worker](`crate::worker::Worker`)
///
/// This extractor is useful for Jobs that need to *peek* into another part of the system state
/// outside the scope given by the assigned path. Note that using this extractor makes the Job not
/// able to run concurrently.
///
/// # Example
///
/// ```rust,no_run
/// use mahler::{
///     state::State,
///     extract::System,
///     job::update,
///     worker::{Worker, Ready}
/// };
///
/// #[derive(State)]
/// struct SystemState {/* ... */};
///
/// fn accessing_global_state(System(state): System<SystemState>) {
///     // ...
/// }
///
/// let worker: Worker<SystemState, Ready> = Worker::new()
///     .job("/{foo}/{bar}", update(accessing_global_state))
///     .initial_state(SystemState {/* ... */})
///     .unwrap();
/// ```
///
/// # Errors
///
/// Initializing the extractor will fail if the worker state cannot be deserialized into type
/// `<S>`.
#[derive(Debug, Clone)]
pub struct System<S>(pub S);

impl<S: DeserializeOwned> FromSystem for System<S> {
    fn from_system(system: &SystemState, _: &Context, _: &Channel) -> Result<Self> {
        super::deserialize(system.inner_state()).map(Self)
    }

    // The System extractor allows a handler to read from anywhere
    // in the state, breaking the scoping of the handler and preventing
    // concurrency
    fn is_scoped() -> bool {
        false
    }
}
