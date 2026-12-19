//! Automated planning and execution of task workflows

use std::borrow::Borrow;
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use async_stream::try_stream;
use jsonptr::{Pointer, PointerBuf};
use tokio::sync::RwLock;
use tokio_stream::{Stream, StreamExt, StreamMap};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, trace, warn, Instrument, Span};

use crate::dag::ExecutionStatus;
use crate::error::{AggregateError, Error, ErrorKind};
use crate::exception::Exception;
use crate::job::Job;
use crate::json::{
    children, Operation, OperationMatcher, Patch, PatchOperation, ReplaceOperation, Value,
};
use crate::result::Result;
use crate::runtime::{Context, Resources, System};
use crate::sensor::{Sensor, SensorBuilder, SensorRouter, SensorStream};
use crate::serde::{de::DeserializeOwned, Serialize};
use crate::state::State;
use crate::sync::{channel, WithAck};
use crate::task::{Id as TaskId, Task};

mod domain;
mod planner;
mod workflow;

use domain::Domain;

pub use workflow::{Ignored, Workflow};

/// Private supertrait to prevent [`IntoHook`] implementations outside the crate
mod sealed {
    pub trait Sealed<M> {}
}

/// Types that can be registered as a post-workflow [hook](`Worker::hook`)
///
/// This is implemented for any [Handler](`crate::task::Handler`), and for a
/// [Task](`crate::task::Task`), which allows assigning the hook a
/// [description](`crate::job::Description`).
pub trait IntoHook<M>: sealed::Sealed<M> {
    /// Create the [`none`](`crate::job::none`) job to register as a hook
    fn into_hook(self) -> Job;
}

impl<H, T, U> sealed::Sealed<(T, U)> for H where H: crate::task::Handler<T, U> {}

impl<H, T, U> IntoHook<(T, U)> for H
where
    H: crate::task::Handler<T, U>,
{
    fn into_hook(self) -> Job {
        crate::job::none(self)
    }
}

impl sealed::Sealed<()> for Task {}

impl IntoHook<()> for Task {
    fn into_hook(self) -> Job {
        Job::new(self, OperationMatcher::None)
    }
}

/// Events emitted during workflow execution
///
/// Yielded by the stream returned from [`Worker::run_workflow`].
#[derive(Debug)]
pub enum WorkerEvent<S> {
    /// State was updated after a task completed
    StateUpdated(S),
    /// Workflow execution terminated
    WorkflowFinished(WorkflowStatus),
}

/// Exit status from [`Worker::seek_target`]
#[derive(Debug)]
pub enum SeekStatus {
    NotFound,
    /// The workflow was executed successfully
    Success,
    /// An error happened while executing the workflow.
    Aborted(Vec<Error>),
}

impl PartialEq for SeekStatus {
    fn eq(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (SeekStatus::NotFound, SeekStatus::NotFound)
                | (SeekStatus::Success, SeekStatus::Success)
        )
    }
}

impl Eq for SeekStatus {}

impl From<WorkflowStatus> for SeekStatus {
    fn from(s: WorkflowStatus) -> Self {
        use WorkflowStatus::*;
        match s {
            Success => SeekStatus::Success,
            Aborted(errors) => SeekStatus::Aborted(errors),
        }
    }
}

/// Exit status from [`Worker::run_workflow`]
#[derive(Debug)]
pub enum WorkflowStatus {
    /// The workflow was executed successfully
    Success,
    /// An error happened while executing the workflow.
    Aborted(Vec<Error>),
}

impl PartialEq for WorkflowStatus {
    fn eq(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (WorkflowStatus::Success, WorkflowStatus::Success)
        )
    }
}

impl Eq for WorkflowStatus {}

/// Helper trait to implement the Typestate pattern for Worker
pub trait WorkerState {}

/// Initial state of a Worker
///
/// While in the `Uninitialized` state, jobs and resources may be
/// assigned to the Worker
#[derive(Clone)]
pub struct Uninitialized {
    domain: Domain,
    sensors: SensorRouter,
    resources: Resources,
    hooks: Vec<TaskId>,
}

/// Initialized worker state
///
/// This is the state where the `Worker` moves to after receiving an initial state.
///
/// At this point the Worker is ready to start seeking a target state
pub struct Ready {
    domain: Domain,
    system: System,
    sensor_router: SensorRouter,
    hooks: Vec<TaskId>,
    worker_id: u64,
}

impl WorkerState for Uninitialized {}
impl WorkerState for Ready {}

/// Core component for workflow generation and execution
///
/// Given a target to [`Worker::seek_target`], the `Worker` will look for a plan that takes the
/// system from the current state to the target and execute the plan (workflow).
///
/// # Worker setup
///
/// A worker may be in one of the following states
/// - `Uninitialized` is the initial state of the worker, while the worker is in this state, new
///   [jobs](`Worker::job`), [sensors](`Worker::sensor`), [exceptions](`Worker::exception`) and
///   [resources](`Worker::resource`) may be configured to the worker.
/// - `Ready` the `Worker` goes into this state when an [initial state](`Worker::initial_state`)
///   is provided.
///
/// # Ownership model
///
/// The `Worker<O, Ready>` is consumed by [`seek_target`](Worker::seek_target),
/// [`run_workflow`](Worker::run_workflow), and [`listen`](Worker::listen). This design ensures
/// that the worker's internal state remains consistent during workflow execution.
///
/// The `Worker<O, Uninitialized>` is [`Clone`], allowing a configured worker to be reused
/// with different initial states:
///
/// ```rust
/// # use mahler::state::State;
/// # use mahler::worker::{Worker, Uninitialized};
/// # use mahler::job::update;
/// # #[derive(State, Clone)] struct MyState;
/// # fn my_job() {/* .. */}
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// // Configure the worker once
/// let base: Worker<MyState, Uninitialized> = Worker::new()
///     .job("/", update(my_job));
///
/// // Clone and initialize with different states
/// let worker_a = base.clone().initial_state(MyState { /* .. */ })?;
/// let worker_b = base.clone().initial_state(MyState { /* .. */ })?;
/// # Ok(())
/// # }
/// ```
///
/// To perform sequential operations, create a new worker with the resulting state:
///
/// ```rust
/// # use mahler::state::State;
/// # use mahler::worker::Worker;
/// # #[derive(State, Clone)] struct MyState;
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let worker = Worker::new().initial_state(MyState { /* .. */ })?;
/// let (state, _) = worker.seek_target(MyStateTarget { /* .. */ }).await?;
///
/// // Create a new worker with the updated state
/// let worker = Worker::new().initial_state(state)?;
/// let (state, _) = worker.seek_target(MyStateTarget { /* .. */ }).await?;
/// # Ok(())
/// # }
/// ```
///
/// # Cancellation
///
/// Operations can be cancelled by dropping the returned future or stream. When dropped,
/// any in-progress workflow execution is interrupted gracefully.
///
///
/// ```rust
/// use serde::{Deserialize, Serialize};
///
/// use mahler::result::Result;
/// use mahler::state::{State, Map};
/// use mahler::worker::{Worker, SeekStatus};
/// use mahler::task::{IO, Task};
/// use mahler::job::update;
///
/// #[derive(State, Debug, PartialEq, Eq)]
/// struct Counters(Map<String, i32>);
///
/// // A simple job to update a counter
/// fn plus_one() -> IO<i32> { todo!() }
///
/// // A composite job
/// fn plus_two() -> Vec<Task> { todo!() }
///
/// # async fn test_worker_example() -> Result<()> {
///     // create a new uninitialized worker
///     let mut worker = Worker::new()
///         // configure jobs
///         .job("/{counter}", update(plus_one))
///         .job("/{counter}", update(plus_two))
///         // initialize the worker moving it to the `Ready` state
///         .initial_state(Counters(Map::from([
///             ("a".to_string(), 0),
///             ("b".to_string(), 0),
///         ])))?;
///
///     // start searching for a target
///     let (state, status) = worker.seek_target(CountersTarget(Map::from([
///         ("a".to_string(), 1),
///         ("b".to_string(), 2),
///     ])))
///     // wait for a result
///     .await?;
///
///     assert_eq!(status, SeekStatus::Success);
/// # Ok(())
/// # }
/// ```
///
/// # State type compatibility
///
/// Note that the worker requires that the internal type `<O>` implements
/// [State](`crate::state::State`), which provides a `Target` associated type for the valid target
/// state type. This is because the internal state may have additional
/// fields that may not be desirable to consider when comparing states (e.g runtime states
/// timestamps, variable data, etc.). These types must be structurally compatible to ensure the Worker
/// can convert between them without issues.
///
/// While the requirement of the `State` trait doesn't guarantee structural compatibility, if
/// implemented via the `State` derive macro, it will ensure that states remain compatible.
///
/// In the example below, `InternalState` can be serialized into `TargetState` and
/// vice-versa.
///
/// ```rust
/// use serde::{Deserialize, Serialize};
///
/// use mahler::state::State;
///
/// #[derive(Debug, Serialize, Deserialize)]
/// struct InternalState {
///     pub config: String,
///     pub last_update: Option<String>,
/// }
///
/// #[derive(Debug, Serialize, Deserialize)]
/// struct TargetState {
///     pub config: String,
/// }
///
/// impl State for InternalState {
///     type Target = TargetState;
/// }
/// ```
///
/// Serialization will fail between the two states below as `other_config` is not nullable.
///
/// ```rust
/// use serde::{Deserialize, Serialize};
///
/// use mahler::state::State;
///
/// #[derive(Debug, Serialize, Deserialize)]
/// struct InternalState {
///     pub config: String,
///     pub other_config: String,
/// }
///
/// #[derive(Debug, Serialize, Deserialize)]
/// struct TargetState {
///     pub config: String,
/// }
///
/// impl State for InternalState {
///     type Target = TargetState;
/// }
/// ```
///
/// This can lead to subtle bugs, for instance the types below are compatible, but serialization is
/// different which can cause issues at planning.
///
/// ```rust
/// use serde::{Deserialize, Serialize};
///
/// use mahler::state::State;
///
/// #[derive(Debug, Serialize, Deserialize)]
/// struct InternalState {
///     // this will result in unexpected results during planning due to the way
///     // the property is serialized in the internal and target states
///     #[serde(skip_serializing_if = "Option::is_none")]
///     pub config: Option<String>,
///     pub other_config: String,
/// }
///
/// #[derive(Debug, Serialize, Deserialize)]
/// struct TargetState {
///     pub config: Option<String>,
/// }
///
/// impl State for InternalState {
///     type Target = TargetState;
/// }
/// ```
///
/// The best way to avoid this is to use the `State` derive macro.
///
/// ```rust
/// use mahler::state::State;
///
/// #[derive(State, Debug)]
/// struct InternalState {
///     // this will be serialized in a consistent way by mahler
///     pub config: Option<String>,
///
///     #[mahler(internal)]
///     pub other_config: String,
/// }
/// ```
///
/// Using the macro above will result in a new type `InternalStateTarget` to be generated, ensuring
/// structural compatibility.
pub struct Worker<O, S: WorkerState = Uninitialized> {
    inner: S,
    _output: std::marker::PhantomData<O>,
}

impl<O, S: WorkerState> Worker<O, S> {
    /// Create a worker from a inner [`WorkerState`]
    fn from_inner(inner: S) -> Self {
        Worker {
            inner,
            _output: std::marker::PhantomData,
        }
    }
}

// Worker initialization

impl<O> Default for Worker<O, Uninitialized> {
    fn default() -> Self {
        Worker::new()
    }
}

impl<O> Worker<O, Uninitialized> {
    /// Create a new uninitialized Worker instance
    pub fn new() -> Self {
        Worker::from_inner(Uninitialized {
            domain: Domain::new(),
            resources: Resources::new(),
            sensors: SensorRouter::new(),
            hooks: Vec::new(),
        })
    }
}

// Only implement Clone for uninitialized workers, as an initialized worker
// has a unique id to validate workflows
impl<O> Clone for Worker<O, Uninitialized> {
    fn clone(&self) -> Self {
        let inner = self.inner.clone();
        Worker::from_inner(inner)
    }
}

impl<O> Worker<O, Uninitialized> {
    /// Add a [Job](`crate::job::Job`) to the worker domain
    pub fn job(mut self, route: &'static str, job: Job) -> Self {
        self.inner.domain = self.inner.domain.job(route, job);
        self
    }

    /// Add an [Exception](`crate::exception::Exception`) to the worker domain
    pub fn exception(mut self, route: &'static str, exception: Exception) -> Self {
        self.inner.domain = self.inner.domain.exception(route, exception);
        self
    }

    /// Configure a new [Sensor](`crate::sensor`) to be set up by the
    /// worker runtime whenever a state matching the sensor path is created in the system.
    ///
    /// # Example
    ///
    /// ```rust, no_run
    /// use mahler::extract::Args;
    /// use mahler::state::State;
    /// use mahler::worker::{Worker, Uninitialized};
    /// use tokio_stream::Stream;
    ///
    /// #[derive(State)]
    /// struct HomeHeating;
    ///
    /// fn temperature_monitor(Args(room): Args<String>) -> impl Stream<Item = i32> {
    ///     tokio_stream::iter(vec![20, 21, 22])
    /// }
    ///
    /// let worker: Worker<HomeHeating, Uninitialized> = Worker::new()
    ///         // add a temperature sensor to any new configured room in the home heating system
    ///         .sensor("/rooms/{room}/temperature", temperature_monitor);
    /// ```
    pub fn sensor<H, T, U>(mut self, route: &'static str, sensor: H) -> Self
    where
        H: SensorBuilder<T, U>,
        U: Serialize + 'static,
    {
        let Uninitialized {
            ref mut sensors, ..
        } = self.inner;

        // insert the sensor replacing the route
        sensors.insert(route, Sensor::new(sensor));

        self
    }

    /// Add a list if jobs linked to the same route on the worker domain
    ///
    /// This is a convenience method to simplify the configuration of multiple jobs
    /// for the same domain
    ///
    /// ```rust
    /// use mahler::state::State;
    /// use mahler::job::update;
    /// use mahler::worker::{Worker, Uninitialized};
    ///
    /// #[derive(State)]
    /// struct StateModel;
    ///
    /// fn foo() {}
    /// fn bar() {}
    ///
    /// let worker: Worker<StateModel, Uninitialized> = Worker::new()
    ///         // configure multiple jobs for path `/{foo}`
    ///         .jobs("/{foo}", [update(foo), update(bar)]);
    /// ```
    pub fn jobs<const N: usize>(mut self, route: &'static str, list: [Job; N]) -> Self {
        self.inner.domain = self.inner.domain.jobs(route, list);
        self
    }

    /// Register a post-workflow hook.
    ///
    /// Accepts either a handler, or a [Task](`crate::task::Task`), which allows assigning the
    /// hook a human readable [description](`crate::job::Description`). See [`IntoHook`].
    ///
    /// The handler is registered as a [`none`](`crate::job::none`) job for the default route (`""`),
    /// meaning it is not considered during planning. Instead, hooks are planned to run at the
    /// end of every apply: [`find_workflow`](Worker::find_workflow) (and by
    /// extension [`seek_target`](Worker::seek_target)) appends each pending hook after all planned
    /// tasks, even when the main workflow is empty.
    ///
    /// During planning, each hook is evaluated once in registration order against the **post-workflow state**.
    ///
    /// If a hook's condition is not met
    /// ([`ConditionNotMet`](`crate::error::ErrorKind::ConditionNotMet`)), it is silently
    /// skipped; other hooks are still evaluated.
    ///
    /// Each hook is evaluated only once per apply. A hook whose pure state effect clears its
    /// own trigger condition (as `reboot` does below) runs only on the apply where the trigger
    /// is pending; a hook whose condition still holds after its state changes is planned again
    /// on every subsequent apply, which is valid if the hook is meant to run on every apply.
    ///
    /// # Example
    ///
    /// ```rust
    /// use mahler::extract::View;
    /// use mahler::state::State;
    /// use mahler::worker::{Worker, Uninitialized};
    /// use mahler::task::{Handler, IO, with_io, enforce};
    ///
    /// #[derive(State)]
    /// struct MyState {
    ///     value: i32,
    ///     #[mahler(internal)]
    ///     needs_reboot: bool,
    ///     #[mahler(internal)]
    ///     needs_sync: bool,
    /// }
    ///
    /// fn reboot(mut state: View<MyState>) -> IO<MyState> {
    ///     enforce!(state.needs_reboot);
    ///     // clear the trigger so the hook only runs on this apply
    ///     state.needs_reboot = false;
    ///
    ///     with_io(state, move |state| async {
    ///         todo!("trigger a system reboot")
    ///     })
    /// }
    ///
    /// fn sync_state(mut state: View<MyState>) -> IO<MyState> {
    ///     enforce!(state.needs_sync);
    ///     state.needs_sync = false;
    ///
    ///     with_io(state, move |state| async {
    ///         todo!("sync state with a backend service")
    ///     })
    /// }
    ///
    /// let worker: Worker<MyState, Uninitialized> = Worker::new()
    ///     // runs first
    ///     .hook(reboot)
    ///     // runs last, with a description
    ///     .hook(sync_state.with_description(|| "sync state with backend"));
    /// ```
    ///
    /// <div class="warning">
    /// Hooks are registered to the default route, meaning all extractors for the handler
    /// must use the top level state model.
    /// </div>
    ///
    /// ```rust
    /// use mahler::extract::View;
    /// use mahler::state::{State, Map};
    /// use mahler::worker::{Worker, Uninitialized};
    /// use mahler::task::IO;
    ///
    /// #[derive(State, Clone, Debug)]
    /// struct Service;
    ///
    /// #[derive(State)]
    /// struct MyState {
    ///     services: Map<String, Service>,
    /// }
    ///
    /// // registering this as a post-workflow hook will fail when trying
    /// // to deserialize MyState into a Service
    /// fn bad_hook(mut service: View<Service>) -> IO<MyState> {
    ///     todo!()
    /// }
    ///
    /// let worker: Worker<MyState, Uninitialized> = Worker::new()
    ///     .hook(bad_hook);
    /// ```
    pub fn hook<K, M>(mut self, hook: K) -> Self
    where
        K: IntoHook<M>,
    {
        let job = hook.into_hook();

        // sanity check to avoid regressions
        debug_assert!(
            job.operation() == &OperationMatcher::None,
            "hooks can only be defined for `none` operations"
        );

        let Uninitialized {
            ref mut hooks,
            ref mut domain,
            ..
        } = self.inner;

        // re-registering a hook only keeps its last position
        hooks.retain(|id| *id != job.id());
        hooks.push(job.id());
        domain.insert_job("", job);

        self
    }

    /// Add a shared resource to use within tasks
    ///
    /// Resources are stored by [TypeId](`std::any::TypeId`),
    /// meaning only one resource of each type is allowed. If multiple resources of the same type
    /// are configured, only the last one will be used.
    ///
    /// This method consumes self to use when chaining calls during Worker build
    ///
    /// ```rust
    /// use serde::{Deserialize, Serialize};
    /// use mahler::worker::{Worker, Uninitialized};
    ///
    /// #[derive(Serialize, Deserialize)]
    /// struct StateModel;
    ///
    /// // MyConnection represents a shared resource
    /// struct MyConnection;
    ///
    /// let conn = MyConnection {/* .. */};
    /// let otherconn = MyConnection { /* .. */};
    ///
    /// let worker: Worker<StateModel, Uninitialized> = Worker::new()
    ///         // add conn as resource
    ///         .resource(conn)
    ///         // only the last assignment of a resource of the same type
    ///         // will be used
    ///         .resource(otherconn);
    /// ```
    ///
    /// Resources can be accessed by jobs using the [Res extractor](`crate::extract::Res`).
    ///
    /// ```rust
    /// use mahler::extract::Res;
    ///
    /// struct MyConnection;
    ///
    /// fn job_with_resource(res: Res<MyConnection>) {
    ///     // Access the worker MyConnection instance by dereferencing `res`.
    ///     // Initializing the extractor will fail if no resource of type MyConnection
    ///     // has been assigned to the worker.
    /// }
    /// ```
    pub fn resource<R>(mut self, res: R) -> Self
    where
        R: Send + Sync + 'static,
    {
        self.inner.resources.insert(res);
        self
    }

    /// Add/update a shared resource to use within tasks
    ///
    /// Resources are stored by [TypeId](`std::any::TypeId`),
    /// meaning only one resource of each type is allowed. If multiple resources of the same type
    /// are configured, only the last one will be used.
    ///
    /// ```rust
    /// use mahler::state::State;
    /// use mahler::worker::{Worker, Uninitialized};
    ///
    /// #[derive(State)]
    /// struct StateModel;
    ///
    /// // MyConnection represents a shared resource
    /// struct MyConnection;
    ///
    /// let conn = MyConnection {/* .. */};
    /// let otherconn = MyConnection { /* .. */};
    ///
    /// let mut worker: Worker<StateModel, Uninitialized> = Worker::new()
    ///         // add conn as resource
    ///         .resource(conn);
    ///
    /// // replace the connection
    /// worker.use_resource(otherconn);
    /// ```
    ///
    /// Resources can be accessed by jobs using the [Res extractor](`crate::extract::Res`).
    ///
    /// ```rust
    /// use mahler::extract::Res;
    ///
    /// struct MyConnection;
    ///
    /// fn job_with_resource(res: Res<MyConnection>) {
    ///     // Access the worker MyConnection instance by dereferencing `res`.
    ///     // Initializing the extractor will fail if no resource of type MyConnection
    ///     // has been assigned to the worker.
    /// }
    /// ```
    pub fn use_resource<R>(&mut self, res: R)
    where
        R: Send + Sync + 'static,
    {
        self.inner.resources.insert(res);
    }

    /// Provide the initial worker state
    ///
    /// This moves the state of the worker to `Ready`. No further jobs may
    /// be assigned after `initial_state` has been called.
    ///
    /// Note that an additional input type `<I>` may be defined at this point in case
    /// a different model is needed for the target state. See [State Type Compatibility](#state-type-compatibility).
    ///
    /// # Errors
    /// The method will throw an [`Error`] of type [`ErrorKind::Serialization`] if the
    /// provided state cannot be converted to the internal state representation.
    pub fn initial_state(self, state: O) -> Result<Worker<O, Ready>>
    where
        O: State,
    {
        let Uninitialized {
            domain,
            resources,
            sensors,
            hooks,
        } = self.inner;

        // Create a new system with an initial state and resources
        let mut system = System::try_from(state)?;
        system.set_resources(resources);

        // Generate unique worker ID
        static NEXT_WORKER_ID: AtomicU64 = AtomicU64::new(0);
        let worker_id = NEXT_WORKER_ID.fetch_add(1, Ordering::Relaxed);

        Ok(Worker::from_inner(Ready {
            domain,
            system,
            sensor_router: sensors,
            hooks,
            worker_id,
        }))
    }
}

// -- Worker is ready to receive a target state

impl<O: State> Worker<O, Ready> {
    /// Read the current system state from the worker
    ///
    /// # Errors
    ///
    /// The method will throw an [`Error`] of kind [`ErrorKind::Serialization`] if the
    /// internal state cannot be deserialized into the output type `<O>`
    pub fn state(&self) -> Result<O>
    where
        O: DeserializeOwned,
    {
        self.inner.system.state()
    }

    /// Returns the distance from the current state to the target
    ///
    /// The distance is the differences between the current state and target
    /// in the form of a list of [Operations](`crate::json::Operation`).
    pub fn distance(&self, tgt: &O::Target) -> Result<Vec<Operation>> {
        let Ready { system, .. } = &self.inner;

        // the distance is calculated between target state types
        let ini = system.state_as::<O::Target>()?;
        let tgt = serde_json::to_value(tgt)?;

        Ok(planner::Distance::new(&ini, &tgt, std::iter::empty()).required)
    }

    /// Monitor the state of the system via sensors
    ///
    /// This will terminate immediately if there are no sensors defined given the current
    /// state condition
    pub fn listen(self) -> impl Stream<Item = Result<O>>
    where
        O: DeserializeOwned + Send + Unpin + 'static,
    {
        async_stream::try_stream! {
            // Setup state
            let system = self.inner.system.clone();
            let sensor_router = self.inner.sensor_router;
            let state = StreamState::new(system, sensor_router)?;

            let mut sensor_stream = pin!(listen_stream(state, CancellationToken::new()));
            while let Some(local_state) = sensor_stream.next().await {
                yield local_state?;
            }
        }
    }

    /// Find a plan to reach a target state
    ///
    /// This is a convenience method that returns a workflow that can be executed with [`run_workflow`](Self::run_workflow).
    ///
    /// The returned workflow does not include any [hooks](`Worker::hook`).
    /// Use [`find_workflow`](Worker::find_workflow) to plan hooks as
    /// part of the workflow.
    ///
    /// # Return values
    ///
    /// - `Ok(Some(workflow))` - A valid workflow was found
    /// - `Ok(None)` - No combination of registered jobs can reach the target state
    ///
    /// # Errors
    ///
    /// Returns an error if planning fails. In particular,
    /// [`ErrorKind::PlanningOverflow`](`crate::error::ErrorKind::PlanningOverflow`) indicates
    /// the planner exceeded the maximum search depth, typically caused by an underspecified job
    /// that doesn't make progress toward the target.
    ///
    /// See [`ErrorKind`](`crate::error::ErrorKind`) for other possible error conditions.
    pub fn find_plan<T>(&self, tgt: T) -> Result<Option<Workflow>>
    where
        T: Borrow<O::Target>,
    {
        let tgt = Arc::new(serde_json::to_value(tgt.borrow())?);
        Ok(self.plan(&tgt)?.map(|(workflow, _)| workflow))
    }

    /// Find a plan to reach the target, returning the workflow and the expected final state
    fn plan(&self, tgt: &Arc<Value>) -> Result<Option<(Workflow, System)>> {
        let Ready {
            domain,
            system,
            worker_id,
            ..
        } = &self.inner;

        let plan = planner::find_workflow_to_target::<O>(domain, system, tgt)?;
        Ok(plan.map(|(mut workflow, system)| {
            workflow.worker_id = *worker_id;
            (workflow, system)
        }))
    }

    /// Search for the full workflow to apply for the given target: the convergence plan to get
    /// the system from the current state to the target, plus any pending [hooks](`Worker::hook`)
    /// appended at the end
    ///
    /// This is the plan executed by [`seek_target`](Worker::seek_target). It behaves like
    /// [`find_plan`](Worker::find_plan), except that registered hooks
    /// are evaluated in registration order against the simulated post-workflow state and
    /// concatenated sequentially after all planned tasks. Hooks are planned even when the main
    /// workflow is empty, so a pending hook trigger (e.g. from a previous interrupted run) still
    /// results in a non-empty workflow.
    ///
    /// Since hooks are planned against the *simulated* post-workflow state, a hook whose
    /// condition no longer holds when it actually executes (e.g. because execution aborted
    /// midway) will fail at runtime with
    /// [`ConditionNotMet`](`crate::error::ErrorKind::ConditionNotMet`), and be planned again
    /// on the next apply if its trigger is still pending.
    ///
    /// Returns a workflow that can be executed with [`run_workflow`](Self::run_workflow).
    ///
    /// # Return values
    ///
    /// - `Ok(Some(workflow))` - A valid workflow was found
    /// - `Ok(None)` - No combination of registered jobs can reach the target state.
    ///   No hooks are planned in this case.
    ///
    /// # Errors
    ///
    /// Returns an error if planning fails, with the same error conditions as
    /// [`find_plan`](Worker::find_plan).
    pub fn find_workflow<T>(&self, tgt: T) -> Result<Option<Workflow>>
    where
        T: Borrow<O::Target>,
    {
        let tgt = Arc::new(serde_json::to_value(tgt.borrow())?);
        let Some((mut workflow, mut system)) = self.plan(&tgt)? else {
            return Ok(None);
        };

        // hooks are planned against the simulated post-workflow state and
        // appended at the end of the plan
        let hooks = self.find_hooks(&mut system, &tgt)?;
        workflow.concat(hooks);

        Ok(Some(workflow))
    }

    /// Plan registered hooks in registration order against the given state
    ///
    /// Each hook is evaluated once against `system`, which accumulates the simulated
    /// changes of every planned hook. Hooks whose condition is not met are skipped.
    ///
    /// The returned workflow may be empty if no hook conditions are pending.
    fn find_hooks(&self, system: &mut System, tgt: &Arc<Value>) -> Result<Workflow> {
        let Ready { domain, hooks, .. } = &self.inner;

        let mut workflow = Workflow::default();
        for hook_id in hooks {
            let job = domain
                .find_job("", *hook_id)
                .ok_or(Error::internal("hook job not found in worker domain"))?;

            let task = job.new_task(Context {
                target: Arc::clone(tgt),
                ..Context::new().with_path("")
            });

            let hook_wf = match planner::find_workflow_for_task(task, domain, system) {
                Ok(wf) => wf,
                // skip the hook if its condition is not met
                Err(e) if e.kind() == ErrorKind::ConditionNotMet => continue,
                Err(e) => return Err(e),
            };

            if hook_wf.is_empty() {
                continue;
            }

            // apply hook changes
            *system = hook_wf.apply_changes(system)?;

            // concatenate the hook at the end of the plan
            workflow.concat(hook_wf);
        }

        Ok(workflow)
    }

    /// Execute a previously found workflow, returning a stream of events
    ///
    /// The returned stream yields [`WorkerEvent`] items:
    /// - [`WorkerEvent::StateUpdated`] after each task completes
    /// - [`WorkerEvent::WorkflowFinished`] when the workflow terminates.
    ///
    /// If the stream is dropped while the workflow is being executed, the workflow will be
    /// stopped.
    ///
    /// If any [sensors](`crate::sensor`) are defined for the worker, the stream will continue yielding
    /// values from sensors after the workflow completes. An interrupt while in this stage will
    /// just terminate the stream.
    ///
    /// # Panics
    ///
    /// This function will panic if the Workflow was created by a different Worker
    pub fn run_workflow(self, workflow: Workflow) -> impl Stream<Item = Result<WorkerEvent<O>>>
    where
        O: DeserializeOwned + Send + Unpin + 'static,
    {
        assert_eq!(
            workflow.worker_id, self.inner.worker_id,
            "workflow worker_id {} does not match current worker_id {}",
            workflow.worker_id, self.inner.worker_id,
        );

        workflow_stream(self, workflow)
    }

    /// Trigger system changes by providing a new target state
    ///
    /// This is a convenience method that looks for a workflow for the given state via
    /// [`find_workflow`](Worker::find_workflow) and runs it waiting
    /// for the return status.
    ///
    /// Any pending [hooks](`Worker::hook`) are planned at the end of the workflow, even
    /// when there are no other changes to perform, so a pending hook trigger (e.g. from a
    /// previous interrupted run) fires on a no-op apply. If the workflow is interrupted before
    /// reaching the hooks, they will be planned again on the next apply as long as their
    /// trigger condition still holds.
    ///
    /// It returns the updated state and the status after running the workflow.
    ///
    /// If no plan is found, the function returns [`SeekStatus::NotFound`].
    ///
    /// If any [sensors](`crate::sensor`) are defined for the worker, the stream will continue yielding
    /// values from sensors after the workflow completes. An interrupt while in this stage will
    /// just terminate the stream.
    ///
    /// If the future returned by the function is dropped while the workflow is being executed, the
    /// workflow will be interrupted.
    ///
    /// # Example
    ///
    /// ```rust
    /// use mahler::state::State;
    /// use mahler::worker::{Worker, SeekStatus};
    ///
    /// #[derive(State, Debug, Clone)]
    /// struct MySystem;
    ///
    /// # async fn test_seek_target_example() -> Result<(), Box<dyn std::error::Error>> {
    /// let mut worker = Worker::new()
    ///     .initial_state(MySystem {})?;
    ///
    /// let (state, status) = (worker.seek_target(MySystemTarget {})).await?;
    /// assert_eq!(status, SeekStatus::Success);
    /// # Ok(())
    /// # }
    /// ```
    #[tracing::instrument(skip_all)]
    pub async fn seek_target(self, tgt: O::Target) -> Result<(O, SeekStatus)>
    where
        O: State + DeserializeOwned + Send + Unpin + 'static,
        O::Target: Serialize,
    {
        let state = self.state()?;

        info!("searching workflow");

        // Show pending changes at debug level
        if tracing::enabled!(tracing::Level::DEBUG) {
            let changes = self.distance(&tgt)?;
            if !changes.is_empty() {
                debug!("pending changes:");
                for change in changes {
                    debug!("- {}", change);
                }
            }
        }

        let now = Instant::now();
        let workflow = match self.find_workflow(&tgt)? {
            Some(w) => w,
            None => {
                warn!(time = ?now.elapsed(), "workflow not found");
                return Ok((state, SeekStatus::NotFound));
            }
        };

        if workflow.is_empty() {
            debug!("nothing to do");
            return Ok((state, SeekStatus::Success));
        }
        info!(time = ?now.elapsed(), "workflow found");

        if tracing::enabled!(tracing::Level::WARN) && !workflow.exceptions().is_empty() {
            warn!("the following operations were ignored during planning");
            for ignored in workflow.exceptions() {
                warn!("{}", ignored.operation);
                if let Some(reason) = ignored.reason.as_ref() {
                    warn!("    reason: {reason}");
                }
            }
        }
        let (state, status) = self.execute(workflow, state).await?;
        Ok((state, status.into()))
    }

    /// Run a task within the context of the worker domain
    ///
    /// Since there is no global target when running a single task, the current state of the
    /// worker is used as the global target. This means [`SystemTarget`](crate::extract::SystemTarget)
    /// extracts the current state, and [`Target`](crate::extract::Target) extracts the current
    /// value at the task path unless one is provided via [`Task::with_target`].
    ///
    /// # Example
    /// ```rust
    /// use std::time::Duration;
    /// use tokio::time::sleep;
    ///
    /// use mahler::error::ErrorKind;
    /// use mahler::task::{Handler, IO, with_io, enforce};
    /// use mahler::extract::{View, Target};
    /// use mahler::worker::{Worker, Ready, WorkflowStatus};
    /// use mahler::job::update;
    ///
    /// fn plus_one(mut counter: View<i32>, Target(target): Target<i32>) -> IO<i32> {
    ///     // modify the counter only if below the target
    ///     enforce!(*counter < target);
    ///     *counter += 1;
    ///
    ///     with_io(counter, |counter| async {
    ///         sleep(Duration::from_millis(10)).await;
    ///         Ok(counter)
    ///     })
    /// }
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// // Setup the worker domain and resources
    /// let worker = Worker::new()
    ///     .job("", update(plus_one)).initial_state(0)?;
    ///
    /// // Run task emulating a target of 2 and initial state of 0
    /// let (state, status) = worker.run_task(plus_one.with_target(2)).await?;
    /// assert_eq!(status, WorkflowStatus::Success);
    /// assert_eq!(state, 1);
    ///
    /// // Run task emulating a target of 2 and initial state of 2 (condition not met)
    /// let worker = Worker::new()
    ///     .job("", update(plus_one)).initial_state(2)?;
    ///
    /// let err = worker.run_task(plus_one.with_target(2)).await.unwrap_err();
    /// assert_eq!(err.kind(), ErrorKind::ConditionNotMet);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn run_task(self, mut task: Task) -> Result<(O, WorkflowStatus)>
    where
        O: State + DeserializeOwned + Send + Unpin + 'static,
        O::Target: Serialize,
    {
        let state = self.state()?;
        let Ready {
            domain,
            system,
            worker_id,
            ..
        } = &self.inner;

        info!("searching workflow");
        let now = Instant::now();

        // there is no global target when running a single task, so the current state
        // is used instead
        task.context_mut().target = Arc::new(system.state_as::<O::Target>()?);

        // look for a workflow for the task, the simulated state is discarded
        let mut workflow = match planner::find_workflow_for_task(task, domain, system) {
            Ok(w) => w,
            Err(e) => {
                warn!(time = ?now.elapsed(), "workflow not found");
                return Err(e);
            }
        };

        // set the worker id
        workflow.worker_id = *worker_id;

        if workflow.is_empty() {
            debug!("nothing to do");
            return Ok((state, WorkflowStatus::Success));
        }
        info!(time = ?now.elapsed(), "workflow found");

        self.execute(workflow, state).await
    }

    /// Run a workflow to completion, returning the final state and status
    ///
    /// `state` is returned as is if the workflow does not update it
    async fn execute(self, workflow: Workflow, mut state: O) -> Result<(O, WorkflowStatus)>
    where
        O: State + DeserializeOwned + Send + Unpin + 'static,
    {
        if tracing::enabled!(tracing::Level::DEBUG) {
            debug!("will execute the following tasks:");
            for line in workflow.to_string().lines() {
                debug!("{line}");
            }
        }

        let now = Instant::now();
        info!("executing workflow");

        let mut stream = std::pin::pin!(self.run_workflow(workflow));
        while let Some(event) = stream.next().await {
            match event? {
                WorkerEvent::StateUpdated(new_state) => state = new_state,
                WorkerEvent::WorkflowFinished(status) => {
                    info!(time = ?now.elapsed(), "workflow executed successfully");
                    return Ok((state, status));
                }
            }
        }

        Ok((state, WorkflowStatus::Success))
    }
}

// -- Stream implementations for workflow execution

/// Shared state for workflow stream execution
struct StreamState {
    // the stream is the only writer, workflow tasks only read
    system: Arc<RwLock<System>>,
    sensor_streams: StreamMap<PointerBuf, SensorStream>,
    sensor_router: SensorRouter,
}

impl StreamState {
    /// Create stream state from a cloned system
    fn new(system: System, sensor_router: SensorRouter) -> Result<Self> {
        // Create initial sensor subscriptions
        let mut sensor_streams = StreamMap::new();
        if !sensor_router.is_empty() {
            let mut all_paths = Vec::new();
            Self::collect_paths(system.inner_state(), Pointer::root(), &mut all_paths);
            for path in all_paths {
                Self::try_subscribe(&system, &path, &sensor_router, &mut sensor_streams)?;
            }
        }

        Ok(Self {
            system: Arc::new(RwLock::new(system)),
            sensor_streams,
            sensor_router,
        })
    }

    /// Collect the paths of every descendant of a JSON value
    fn collect_paths(value: &Value, current_path: &Pointer, paths: &mut Vec<PointerBuf>) {
        for (path, v) in children(current_path, value) {
            paths.push(path.clone());
            Self::collect_paths(v, &path, paths);
        }
    }

    /// Try to create a sensor subscription for a path if it matches any sensor route
    fn try_subscribe(
        system: &System,
        pointer: &Pointer,
        sensor_router: &SensorRouter,
        sensor_streams: &mut StreamMap<PointerBuf, SensorStream>,
    ) -> Result<()> {
        if sensor_streams.contains_key(pointer) {
            return Ok(());
        }

        if let Some((args, sensor)) = sensor_router.at(pointer.as_str()) {
            // try create the stream using the path and args
            let context = Context::new().with_path(pointer).with_args(args);
            let stream = sensor.create_stream(system, &context)?;

            sensor_streams.insert(pointer.to_buf(), stream);
            trace!(path = %pointer, "sensor subscription created");
        }

        Ok(())
    }

    /// Remove the sensor subscriptions for deleted paths and create subscriptions
    /// for paths affected by the patch
    fn update_subscriptions(
        system: &System,
        patch: &Patch,
        sensor_router: &SensorRouter,
        sensor_streams: &mut StreamMap<PointerBuf, SensorStream>,
    ) -> Result<()> {
        let removed: Vec<PointerBuf> = sensor_streams
            .keys()
            .filter(|path| path.resolve(system.inner_state()).is_err())
            .cloned()
            .collect();
        for path in removed {
            sensor_streams.remove(&path);
            trace!(path = %path, "sensor subscription removed");
        }

        for patch_op in patch.iter() {
            // removed paths were handled by the previous step
            if matches!(patch_op, PatchOperation::Remove { .. }) {
                continue;
            }
            let change_path = patch_op.path();
            if let Ok(value) = change_path.resolve(system.inner_state()) {
                let mut new_paths = vec![change_path.to_buf()];
                Self::collect_paths(value, change_path, &mut new_paths);
                for path in new_paths {
                    Self::try_subscribe(system, &path, sensor_router, sensor_streams)?;
                }
            }
        }

        Ok(())
    }

    /// Apply a workflow patch to the system, update the sensor subscriptions and return the
    /// new state
    async fn apply<O: DeserializeOwned>(&mut self, patch: &Patch) -> Result<O> {
        let mut system = self.system.write().await;
        system.patch(patch)?;

        // running tasks may read the new state while subscriptions are updated
        let system = system.downgrade();
        if !self.sensor_router.is_empty() {
            Self::update_subscriptions(
                &system,
                patch,
                &self.sensor_router,
                &mut self.sensor_streams,
            )?;
        }

        system.state::<O>()
    }

    /// Write a sensor value to the system and return the new state
    ///
    /// Sensor writes do not change the sensor subscriptions, only workflow patches do
    async fn apply_sensor<O: DeserializeOwned>(
        &mut self,
        path: PointerBuf,
        value: Value,
    ) -> Result<O> {
        let patch = Patch(vec![PatchOperation::Replace(ReplaceOperation {
            path,
            value,
        })]);
        let mut system = self.system.write().await;
        // a failure to patch the state here probably means there is a conflict
        // between sensors (i.e. two sensors writing to the same path)
        system
            .patch(&patch)
            .map_err(|e| Error::runtime(format!("sensor conflict: {e}")))?;
        system.state::<O>()
    }
}

/// Creates a workflow stream using async-stream
///
/// After workflow completion, the stream continues to listen for sensor updates
/// until interrupted or an error occurs.
fn workflow_stream<O>(
    worker: Worker<O, Ready>,
    workflow: Workflow,
) -> impl Stream<Item = Result<WorkerEvent<O>>>
where
    O: State + DeserializeOwned + Unpin + Send + 'static,
{
    enum WorkflowEvent {
        Patch(WithAck<Patch>),
        Sensor(PointerBuf, Result<Value>),
    }

    let current_span = Span::current();

    try_stream! {
        // Setup state
        let system = worker.inner.system.clone();
        let sensor_router = worker.inner.sensor_router.clone();
        let mut state = StreamState::new(system, sensor_router)?;

        // Create patch channel and spawn workflow task
        let (patch_tx, mut patch_rx) = channel::<Patch>(100);
        let system = Arc::clone(&state.system);
        let interrupt = CancellationToken::new();
        let workflow_interrupt = interrupt.clone();
        let workflow_handle = tokio::spawn(async move {
            workflow.execute(&system, patch_tx, workflow_interrupt).await
        }.instrument(current_span));

        // make sure that returning from this function or
        // dropping the stream interrupts the workflow that is running in a separate
        // task
        let _drop_guard = interrupt.clone().drop_guard();

        // Phase 1: Executing loop - poll patches and sensors concurrently
        loop {
            let result = tokio::select! {
                patch_opt = patch_rx.recv() => match patch_opt {
                    Some(patch) => WorkflowEvent::Patch(patch),
                    // the worklow ended once all patch senders close
                    None => break
                },
                Some((path, result)) = state.sensor_streams.next() => WorkflowEvent::Sensor(path, result),
            };

            match result {
                WorkflowEvent::Patch(mut msg) => {
                    let patch = std::mem::take(&mut msg.data);
                    trace!(received=%patch);
                    let new_state = state.apply(&patch).await;

                    // allow the workflow to resume once the patch is applied
                    msg.ack();
                    yield WorkerEvent::StateUpdated(new_state?);
                },
                WorkflowEvent::Sensor(path, value) => {
                    yield WorkerEvent::StateUpdated(state.apply_sensor(path, value?).await?);
                },
            }
        };

        // Phase 2: Handle workflow completion
        let workflow_status = workflow_handle.await;

        match workflow_status {
            Ok(Ok(ExecutionStatus::Completed)) => {
                yield WorkerEvent::WorkflowFinished(WorkflowStatus::Success);
            }
            // this is unreachable, since the workflow is only interrupted by
            // dropping the stream, in which case the status will never be evaluated
            Ok(Ok(ExecutionStatus::Interrupted)) => unreachable!(),
            Ok(Err(agg_err)) => {
                let AggregateError(all) = agg_err;
                let mut recoverable = Vec::new();
                let mut other = Vec::new();

                for e in all.into_iter() {
                    match e.kind() {
                        ErrorKind::Runtime | ErrorKind::ConditionNotMet => {
                            recoverable.push(e);
                        }
                        // The Worker was built without a resource a job needs. This is a
                        // configuration error the caller must fix, not a mahler bug.
                        ErrorKind::MissingResource => Err(e)?,
                        _ => other.push(e),
                    }
                }

                // Any other errors while running the workflow mean
                // there is a bug somewhere and we need to return an internal error
                if !other.is_empty() {
                    Err(Error::internal(AggregateError::from(other)))?;
                }

                yield WorkerEvent::WorkflowFinished(WorkflowStatus::Aborted(recoverable));
            }
            Err(e) => {
                Err(Error::internal(e))?;
            }
        }


        // Phase 3: Listening loop - continue sensor updates until interrupt
        let mut sensor_stream = pin!(listen_stream(state, interrupt));
        while let Some(res) = sensor_stream.next().await {
            match res {
                Ok(new_state) => yield WorkerEvent::StateUpdated(new_state),
                Err(e) => return Err(e)?,
            }
        }
    }
}

fn listen_stream<O>(
    mut state: StreamState,
    interrupt: CancellationToken,
) -> impl Stream<Item = Result<O>>
where
    O: State + DeserializeOwned + Unpin + Send + 'static,
{
    async_stream::try_stream! {
        loop {
            let (path, result) = tokio::select! {
                biased;
                _ = interrupt.cancelled() => break,
                sensor_result = state.sensor_streams.next() => match sensor_result {
                    Some((path, result)) => (path, result),
                    _ => break
                },
            };

            yield state.apply_sensor(path, result?).await?;
        }
    }
}

#[cfg(test)]
mod tests;
