use super::effect::Effect;
use super::Task;
use crate::runtime::Id;

use crate::description::Description;
use crate::error::Error;
use crate::json::Patch;
use crate::runtime::{CallWith, Channel, Context, System};
use crate::serde::Serialize;

/// Trait for functions that can be converted into tasks
///
/// A Handler is any function that accepts zero or more "[extractors](`crate::extract`)" as
/// arguments and returns something that can be converted into an Effect on the
/// system.
pub trait Handler<T, O, I = O>: Clone + Sync + Send + 'static {
    /// Execute the handler
    ///
    /// This is never called directly by the library users but it is used by mahler to simulate or
    /// run the handler on the system in the right context
    fn call(&self, system: &System, context: &Context, channel: &Channel) -> Effect<O, Error, I>;

    /// Get the unique identifier of the job handler
    ///
    /// The identifier is given by the type name of `Self`
    ///
    /// This is used accross the library to search for tasks for tracing purposes and human
    /// readable logs.
    fn id(&self) -> Id {
        Id::of::<Self>()
    }

    /// Create a task from the handler using the default [Context](`crate::runtime::Context`)
    ///
    /// The generated task can be modified using [`Task::with_target`] and [`Task::with_arg`]
    fn into_task(self) -> Task;

    /// Create a task from the handler with a specific target
    ///
    /// This is a convenience method that is equivalent to calling
    /// `handler.into_task().with_target(target)`.
    ///
    /// Important: This function will panic if serialization of the target into JSON fails
    /// Use [`Task::try_target`] if you want to handle the error. This is done for convenience as
    /// serialization errors should be rare and this makes the code more concise.
    ///
    /// ```rust
    /// use mahler::task::{Handler, Task};
    ///
    /// fn foo() {}
    ///
    /// // Assign the value of the `foo` path argument to the task.
    /// let task = foo.with_target(10);
    /// ```
    fn with_target<S: Serialize>(self, target: S) -> Task {
        self.into_task().with_target(target)
    }

    /// Create a task from the handler with a specific path argument
    ///
    /// This is a convenience method that is equivalent to calling
    /// `handler.into_task().with_arg()`.
    ///
    /// ```rust
    /// use mahler::task::Handler;
    ///
    /// fn foo() {}
    ///
    /// // Assign the value of the `foo` path argument to the task.
    /// let task = foo.with_arg("foo", "123");
    /// ```
    fn with_arg(self, key: impl AsRef<str>, value: impl Into<String>) -> Task {
        self.into_task().with_arg(key, value)
    }

    /// Create a task from the handler with a given description
    ///
    /// ```rust
    /// use mahler::task::Handler;
    ///
    /// fn plus_one() {}
    ///
    /// // create a task with a human readable description
    /// let task = plus_one.with_description(|| "+1");
    /// ```
    fn with_description<D, T1>(self, description: D) -> Task
    where
        D: Description<T1>,
    {
        self.into_task().with_description(description)
    }
}

impl<F, T, R, I> Handler<T, Patch, I> for F
where
    F: CallWith<T, Output = R>,
    R: Into<Effect<Patch, Error, I>>,
    I: Send + 'static,
{
    fn call(
        &self,
        system: &System,
        context: &Context,
        channel: &Channel,
    ) -> Effect<Patch, Error, I> {
        self.call_with(system, context, channel)
            .map_or_else(Effect::from_error, Into::into)
    }

    fn into_task(self) -> Task {
        Task::action(self, F::is_scoped())
    }
}

impl<F, T, R> Handler<T, Vec<Task>> for F
where
    F: CallWith<T, Output = R>,
    R: Into<Effect<Vec<Task>, Error>>,
{
    fn call(
        &self,
        system: &System,
        context: &Context,
        channel: &Channel,
    ) -> Effect<Vec<Task>, Error> {
        self.call_with(system, context, channel)
            .map_or_else(Effect::from_error, Into::into)
    }

    fn into_task(self) -> Task {
        Task::method(self)
    }
}
