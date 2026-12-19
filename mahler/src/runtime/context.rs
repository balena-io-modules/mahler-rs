use std::sync::Arc;

use jsonptr::{PointerBuf, Token};

use super::channel::Channel;
use crate::json::{Path, PathArgs, Value};

#[derive(Clone, Default, Debug)]
/// Describes the Task applicability context
pub struct Context {
    /// The global target passed to the planner
    ///
    /// This is shared by every task created during a planning run
    pub target: Arc<Value>,

    /// A specific target passed to the task as an
    /// override via with_target
    pub target_override: Option<Value>,

    /// The task path in the system state
    pub path: Path,

    /// The task path arguments if any
    pub args: PathArgs,

    /// The channel to the worker. Only connected while the task runs
    pub(crate) channel: Channel,
}

impl Context {
    pub fn new() -> Self {
        Self::default()
    }

    /// Return a new context with the provided task-specific target override
    pub fn with_target_override(self, target: Value) -> Self {
        Self {
            target_override: Some(target),
            ..self
        }
    }

    /// Return a new context with the provided path
    pub fn with_path(self, path: impl AsRef<str>) -> Self {
        let path = Path::new(
            PointerBuf::parse(path.as_ref())
                // this is a bug if it happens
                .expect("invalid JSON Pointer path")
                .as_ptr(),
        );
        Self { path, ..self }
    }

    /// Return a new context including the key, value pair as an argument
    pub fn with_arg(self, key: impl AsRef<str>, value: impl Into<String>) -> Self {
        let Self { mut args, .. } = self;

        // escape the argument value
        let value: String = value.into();
        let encoded = Token::from(value).encoded().to_owned();
        args.insert(key, encoded);
        Self { args, ..self }
    }

    /// Return the target for the task: the override set via `with_target` if any, or the
    /// global target at the task path. Returns `Null` if the path does not exist on the target.
    pub fn local_target(&self) -> &Value {
        self.target_override.as_ref().unwrap_or_else(|| {
            self.path
                .as_ref()
                .resolve(self.target.as_ref())
                .unwrap_or(&Value::Null)
        })
    }

    /// Return the channel to communicate state changes to the worker
    pub fn channel(&self) -> &Channel {
        &self.channel
    }

    /// Return true if the context belongs to a task being run by the worker, and false
    /// during planning
    pub fn is_running(&self) -> bool {
        // the channel is only connected while the task runs
        !self.channel.is_detached()
    }

    /// Return a new context connected to the given channel
    pub(crate) fn with_channel(self, channel: Channel) -> Self {
        Self { channel, ..self }
    }

    /// Return a new context with the provided path arguments
    pub fn with_args(self, args: PathArgs) -> Self {
        Self { args, ..self }
    }
}
