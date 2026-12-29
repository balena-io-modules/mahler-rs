use std::{fmt::Display, sync::Arc};

use crate::serde::{de::DeserializeOwned, Serialize};

use crate::json::Value;
use crate::result::Result;

use super::resources::Resources;

/// A snapshot of the system state and associated resources
///
/// This is used by the Worker to keep track of the system state while
/// executing tasks. It is also used by the planner to keep track of the accumulated results of
/// different operations in the tentative plan.
#[derive(Clone)]
pub struct System {
    state: Value,
    // resources never change after the worker is initialized, so copies of the
    // system share them
    resources: Arc<Resources>,
}

impl std::fmt::Debug for System {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("System")
            .field("state", &self.state)
            .field("resources", &"Resources { ... }")
            .finish()
    }
}

impl Display for System {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.state.fmt(f)
    }
}

impl System {
    /// Try to create a System instance from a serializable state
    ///
    /// It will return an [Error](`crate::error::Error`) of type [ErrorKind::Serialization](`crate::error::ErrorKind::Serialization`) if the
    /// state cannot be serialized into JSON
    pub(crate) fn try_from<S>(state: S) -> Result<Self>
    where
        S: Serialize,
    {
        let state = serde_json::to_value(state)?;
        Ok(Self {
            state,
            resources: Arc::default(),
        })
    }

    /// Get a reference to the inner system state as a [json::Value](`Value`)
    pub(crate) fn inner_state(&self) -> &Value {
        &self.state
    }

    /// Try to deserialize the inner system state into the desired type
    pub(crate) fn state<S>(&self) -> Result<S>
    where
        S: DeserializeOwned,
    {
        Ok(S::deserialize(&self.state)?)
    }

    /// Return the system state as seen through the type `S`
    ///
    /// The state is deserialized into `S` and serialized back, which drops any
    /// fields that `S` does not include (e.g. the internal fields of a state
    /// [target](`crate::state::State::Target`))
    pub(crate) fn state_as<S>(&self) -> Result<Value>
    where
        S: Serialize + DeserializeOwned,
    {
        Ok(serde_json::to_value(self.state::<S>()?)?)
    }

    /// Apply a JSON patch to the inner system state
    pub(crate) fn patch(&mut self, changes: &[crate::json::PatchOperation]) -> Result<()> {
        json_patch::patch(&mut self.state, changes).map_err(crate::error::Error::internal)
    }

    /// Update the system resources
    pub(crate) fn set_resources(&mut self, resources: Resources) {
        self.resources = Arc::new(resources);
    }

    /// Get a reference resource of type `<R>` from the system
    pub(crate) fn resource<R>(&self) -> Option<Arc<R>>
    where
        R: Send + Sync + 'static,
    {
        self.resources.get::<R>()
    }
}
