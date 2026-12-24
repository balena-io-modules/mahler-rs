//! JSON state paths and operations

mod operation;
mod path;

pub(crate) use json_patch::{
    AddOperation, Patch, PatchOperation, RemoveOperation, ReplaceOperation,
};
pub use serde_json::Value;

pub use operation::Operation;
pub(crate) use operation::{OperationKind, OperationMatcher};
pub use path::Path;
pub(crate) use path::{children, PathArgs};
