//! JSON referencing and manipulation

mod operation;
mod path;

pub use json_patch::{AddOperation, Patch, PatchOperation, RemoveOperation, ReplaceOperation};
pub use serde_json::Value;

pub use operation::*;
pub use path::*;
