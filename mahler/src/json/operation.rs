use std::cmp::Ordering;
use std::fmt;

use super::path::Path;
use super::{AddOperation, PatchOperation, RemoveOperation, ReplaceOperation, Value};

use serde::Serialize;

/// An operation on the system state
#[derive(Debug, PartialEq, Eq, Clone, Serialize)]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum Operation {
    Create { path: Path, value: Value },
    Update { path: Path, value: Value },
    Delete { path: Path },
}

/// The kind of an [`Operation`], without its path or value
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub(crate) enum OperationKind {
    Create,
    Update,
    Delete,
}

impl Operation {
    /// Return the operation path
    pub fn path(&self) -> &Path {
        match self {
            Operation::Create { path, .. }
            | Operation::Update { path, .. }
            | Operation::Delete { path } => path,
        }
    }

    pub(crate) fn kind(&self) -> OperationKind {
        match self {
            Operation::Create { .. } => OperationKind::Create,
            Operation::Update { .. } => OperationKind::Update,
            Operation::Delete { .. } => OperationKind::Delete,
        }
    }
}

impl fmt::Display for Operation {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        let json = serde_json::to_string(self).map_err(|_| fmt::Error)?;
        fmt.write_str(&json)
    }
}

impl From<PatchOperation> for Operation {
    fn from(op: PatchOperation) -> Self {
        match op {
            PatchOperation::Add(AddOperation { path, value }) => Operation::Create {
                path: Path::new(&path),
                value,
            },
            PatchOperation::Replace(ReplaceOperation { path, value }) => Operation::Update {
                path: Path::new(&path),
                value,
            },
            PatchOperation::Remove(RemoveOperation { path }) => Operation::Delete {
                path: Path::new(&path),
            },
            // move/copy/test are never returned by json_patch::diff
            _ => unreachable!("unsupported operation {op}"),
        }
    }
}

impl PartialOrd for Operation {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Operation {
    fn cmp(&self, other: &Self) -> Ordering {
        self.path().cmp(other.path())
    }
}

/// Allows to match a specific operation, any operation or none
#[derive(PartialEq, PartialOrd, Eq, Ord, Debug, Clone)]
pub enum OperationMatcher {
    /// Do not match any operation
    None,
    /// Match on any operation create/update/delete
    Any,
    /// Match a [remove](https://datatracker.ietf.org/doc/html/rfc6902#section-4.2) operation
    /// (equivalent to [`Operation::Delete`])
    Delete,
    /// Match an [add](https://datatracker.ietf.org/doc/html/rfc6902#section-4.1) operation
    /// (equivalent to [`Operation::Create`])
    Create,
    /// Match a [replace](https://datatracker.ietf.org/doc/html/rfc6902#section-4.3) operation
    /// (equivalent to [`Operation::Update`])
    Update,
}

impl OperationMatcher {
    /// Returns true if the matcher allows the given operation
    pub fn matches(&self, operation: &Operation) -> bool {
        self.matches_kind(operation.kind())
    }

    pub(crate) fn matches_kind(&self, kind: OperationKind) -> bool {
        match self {
            OperationMatcher::None => false,
            OperationMatcher::Any => true,
            OperationMatcher::Create => kind == OperationKind::Create,
            OperationMatcher::Update => kind == OperationKind::Update,
            OperationMatcher::Delete => kind == OperationKind::Delete,
        }
    }

    pub(crate) fn as_str(&self) -> &'static str {
        use OperationMatcher::*;
        match *self {
            None => "none",
            Any => "any",
            Update => "update",
            Create => "create",
            Delete => "delete",
        }
    }
}

impl fmt::Display for OperationMatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_str().fmt(f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn it_serializes_operations_with_an_op_tag() {
        let create = Operation::Create {
            path: Path::from_static("/a~1b"),
            value: json!(1),
        };
        let delete = Operation::Delete {
            path: Path::from_static("/a"),
        };

        assert_eq!(
            serde_json::to_value(&create).unwrap(),
            json!({"op": "create", "path": "/a~1b", "value": 1})
        );
        assert_eq!(
            serde_json::to_value(&delete).unwrap(),
            json!({"op": "delete", "path": "/a"})
        );
        assert_eq!(
            create.to_string(),
            r#"{"op":"create","path":"/a~1b","value":1}"#
        );
    }
}
