use json_patch::{diff, Patch};
use jsonptr::{Pointer, PointerBuf};
use std::collections::BTreeMap;
use std::fmt;

use crate::json::{Operation, OperationKind, Path, Value};

#[derive(Debug)]
pub struct Distance {
    pub required: Vec<Operation>,
    pub ignored: Vec<Operation>,
    /// Every operation that may help move toward the target, ordered by path
    pub operations: Vec<(Path, OperationKind)>,
}

/// Insert a delete operation for every descendant of the value at `path`
fn insert_delete_ops(ops: &mut BTreeMap<Path, OperationKind>, path: &Pointer, value: &Value) {
    let mut queue = vec![(path.to_buf(), value)];
    while let Some((path, value)) = queue.pop() {
        let children: Box<dyn Iterator<Item = (PointerBuf, &Value)>> = match value {
            Value::Object(obj) => {
                Box::new(obj.iter().map(|(k, v)| (path.with_trailing_token(k), v)))
            }
            Value::Array(arr) => Box::new(
                arr.iter()
                    .enumerate()
                    .map(|(i, v)| (path.with_trailing_token(i), v)),
            ),
            _ => continue,
        };
        for (child, v) in children {
            ops.entry(Path::new(&child))
                .or_insert(OperationKind::Delete);
            queue.push((child, v));
        }
    }
}

impl fmt::Display for Distance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> std::fmt::Result {
        let list = |ops: &[Operation]| {
            ops.iter()
                .map(|op| op.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        };
        write!(
            f,
            "{{\"required\": [{}], \"ignored\": [{}]}}",
            list(&self.required),
            list(&self.ignored)
        )
    }
}

impl Distance {
    /// Calculate the distance between some state and target
    ///
    /// The distance is the list of operations required in order to convert the
    /// the state into the target. The distance also includes alternate paths
    ///
    /// For instance if the target creates a new value at the
    /// pointer `/a/b/c`, that new value could come from a create operation on the
    /// given pointer, but also from an update operation on `/a/b` or `/a` or `/`.
    ///
    /// Similarly, in order to delete a pointer `/a/b`, just removing the path could be enough, but
    /// it might be necessary to remove every child of `/a/b` before being able to remove the
    /// path.
    ///
    /// Changes on paths prefixed by any of the paths in `ignore` are reported as ignored and
    /// are not added to the operations list.
    pub fn new<'a>(
        src: &Value,
        tgt: &Value,
        ignore: impl Iterator<Item = &'a Path> + Clone,
    ) -> Distance {
        let Patch(changes) = diff(src, tgt);
        let (ignored, required): (Vec<_>, Vec<_>) = changes
            .into_iter()
            .map(Operation::from)
            .partition(|op| ignore.clone().any(|p| p.is_prefix_of(op.path())));

        // The first operation inserted for a path wins
        let mut operations = BTreeMap::new();
        for op in required.iter() {
            let path = op.path().as_ref();

            // A change to a path can also come from an update of any of its parents
            for parent in std::iter::successors(path.parent(), |p| p.parent()) {
                operations
                    .entry(Path::new(parent))
                    .or_insert(OperationKind::Update);
            }

            // Deleting a path may require deleting its children first
            if let Operation::Delete { .. } = op {
                // By definition of the remove operation the path is resolvable on the source
                let value = path
                    .resolve(src)
                    .unwrap_or_else(|e| panic!("path `{path}` should be resolvable on state: {e}"));
                insert_delete_ops(&mut operations, path, value);
            }

            operations.entry(op.path().clone()).or_insert(op.kind());
        }

        Distance {
            ignored,
            required,
            operations: operations.into_iter().collect(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.required.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    fn distance_eq(src: Value, tgt: Value, result: Vec<(&str, OperationKind)>) {
        let distance = Distance::new(&src, &tgt, std::iter::empty());
        let ops: Vec<(&str, OperationKind)> = distance
            .operations
            .iter()
            .map(|(path, kind)| (path.as_str(), *kind))
            .collect();
        assert_eq!(ops, result)
    }

    #[test]
    fn it_calculates_possible_changes_to_target() {
        distance_eq(
            json!({"a": 1, "b": "one", "c": {"k": "v"}}),
            json!({"a": 2, "b": "one", "c": {}}),
            vec![
                ("", OperationKind::Update),
                ("/a", OperationKind::Update),
                ("/c", OperationKind::Update),
                ("/c/k", OperationKind::Delete),
            ],
        );
        distance_eq(
            json!({"a": 1, "b": "one", "c": {"k": "v"}}),
            json!({"a": 2}),
            vec![
                ("", OperationKind::Update),
                ("/a", OperationKind::Update),
                ("/b", OperationKind::Delete),
                ("/c", OperationKind::Delete),
                ("/c/k", OperationKind::Delete),
            ],
        );
        distance_eq(
            json!({"a": 1, "b": "one", "c": {"k": "v"}}),
            json!({"a": 2, "b": "two", "c": {"k": "v"}}),
            vec![
                ("", OperationKind::Update),
                ("/a", OperationKind::Update),
                ("/b", OperationKind::Update),
            ],
        );
        distance_eq(
            json!({"a": {"b": {"c": {"d": "e"}}}}),
            json!({"a": {"b": {}}}),
            vec![
                ("", OperationKind::Update),
                ("/a", OperationKind::Update),
                ("/a/b", OperationKind::Update),
                ("/a/b/c", OperationKind::Delete),
                ("/a/b/c/d", OperationKind::Delete),
            ],
        );
    }

    #[test]
    fn it_escapes_keys_of_deleted_children() {
        distance_eq(
            json!({"c": {"a/b": {"x~y": 1}}}),
            json!({}),
            vec![
                ("", OperationKind::Update),
                ("/c", OperationKind::Delete),
                ("/c/a~1b", OperationKind::Delete),
                ("/c/a~1b/x~0y", OperationKind::Delete),
            ],
        );
    }
}
