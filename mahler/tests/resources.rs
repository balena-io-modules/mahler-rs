use std::sync::atomic::{AtomicI32, Ordering};

use mahler::error::ErrorKind;
use mahler::extract::{Res, Target, View};
use mahler::job::update;
use mahler::state::State;
use mahler::task::{enforce, with_io, IO};
use mahler::worker::{SeekStatus, Worker};

#[derive(State, Debug, Clone, PartialEq)]
struct Counter {
    value: i32,
}

// Stands in for a resource that is not available in test environments, e.g. a
// database connection
struct Database {
    writes: AtomicI32,
}

fn increment(mut counter: View<i32>, Target(tgt): Target<i32>, db: Res<Database>) -> IO<i32> {
    enforce!(*counter < tgt);
    *counter += 1;

    // the resource is only used when the task runs
    with_io(counter, |counter| async move {
        db.writes.fetch_add(1, Ordering::SeqCst);
        Ok(counter)
    })
}

fn worker() -> Worker<Counter> {
    Worker::new().job("/value", update(increment))
}

#[test]
fn jobs_using_resources_can_be_planned_without_the_resource() {
    let worker = worker().initial_state(Counter { value: 0 }).unwrap();

    let workflow = worker
        .find_workflow(CounterTarget { value: 2 })
        .unwrap()
        .expect("a workflow should be found");

    assert_eq!(workflow.to_string().lines().count(), 2);
}

#[tokio::test]
async fn jobs_using_resources_run_with_the_resource() {
    let worker = worker()
        .resource(Database {
            writes: AtomicI32::new(0),
        })
        .initial_state(Counter { value: 0 })
        .unwrap();

    let (state, status) = worker
        .seek_target(CounterTarget { value: 2 })
        .await
        .unwrap();

    assert_eq!(status, SeekStatus::Success);
    assert_eq!(state, Counter { value: 2 });
}

#[tokio::test]
async fn running_a_job_fails_if_the_resource_is_missing() {
    let worker = worker().initial_state(Counter { value: 0 }).unwrap();

    let err = worker
        .seek_target(CounterTarget { value: 2 })
        .await
        .expect_err("running without the resource should fail");

    assert!(
        err.to_string().contains("no resource of type"),
        "unexpected error: {err}"
    );
    assert_eq!(err.kind(), ErrorKind::MissingResource);
}
