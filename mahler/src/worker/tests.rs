use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::extract::{SystemTarget, Target, View};
use crate::job::*;
use crate::task::*;
use serde::{Deserialize, Serialize};
use tokio::time::sleep;
use tracing_subscriber::fmt::format::FmtSpan;
use tracing_subscriber::{prelude::*, EnvFilter};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Counters(HashMap<String, i32>);

impl State for Counters {
    type Target = Self;
}

fn plus_one(mut counter: View<i32>, Target(tgt): Target<i32>) -> IO<i32> {
    if *counter < tgt {
        // Modify the counter if we are below target
        *counter += 1;
    }

    // Return the updated counter. The I/O part of the
    // effect will only be called if the job is chosen
    // in the workflow which will only happens if there are
    // changes
    with_io(counter, |counter| async {
        sleep(Duration::from_millis(10)).await;
        Ok(counter)
    })
}

fn buggy_plus_one(mut counter: View<i32>, Target(tgt): Target<i32>) -> View<i32> {
    if *counter < tgt {
        // This is the wrong operation
        *counter -= 1;
    }

    counter
}

fn init() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .pretty()
                .with_target(false)
                .with_thread_names(true)
                .with_thread_ids(true)
                .with_line_number(true)
                .with_span_events(FmtSpan::NEW | FmtSpan::CLOSE),
        )
        .with(EnvFilter::from_default_env())
        .try_init()
        .unwrap_or(());
}

#[tokio::test]
async fn test_worker_complex_state() {
    init();
    let worker = Worker::new()
        .job("/{counter}", update(plus_one))
        .initial_state(Counters(HashMap::from([
            ("one".to_string(), 0),
            ("two".to_string(), 0),
        ])))
        .unwrap();

    let (state, status) = worker
        .seek_target(Counters(HashMap::from([
            ("one".to_string(), 2),
            ("two".to_string(), 0),
        ])))
        .await
        .unwrap();

    assert_eq!(status, SeekStatus::Success);
    assert_eq!(
        state,
        Counters(HashMap::from([
            ("one".to_string(), 2),
            ("two".to_string(), 0),
        ]))
    );
}

#[tokio::test]
async fn test_worker_find_and_run_separately() {
    use std::pin::pin;

    init();
    let worker = Worker::new()
        .job("/{counter}", update(plus_one))
        .initial_state(Counters(HashMap::from([
            ("one".to_string(), 0),
            ("two".to_string(), 0),
        ])))
        .unwrap();

    let workflow = worker
        .find_workflow(Counters(HashMap::from([
            ("one".to_string(), 2),
            ("two".to_string(), 0),
        ])))
        .unwrap()
        .unwrap();

    // Run the workflow stream to completion
    let mut state = worker.state().unwrap();
    let mut status = WorkflowStatus::Success;
    {
        let mut stream = pin!(worker.run_workflow(workflow));
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                WorkerEvent::StateUpdated(new_state) => state = new_state,
                WorkerEvent::WorkflowFinished(last_status) => {
                    status = last_status;
                    break;
                }
            }
        }
    }

    assert_eq!(status, WorkflowStatus::Success);
    assert_eq!(
        state,
        Counters(HashMap::from([
            ("one".to_string(), 2),
            ("two".to_string(), 0),
        ]))
    );
}

#[tokio::test]
#[should_panic]
async fn test_worker_workflow_mismatch_should_fail() {
    init();
    let worker = Worker::new()
        .job("/{counter}", update(plus_one))
        .initial_state(Counters(HashMap::from([
            ("one".to_string(), 0),
            ("two".to_string(), 0),
        ])))
        .unwrap();

    let workflow = worker
        .find_workflow(Counters(HashMap::from([
            ("one".to_string(), 2),
            ("two".to_string(), 0),
        ])))
        .unwrap()
        .unwrap();

    // Create a different worker
    let worker = Worker::new()
        .job("/{counter}", update(plus_one))
        .initial_state(Counters(HashMap::from([
            ("one".to_string(), 0),
            ("two".to_string(), 0),
        ])))
        .unwrap();

    // This will panic
    let _ = worker.run_workflow(workflow);
}

#[tokio::test]
async fn test_worker_bug() {
    init();
    let worker = Worker::new()
        .job("", update(buggy_plus_one))
        .initial_state(0)
        .unwrap();

    let err = worker.seek_target(2).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::PlanningOverflow);
}

#[tokio::test]
async fn test_stream_yields_state_updates() {
    use std::pin::pin;

    init();
    let worker = Worker::new()
        .job("", update(plus_one))
        .initial_state(0)
        .unwrap();

    let workflow = worker.find_workflow(2).unwrap().unwrap();

    // Collect all state updates from the stream
    let mut results = Vec::new();
    {
        let mut stream = pin!(worker.run_workflow(workflow));
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                WorkerEvent::StateUpdated(state) => {
                    results.push(state);
                }
                WorkerEvent::WorkflowFinished(status) => {
                    assert_eq!(status, WorkflowStatus::Success);
                    break;
                }
            }
        }
    }

    assert_eq!(results, vec![1, 2]);
}

#[tokio::test]
async fn test_stream_with_no_sensors_closes_on_completion() {
    use std::pin::pin;

    init();
    let worker = Worker::new()
        .job("", update(plus_one))
        .initial_state(0)
        .unwrap();

    let workflow = worker.find_workflow(1).unwrap().unwrap();
    let mut event_count = 0;
    {
        let mut stream = pin!(worker.run_workflow(workflow));
        while let Some(event) = stream.next().await {
            event_count += 1;
            if let WorkerEvent::WorkflowFinished(status) = event.unwrap() {
                assert_eq!(status, WorkflowStatus::Success);
            }
        }
    }

    // Should have: StateUpdated, WorkflowComplete
    assert_eq!(event_count, 2);
}

#[tokio::test]
async fn test_view_flush_propagates_to_stream() {
    use std::pin::pin;

    init();

    // Create a job that flushes intermediate changes
    fn plus_four(mut counter: View<i32>, Target(tgt): Target<i32>) -> IO<i32, Error> {
        let initial = *counter;
        if tgt - *counter >= 4 {
            *counter += 4;
        }

        with_io(counter, move |mut counter| async move {
            // reset counter
            *counter = initial;

            // Simulate a long-running task with multiple flushes
            for _ in 0..3 {
                *counter += 1;
                counter.flush().await?;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            // one more change after progress reports
            *counter += 1;
            Ok(counter)
        })
    }

    let worker = Worker::new()
        .job("", update(plus_four))
        .initial_state(0)
        .unwrap();
    let workflow = worker.find_workflow(4).unwrap().unwrap();

    let mut results = Vec::new();
    {
        let mut stream = pin!(worker.run_workflow(workflow));
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                WorkerEvent::StateUpdated(state) => {
                    results.push(state);
                }
                WorkerEvent::WorkflowFinished(status) => {
                    assert_eq!(status, WorkflowStatus::Success);
                    break;
                }
            }
        }
    }

    // We should see intermediate states from flushes: 1, 2, 3, 4
    assert!(
        results.len() >= 4,
        "Expected at least 4 updates, got {}: {:?}",
        results.len(),
        results
    );

    assert_eq!(results[0], 1);
    assert_eq!(results[1], 2);
    assert_eq!(results[2], 3);
    assert_eq!(results[3], 4);
}

#[tokio::test]
async fn test_flushed_changes_rollback_on_error() {
    use std::pin::pin;

    init();

    // Create a job that flushes changes then fails
    fn failing_after_flush(mut counter: View<i32>, Target(tgt): Target<i32>) -> IO<i32, Error> {
        let initial = *counter;
        if tgt - *counter >= 4 {
            *counter += 4;
        }

        with_io(counter, move |mut counter| async move {
            // reset counter
            *counter = initial;

            // Simulate a long-running task with multiple flushes
            for _ in 0..3 {
                *counter += 1;
                counter.flush().await?;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }

            // Return an error before the final flush
            Err(Error::runtime("simulated error"))
        })
    }

    let worker = Worker::new()
        .job("", update(failing_after_flush))
        .initial_state(0)
        .unwrap();

    let workflow = worker.find_workflow(4).unwrap().unwrap();
    let mut results = Vec::new();
    let mut final_status = WorkflowStatus::Success;
    {
        let mut stream = pin!(worker.run_workflow(workflow));
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                WorkerEvent::StateUpdated(state) => {
                    results.push(state);
                }
                WorkerEvent::WorkflowFinished(status) => {
                    final_status = status;
                    break;
                }
            }
        }
    }

    assert!(matches!(final_status, WorkflowStatus::Aborted(_)));

    assert!(
        results.len() >= 4,
        "Expected at least 4 updates, got {}: {:?}",
        results.len(),
        results
    );

    // We should see the intermediate results before the roll-back
    assert_eq!(results[0], 1);
    assert_eq!(results[1], 2);
    assert_eq!(results[2], 3);
    assert_eq!(results[3], 0); // rollback
}

// ==================== Sensor Tests ====================
// Note: Sensor updates during workflow execution are delivered through the stream.
// Sensors are only polled during active workflow execution.

#[tokio::test]
async fn test_sensor_updates_during_workflow() {
    use std::pin::pin;

    init();

    // Simple state with just temperature
    #[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
    struct TempState {
        temperature: i32,
        target_val: i32,
    }

    impl State for TempState {
        type Target = Self;
    }

    fn update_target(mut state: View<TempState>, Target(tgt): Target<TempState>) -> IO<TempState> {
        if state.target_val != tgt.target_val {
            state.target_val = tgt.target_val;
        }

        with_io(state, |state| async move {
            // Sleep to give sensor time to emit updates
            tokio::time::sleep(Duration::from_millis(100)).await;
            Ok(state)
        })
    }

    let worker: Worker<TempState, _> = Worker::new()
        .job("", update(update_target))
        .sensor("/temperature", || {
            async_stream::stream! {
                for temp in [25, 26, 27] {
                    yield temp;
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
            }
        })
        .initial_state(TempState {
            temperature: 20,
            target_val: 0,
        })
        .unwrap();

    let workflow = worker
        .find_workflow(TempState {
            temperature: 20,
            target_val: 1,
        })
        .unwrap()
        .unwrap();
    // Collect temperature updates during workflow execution
    let mut temp_updates = Vec::new();
    {
        let mut stream = pin!(worker.run_workflow(workflow));
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                WorkerEvent::StateUpdated(state) => {
                    temp_updates.push(state.temperature);
                }
                WorkerEvent::WorkflowFinished(_) => {
                    break;
                }
            }
        }
    }

    // We should see sensor updates interleaved with workflow execution
    assert!(
        !temp_updates.is_empty(),
        "Expected some temperature updates, got none"
    );
}

#[tokio::test]
async fn test_sensor_initial_subscription_for_existing_state() {
    use std::pin::pin;

    init();

    // Tests that sensors are created for paths that exist at startup
    #[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
    struct InnerClimate {
        temperature: i32,
        humidity: i32,
        target: i32,
    }

    impl State for InnerClimate {
        type Target = Self;
    }

    fn update_target(
        mut state: View<InnerClimate>,
        Target(tgt): Target<InnerClimate>,
    ) -> IO<InnerClimate> {
        if state.target != tgt.target {
            state.target = tgt.target;
        }

        with_io(state, |state| async move {
            // Sleep to give sensors time to emit
            tokio::time::sleep(Duration::from_millis(100)).await;
            Ok(state)
        })
    }

    // Track which sensors were created
    let created = Arc::new(tokio::sync::RwLock::new(Vec::new()));

    let created_temp = Arc::clone(&created);
    let temp_sensor = move || {
        let created = Arc::clone(&created_temp);
        async_stream::stream! {
            {
                let mut c = created.write().await;
                c.push("temperature".to_string());
            }
            yield 25;
        }
    };

    let created_humid = Arc::clone(&created);
    let humidity_sensor = move || {
        let created = Arc::clone(&created_humid);
        async_stream::stream! {
            {
                let mut c = created.write().await;
                c.push("humidity".to_string());
            }
            yield 60;
        }
    };

    let worker: Worker<InnerClimate, _> = Worker::new()
        .job("", update(update_target))
        .sensor("/temperature", temp_sensor)
        .sensor("/humidity", humidity_sensor)
        .initial_state(InnerClimate {
            temperature: 20,
            humidity: 50,
            target: 0,
        })
        .unwrap();

    let workflow = worker
        .find_workflow(InnerClimate {
            temperature: 20,
            humidity: 50,
            target: 1,
        })
        .unwrap()
        .unwrap();

    // Trigger a workflow to activate sensors
    {
        let mut stream = pin!(worker.run_workflow(workflow));
        while let Some(event) = stream.next().await {
            if matches!(event.unwrap(), WorkerEvent::WorkflowFinished { .. }) {
                break;
            }
        }
    }

    // Check that sensors were created
    let created = created.read().await;
    assert!(
        created.contains(&"temperature".to_string()),
        "temperature sensor not created"
    );
    assert!(
        created.contains(&"humidity".to_string()),
        "humidity sensor not created"
    );
}

#[tokio::test]
async fn test_stream_continues_reporting_sensors_after_workflow_completes() {
    use std::pin::pin;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    init();

    #[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
    struct SensorState {
        value: i32,
        target_val: i32,
    }

    impl State for SensorState {
        type Target = Self;
    }

    fn update_target(
        mut state: View<SensorState>,
        Target(tgt): Target<SensorState>,
    ) -> View<SensorState> {
        if state.target_val != tgt.target_val {
            state.target_val = tgt.target_val;
        }
        state
    }

    // Sensor that emits values continuously
    let sensor_emit_count = Arc::new(AtomicUsize::new(0));
    let sensor_emit_count_clone = Arc::clone(&sensor_emit_count);

    let worker: Worker<SensorState, _> = Worker::new()
        .job("", update(update_target))
        .sensor("/value", move || {
            let count = Arc::clone(&sensor_emit_count_clone);
            async_stream::stream! {
                for i in 1..=5 {
                    count.fetch_add(1, AtomicOrdering::SeqCst);
                    yield i * 10;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        })
        .initial_state(SensorState {
            value: 0,
            target_val: 0,
        })
        .unwrap();

    let interrupt = CancellationToken::new();
    let interrupt_clone = interrupt.clone();

    // Collect all state updates
    let mut updates_before_complete = Vec::new();
    let mut updates_after_complete = Vec::new();
    let mut workflow_completed = false;

    let workflow = worker
        .find_workflow(SensorState {
            value: 0,
            target_val: 1,
        })
        .unwrap()
        .unwrap();
    {
        let mut stream = pin!(worker.run_workflow(workflow));

        // Collect updates, continuing after WorkflowComplete
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                WorkerEvent::StateUpdated(state) => {
                    if workflow_completed {
                        updates_after_complete.push(state.value);
                    } else {
                        updates_before_complete.push(state.value);
                    }
                }
                WorkerEvent::WorkflowFinished(status) => {
                    assert_eq!(status, WorkflowStatus::Success);
                    workflow_completed = true;
                    // Continue polling to get more sensor updates
                    // Set interrupt after getting a few more updates
                    let interrupt = interrupt_clone.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(80)).await;
                        interrupt.cancel();
                    });
                }
            }
        }
    }

    assert!(workflow_completed, "Workflow should have completed");
    assert!(
        !updates_after_complete.is_empty(),
        "Expected sensor updates after workflow completion, got none. \
         Before: {:?}, After: {:?}",
        updates_before_complete,
        updates_after_complete
    );

    // Verify sensor continued emitting after workflow completed
    let total_emits = sensor_emit_count.load(AtomicOrdering::SeqCst);
    assert!(
        total_emits >= 2,
        "Expected sensor to emit multiple times, got {}",
        total_emits
    );
}

#[tokio::test]
async fn test_sensor_writes_do_not_create_subscriptions() {
    init();

    #[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
    struct Room {
        // the path does not exist until the sensor writes it
        #[serde(skip_serializing_if = "Option::is_none")]
        temperature: Option<i32>,
    }

    #[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
    struct Home {
        room: Room,
    }

    impl State for Home {
        type Target = Self;
    }

    // the builder for the nested sensor fails because the
    // temperature is not a string
    fn failing_sensor(_: View<String>) -> impl Stream<Item = i32> {
        tokio_stream::empty()
    }

    let worker: Worker<Home, _> = Worker::new()
        .sensor("/room", || {
            tokio_stream::iter([Room {
                temperature: Some(25),
            }])
        })
        .sensor("/room/temperature", failing_sensor)
        .initial_state(Home {
            room: Room { temperature: None },
        })
        .unwrap();

    let updates: Vec<_> = worker.listen().collect().await;

    assert_eq!(
        updates.into_iter().collect::<Result<Vec<_>>>().unwrap(),
        vec![Home {
            room: Room {
                temperature: Some(25)
            }
        }]
    );
}

#[tokio::test]
async fn test_workflow_interrupted_when_stream_dropped() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};

    init();

    #[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
    struct SlowState {
        value: i32,
    }

    impl State for SlowState {
        type Target = Self;
    }

    // Track how many tasks actually completed their IO
    let tasks_completed = Arc::new(AtomicUsize::new(0));
    let tasks_started = Arc::new(AtomicUsize::new(0));
    let workflow_was_interrupted = Arc::new(AtomicBool::new(false));

    let tasks_completed_clone = Arc::clone(&tasks_completed);
    let tasks_started_clone = Arc::clone(&tasks_started);

    fn slow_increment(
        mut state: View<SlowState>,
        Target(tgt): Target<SlowState>,
        tasks_started: Arc<AtomicUsize>,
        tasks_completed: Arc<AtomicUsize>,
    ) -> IO<SlowState> {
        if state.value < tgt.value {
            state.value += 1;
        }

        with_io(state, move |state| {
            let started = tasks_started;
            let completed = tasks_completed;
            async move {
                started.fetch_add(1, AtomicOrdering::SeqCst);
                // Long sleep to simulate slow IO
                tokio::time::sleep(Duration::from_millis(200)).await;
                completed.fetch_add(1, AtomicOrdering::SeqCst);
                Ok(state)
            }
        })
    }

    let worker: Worker<SlowState, _> = Worker::new()
        .job(
            "",
            update({
                let started = Arc::clone(&tasks_started_clone);
                let completed = Arc::clone(&tasks_completed_clone);
                move |state: View<SlowState>, tgt: Target<SlowState>| {
                    slow_increment(state, tgt, Arc::clone(&started), Arc::clone(&completed))
                }
            }),
        )
        .initial_state(SlowState { value: 0 })
        .unwrap();

    let workflow = worker
        .find_workflow(SlowState { value: 5 })
        .unwrap()
        .unwrap();
    // Start seeking a target that requires multiple slow tasks
    let workflow_was_interrupted_clone = Arc::clone(&workflow_was_interrupted);
    {
        use std::pin::pin;

        let mut stream = pin!(worker.run_workflow(workflow));

        // Wait for at least one task to start
        while tasks_started.load(AtomicOrdering::SeqCst) == 0 {
            // Poll the stream to start the workflow
            if let Some(event) = stream.next().await {
                if let WorkerEvent::WorkflowFinished(status) = event.unwrap() {
                    if status == WorkflowStatus::Success {
                        workflow_was_interrupted_clone.store(true, AtomicOrdering::SeqCst);
                    }
                    break;
                }
            }
        }

        // Drop the stream while tasks are still running
        // (stream goes out of scope here)
    }

    // Give some time for any in-flight tasks to potentially complete
    tokio::time::sleep(Duration::from_millis(50)).await;

    let started = tasks_started.load(AtomicOrdering::SeqCst);
    let completed = tasks_completed.load(AtomicOrdering::SeqCst);

    // The workflow should have been interrupted - not all 5 tasks should complete
    assert!(
        completed < 5,
        "Expected workflow to be interrupted before all tasks completed. \
         Started: {}, Completed: {}",
        started,
        completed
    );
}

fn plus_two(counter: View<i32>, tgt: Target<i32>) -> Vec<Task> {
    if *tgt - *counter < 2 {
        // Returning an empty result tells the planner
        // the task is not applicable to reach the target
        return vec![];
    }

    vec![plus_one.with_target(*tgt), plus_one.with_target(*tgt)]
}

// ==================== Hook Tests ====================

#[test]
fn test_hooks_appended_in_registration_order() {
    use crate::dag::{seq, Dag};

    init();

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    struct MyState {
        value: i32,
        needs_cleanup: bool,
        needs_sync: bool,
    }

    impl State for MyState {
        type Target = Self;
    }

    fn increment(mut state: View<MyState>, Target(tgt): Target<MyState>) -> View<MyState> {
        if state.value < tgt.value {
            state.value += 1;
        }
        state
    }

    fn do_cleanup(mut state: View<MyState>) -> Option<View<MyState>> {
        if !state.needs_cleanup {
            // Return None to signal ConditionNotMet
            return None;
        }
        state.needs_cleanup = false;
        Some(state)
    }

    fn do_sync(mut state: View<MyState>) -> Option<View<MyState>> {
        if !state.needs_sync {
            return None;
        }
        state.needs_sync = false;
        Some(state)
    }

    let worker = Worker::new()
        .job("", update(increment))
        .hook(do_cleanup)
        .hook(do_sync)
        .initial_state(MyState {
            value: 0,
            needs_cleanup: true,
            needs_sync: true,
        })
        .unwrap();

    let workflow = worker
        .find_workflow(MyState {
            value: 2,
            needs_cleanup: true,
            needs_sync: true,
        })
        .unwrap()
        .unwrap();

    // The hooks should appear after the main workflow tasks, in registration order
    let expected: Dag<&str> = seq!(
        "mahler::worker::tests::test_hooks_appended_in_registration_order::increment()",
        "mahler::worker::tests::test_hooks_appended_in_registration_order::increment()",
        "mahler::worker::tests::test_hooks_appended_in_registration_order::do_cleanup()",
        "mahler::worker::tests::test_hooks_appended_in_registration_order::do_sync()",
    );

    assert_eq!(workflow.to_string(), expected.to_string());
}

#[test]
fn test_hook_with_description() {
    use crate::dag::{seq, Dag};

    init();

    fn do_sync(mut counter: View<i32>) -> Option<View<i32>> {
        if *counter == 0 {
            return None;
        }
        *counter = 0;
        Some(counter)
    }

    let worker = Worker::new()
        .hook(do_sync.with_description(|| "sync the counter"))
        .initial_state(1)
        .unwrap();

    let workflow = worker.find_workflow(1).unwrap().unwrap();

    let expected: Dag<&str> = seq!("sync the counter");

    assert_eq!(workflow.to_string(), expected.to_string());
}

#[test]
fn test_hook_skipped_when_condition_not_met() {
    init();

    // condition is never met for a positive counter
    fn skipped_hook(mut counter: View<i32>) -> Option<View<i32>> {
        if *counter >= 0 {
            // Return None to signal ConditionNotMet
            return None;
        }
        *counter = 0;
        Some(counter)
    }

    fn reset(mut counter: View<i32>) -> Option<View<i32>> {
        if *counter > 0 {
            *counter = 0;
            return Some(counter);
        }
        None
    }

    let worker = Worker::new()
        .job("", update(plus_one))
        .hook(skipped_hook)
        .hook(reset)
        .initial_state(0)
        .unwrap();

    let workflow = worker.find_workflow(2).unwrap().unwrap();

    let workflow_str = workflow.to_string();
    assert!(
        !workflow_str.contains("skipped_hook"),
        "hook with unmet condition should be skipped: {workflow_str}",
    );
    assert!(
        workflow_str.contains("reset"),
        "hook with met condition should still be planned: {workflow_str}",
    );
}

#[test]
fn test_hook_that_does_not_clear_trigger_is_planned_on_every_apply() {
    init();

    // the condition is met and the hook state changes do not clear it,
    // so the hook runs on every apply
    fn every_apply_hook(counter: View<i32>) -> Option<View<i32>> {
        if *counter > 0 {
            return Some(counter);
        }
        None
    }

    let worker = Worker::new()
        .job("", update(plus_one))
        .hook(every_apply_hook)
        .initial_state(1)
        .unwrap();

    // the hook is planned exactly once per apply, even on a no-op apply
    let workflow = worker.find_workflow(1).unwrap().unwrap();
    let workflow_str = workflow.to_string();
    assert_eq!(
        workflow_str.matches("every_apply_hook").count(),
        1,
        "hook should be planned exactly once per apply: {workflow_str}",
    );

    // a subsequent apply plans the hook again
    let workflow = worker.find_workflow(2).unwrap().unwrap();
    let workflow_str = workflow.to_string();
    assert_eq!(
        workflow_str.matches("every_apply_hook").count(),
        1,
        "hook should be planned again on the next apply: {workflow_str}",
    );
}

#[test]
fn test_hooks_planned_when_workflow_is_empty() {
    init();

    fn reset(mut counter: View<i32>) -> Option<View<i32>> {
        if *counter > 0 {
            *counter = 0;
            return Some(counter);
        }
        None
    }

    let worker = Worker::new()
        .job("", update(plus_one))
        .hook(reset)
        .initial_state(2)
        .unwrap();

    // the target is already met, but the pending hook is still planned
    let workflow = worker.find_workflow(2).unwrap().unwrap();
    let workflow_str = workflow.to_string();
    assert!(
        workflow_str.contains("reset"),
        "pending hook should be planned on an empty workflow: {workflow_str}",
    );

    // find_plan does not include hooks
    let workflow = worker.find_plan(2).unwrap().unwrap();
    assert!(workflow.is_empty());
}

#[test]
fn test_find_plan_does_not_include_hooks() {
    init();

    fn reset(mut counter: View<i32>) -> Option<View<i32>> {
        if *counter > 0 {
            *counter = 0;
            return Some(counter);
        }
        None
    }

    let worker = Worker::new()
        .job("", update(plus_one))
        .hook(reset)
        .initial_state(0)
        .unwrap();

    let workflow = worker.find_plan(2).unwrap().unwrap();

    let workflow_str = workflow.to_string();
    assert!(
        !workflow_str.contains("reset"),
        "find_workflow should not include hooks: {workflow_str}",
    );
}

#[test]
fn test_no_hooks_when_not_configured() {
    use crate::dag::{seq, Dag};

    init();

    let worker = Worker::new()
        .job("", update(plus_one))
        .initial_state(0)
        .unwrap();

    let workflow = worker.find_workflow(2).unwrap().unwrap();

    let expected: Dag<&str> = seq!(
        "mahler::worker::tests::plus_one()",
        "mahler::worker::tests::plus_one()",
    );
    assert_eq!(workflow.to_string(), expected.to_string());
}

#[test]
fn test_no_hooks_when_no_plan_found() {
    init();

    fn noop() {}

    let worker: Worker<i32, _> = Worker::new().hook(noop).initial_state(0).unwrap();

    // No jobs registered, so no workflow can reach the target
    let workflow = worker.find_workflow(1).unwrap();
    assert!(workflow.is_none());
}

#[tokio::test]
async fn test_hooks_executed_in_registration_order() {
    init();

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    struct MyState {
        value: i32,
        needs_cleanup: bool,
        needs_sync: bool,
    }

    impl State for MyState {
        type Target = Self;
    }

    fn increment(mut state: View<MyState>, Target(tgt): Target<MyState>) -> IO<MyState> {
        if state.value < tgt.value {
            state.value += 1;
        }

        with_io(state, |state| async { Ok(state) })
    }

    fn add_hundred(mut state: View<MyState>) -> Option<View<MyState>> {
        if !state.needs_cleanup {
            return None;
        }
        state.needs_cleanup = false;
        state.value += 100;
        Some(state)
    }

    fn double(mut state: View<MyState>) -> Option<View<MyState>> {
        if !state.needs_sync {
            return None;
        }
        state.needs_sync = false;
        state.value *= 2;
        Some(state)
    }

    let worker = Worker::new()
        .job("", update(increment))
        .hook(add_hundred)
        .hook(double)
        .initial_state(MyState {
            value: 0,
            needs_cleanup: true,
            needs_sync: true,
        })
        .unwrap();

    let (state, status) = worker
        .seek_target(MyState {
            value: 2,
            needs_cleanup: true,
            needs_sync: true,
        })
        .await
        .unwrap();

    assert_eq!(status, SeekStatus::Success);
    // hooks run after the main tasks and in registration order: (2 + 100) * 2
    assert_eq!(
        state,
        MyState {
            value: 204,
            needs_cleanup: false,
            needs_sync: false,
        }
    );
}

#[tokio::test]
async fn test_hooks_run_on_noop_apply() {
    init();

    fn reset(mut counter: View<i32>) -> Option<View<i32>> {
        if *counter > 0 {
            *counter = 0;
            return Some(counter);
        }
        None
    }

    let worker = Worker::new()
        .job("", update(plus_one))
        .hook(reset)
        .initial_state(2)
        .unwrap();

    // the target is already met, but the pending hook still runs
    let (state, status) = worker.seek_target(2).await.unwrap();
    assert_eq!(status, SeekStatus::Success);
    assert_eq!(state, 0);
}

// State with internal fields, so the target type differs from the state type
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct SyncState {
    value: i32,
    needs_sync: bool,
    synced_value: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct SyncStateTarget {
    value: i32,
}

impl State for SyncState {
    type Target = SyncStateTarget;
}

fn sync_increment(mut state: View<SyncState>, Target(tgt): Target<SyncState>) -> View<SyncState> {
    if state.value < tgt.value {
        state.value += 1;
        state.needs_sync = true;
    }
    state
}

fn sync_with_system_target(
    mut state: View<SyncState>,
    SystemTarget(tgt): SystemTarget<SyncState>,
) -> Option<View<SyncState>> {
    if !state.needs_sync {
        return None;
    }
    state.needs_sync = false;
    state.synced_value = tgt.value;
    Some(state)
}

#[tokio::test]
async fn test_hook_extracts_system_target() {
    init();

    let worker = Worker::new()
        .job("", update(sync_increment))
        .hook(sync_with_system_target)
        .initial_state(SyncState {
            value: 0,
            needs_sync: false,
            synced_value: 0,
        })
        .unwrap();

    let (state, status) = worker
        .seek_target(SyncStateTarget { value: 2 })
        .await
        .unwrap();

    assert_eq!(status, SeekStatus::Success);
    assert_eq!(
        state,
        SyncState {
            value: 2,
            needs_sync: false,
            synced_value: 2,
        }
    );
}

#[tokio::test]
async fn test_method_hook_propagates_system_target_to_children() {
    init();

    fn sync_method(state: View<SyncState>) -> Option<Vec<Task>> {
        if !state.needs_sync {
            return None;
        }
        Some(vec![sync_with_system_target.into_task()])
    }

    let worker = Worker::new()
        .job("", update(sync_increment))
        .job("", none(sync_with_system_target))
        .hook(sync_method)
        .initial_state(SyncState {
            value: 0,
            needs_sync: false,
            synced_value: 0,
        })
        .unwrap();

    let (state, status) = worker
        .seek_target(SyncStateTarget { value: 2 })
        .await
        .unwrap();

    assert_eq!(status, SeekStatus::Success);
    assert_eq!(
        state,
        SyncState {
            value: 2,
            needs_sync: false,
            synced_value: 2,
        }
    );
}

#[tokio::test]
async fn it_uses_the_current_state_as_system_target_when_running_tasks() {
    init();

    let worker = Worker::new()
        .job("", update(sync_with_system_target))
        .initial_state(SyncState {
            value: 3,
            needs_sync: true,
            synced_value: 0,
        })
        .unwrap();

    let (state, status) = worker
        .run_task(sync_with_system_target.into_task())
        .await
        .unwrap();

    assert_eq!(status, WorkflowStatus::Success);
    assert_eq!(
        state,
        SyncState {
            value: 3,
            needs_sync: false,
            synced_value: 3,
        }
    );
}

#[tokio::test]
async fn it_allows_running_atomic_tasks() {
    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Counters(HashMap<String, i32>);

    impl State for Counters {
        type Target = Self;
    }

    let worker = Worker::new()
        .job("/{counter}", update(plus_one))
        .job("/{counter}", update(plus_two))
        .initial_state(Counters(HashMap::from([
            ("one".to_string(), 1),
            ("two".to_string(), 0),
        ])))
        .unwrap();

    let task = plus_one.with_target(3).with_arg("counter", "one");
    let (state, status) = worker.run_task(task).await.unwrap();

    assert_eq!(status, WorkflowStatus::Success);
    assert_eq!(
        state,
        Counters(HashMap::from([
            ("one".to_string(), 2),
            ("two".to_string(), 0),
        ]))
    );
}

#[tokio::test]
async fn it_allows_testing_compound_tasks() {
    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Counters(HashMap<String, i32>);

    impl State for Counters {
        type Target = Self;
    }

    let worker: Worker<Counters, _> = Worker::new()
        .job("/{counter}", update(plus_one))
        .job("/{counter}", update(plus_two))
        .initial_state(Counters(HashMap::from([
            ("one".to_string(), 0),
            ("two".to_string(), 0),
        ])))
        .unwrap();

    let task = plus_two.with_target(3).with_arg("counter", "one");
    let (state, status) = worker.run_task(task).await.unwrap();

    assert_eq!(status, WorkflowStatus::Success);
    assert_eq!(
        state,
        Counters(HashMap::from([
            ("one".to_string(), 2),
            ("two".to_string(), 0),
        ]))
    );
}
