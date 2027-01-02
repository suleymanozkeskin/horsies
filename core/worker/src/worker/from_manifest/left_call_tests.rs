//! A call that an attempt left behind in its isolated child, on PostgreSQL with
//! the core test child (a real process). The child runs the next attempt of the
//! same task run, and the call never runs as that attempt.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};

use super::loss_tests::send_attempts_when_open;
use super::test_child::left_call_bodies::{LEFT_CALL_TASK, TRY_AGAIN};
use super::tests::{ended_run, registered_class};
use super::wake_up_seat_tests::{app_definitions, Children, TestWorker};
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::core::declarations::TaskOptionsSpec;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::history::reads::detail::DecodedValue;

/// The attempts of the run. The last try of an isolated task runs in a fresh
/// child, so the second attempt must not be the last one.
const ATTEMPTS: i16 = 3;

/// The stored options of a task whose policy runs it again after
/// [`TRY_AGAIN`].
fn options_that_try_again() -> TaskOptionsSpec {
    let options = json!({
        "retry_policy": {
            "max_retries": ATTEMPTS - 1,
            "intervals_micros": [1_000_000, 1_000_000],
            "backoff_strategy": "fixed",
            "jitter_percent": 0,
            "max_delay_micros": null,
            "retry_for": [TRY_AGAIN],
        },
    });
    TaskOptionsSpec::from_encoded(options.to_string().into_bytes())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_that_an_attempt_left_in_its_isolated_child_never_writes_as_the_next_attempt() {
    let tasks = [(LEFT_CALL_TASK, ExecutionMode::Isolated)];
    let mut definitions = app_definitions(&tasks, Vec::new());
    definitions.error_codes = vec![TRY_AGAIN.to_owned()];
    for task in &mut definitions.tasks {
        task.options = options_that_try_again();
    }
    let children = Children {
        isolated: 1,
        shared_async: 0,
        shared_thread: 0,
    };
    let worker = TestWorker::start_with(&children, &tasks, definitions).await;
    let class = registered_class(&worker.database).await;
    let input = json!({ "class": class }).to_string();
    let run = send_attempts_when_open(
        &worker.pool,
        LEFT_CALL_TASK,
        class,
        input.as_bytes(),
        ATTEMPTS,
    )
    .await;

    let record = ended_run(&worker.pool, run).await;
    assert_eq!(record.outcome, RunEndKind::Completed, "{record:?}");
    assert_eq!(
        record.final_attempt,
        Some(2),
        "the second attempt ran in the process of the first one: {record:?}"
    );
    let written: Vec<(i16, i32)> = worker
        .database
        .client()
        .query(
            "SELECT attempt, seq FROM perennial.perennial_task_run_output WHERE task_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the output rows")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(
        written,
        Vec::<(i16, i32)>::new(),
        "the call of the first attempt wrote no output of the second one"
    );
    let Some(DecodedValue::Decoded(bytes)) = record.result else {
        panic!("the task returned a value");
    };
    let report: Value = serde_json::from_slice(&bytes).expect("the report is JSON");
    assert_eq!(report, json!({"left_call": "defect"}));
    let (_stopped, _children) = worker.stop().await;
}
