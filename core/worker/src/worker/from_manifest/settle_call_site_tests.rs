//! The settlement of the end of an attempt and of a wake-up, run through a
//! worker of the core test child (real processes): the span that a worker
//! offers for an attempt that it killed at its deadline, and the count of a
//! wake-up that was lost with its child. The units of these two points have
//! their own tests; these tests run the call sites that make the points.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::json;

use super::loss_tests::send_attempts_when_open;
use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::loss_bodies::BLOCKING_TASK;
use super::test_child::recorded_handler_spans;
use super::tests::{ended_run, registered_class, until, END_WAIT};
use super::wake_up_seat_tests::{app_definitions, manifest_document_of, Children};
use super::wake_up_tests::assert_nothing_left;
use perennial_core_model::catalog::{RunEndKind, SeatEndCode};
use perennial_core_model::core::declarations::TaskOptionsSpec;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::TestDatabase;

/// The stored options of a task whose timeout is one second.
const TIMEOUT_OF_ONE_SECOND: &str = r#"{"timeout_micros": 1000000}"#;

/// The pause of a blocking task that outlives every bound of its test: only
/// a kill of its child ends it.
const BLOCKING_PAST_EVERY_BOUND_MICROS: u64 = 60_000_000;

/// The worker of the test exports spans, so its boot installs a span sink, which is one for the whole
/// process: the test runs in its own.
mod span_sink_tests {
    use super::*;
    use perennial_core_db::db_test_support::own_process::OwnProcess;

    const OWN_PROCESS: OwnProcess = OwnProcess::of_module(
        "worker::from_manifest::settle_call_site_tests::span_sink_tests",
        "ks_",
    );

    #[test]
    fn the_test_with_a_span_sink_runs_in_a_process_of_its_own() {
        OWN_PROCESS.run_module();
    }

    /// A blocking task that runs in an isolated child past its timeout cannot
    /// be stopped from inside: the worker kills the child at the deadline, the
    /// end of the attempt is `TASK_TIMEOUT`, and the worker offers the facts of
    /// the span that the killed child never ended. The span maker of the handler
    /// child records them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_task_killed_at_its_deadline_has_its_span_offered_by_the_settlement_of_its_attempt() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let tasks = [(BLOCKING_TASK, ExecutionMode::Isolated)];
        let mut definitions = app_definitions(&tasks, Vec::new());
        for task in &mut definitions.tasks {
            task.options = TaskOptionsSpec::from_encoded(TIMEOUT_OF_ONE_SECOND.as_bytes().to_vec());
        }
        let children = Children {
            isolated: 1,
            shared_async: 0,
            shared_thread: 0,
        };
        let database = TestDatabase::create_empty().await;
        let pid_directory = TestDir::new();
        let command = super::super::test_child::core_test_child_command(pid_directory.path());
        let mut document = manifest_document_of(database.url(), &command, &children, &tasks);
        document["worker_ended_spans"] =
            json!({"kind": "MAKE_SPANS", "endpoint": "http://127.0.0.1:4318/v1/traces"});
        let worker = RunningWorker::start(parsed(&document), definitions);
        let class = registered_class(&database).await;
        let pool = session_core_pool_for_test_url(database.url(), 2);
        let input = json!({ "micros": BLOCKING_PAST_EVERY_BOUND_MICROS }).to_string();
        let run = send_attempts_when_open(&pool, BLOCKING_TASK, class, input.as_bytes(), 1).await;

        let record = ended_run(&pool, run).await;
        assert_eq!(record.outcome, RunEndKind::Failed);
        assert_eq!(record.error_code.as_deref(), Some("TASK_TIMEOUT"));
        let expected = format!(
            "{run} {} TASK_TIMEOUT",
            SeatEndCode::TimeLimitAloneInOwnCode.as_str()
        );
        until("the handler child records the span", END_WAIT, || async {
            recorded_handler_spans(pid_directory.path()).contains(&expected)
        })
        .await;
        let spans = recorded_handler_spans(pid_directory.path());
        assert_eq!(
            spans
                .iter()
                .filter(|line| line.starts_with(&run.to_string()))
                .count(),
            1,
            "one span for the attempt: {spans:?}"
        );
        pool.close();
        let stopped = worker.stop().await;
        assert_stopped_clean(&stopped);
        let _children = assert_nothing_left(pid_directory.path(), &database).await;
        database.drop().await;
    }
}

/// The wake-ups that the worker on `port` counted under `seat_end`.
#[cfg(feature = "metrics-endpoint")]
async fn wake_ups_counted_under(port: u16, seat_end: SeatEndCode) -> u64 {
    let (_head, text) = super::metrics_scrape::get(port, "/metrics").await;
    let metric = "perennial_workflow_wake_ups_total{";
    let label = format!("seat_end=\"{}\"", seat_end.as_str());
    text.lines()
        .filter(|line| line.starts_with(metric) && line.contains(&label))
        .filter_map(|line| line.rsplit_once("} "))
        .map(|(_, count)| count.trim().parse::<u64>().expect("a counter value"))
        .sum()
}

/// A wake-up lost in a reused child (seat end 16) is written by the
/// settlement of the exit of its child, and that settlement counts it once
/// under its settled seat end: the end of a lost wake-up is not counted at
/// its end point.
#[cfg(feature = "metrics-endpoint")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_up_lost_in_a_reused_child_is_counted_once_under_its_settled_seat_end() {
    use super::metrics_scrape::free_port;
    use super::test_child::{CRASH_ONCE_FLOW, LEAF_FLOW};
    use super::wake_up_seat_tests::Workflow;
    use super::wake_up_tests::{ended_workflow_run, start_when_open, workflow_class};
    use perennial_core_model::core::declarations::WorkflowForm;

    let workflows: Vec<Workflow> = [LEAF_FLOW, CRASH_ONCE_FLOW]
        .into_iter()
        .map(|name| Workflow {
            name,
            form: WorkflowForm::DurableFunction,
            mode: ExecutionMode::SharedAsync,
            steps: Vec::new(),
        })
        .collect();
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let command = super::test_child::core_test_child_command(pid_directory.path());
    let children = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let port = free_port();
    let mut document = manifest_document_of(database.url(), &command, &children, &[]);
    document["metrics_endpoint"] =
        json!({"kind": "LISTEN_ADDRESS", "host": "127.0.0.1", "port": port});
    let worker = RunningWorker::start(parsed(&document), app_definitions(&[], workflows));
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let leaf = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    let _ended = ended_workflow_run(&pool, leaf).await;
    let flags = TestDir::new();
    let flag = flags.file("crash-once");
    std::fs::write(&flag, b"").expect("write the crash flag");
    let input = json!({ "crash_flag": flag }).to_string();
    let _crashing = start_when_open(&pool, CRASH_ONCE_FLOW, class, input.as_bytes()).await;

    until(
        "the lost wake-up is counted under its seat end",
        END_WAIT,
        || async { wake_ups_counted_under(port, SeatEndCode::LostInReusedChildProcess).await == 1 },
    )
    .await;
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let _children = assert_nothing_left(pid_directory.path(), &database).await;
    database.drop().await;
}
