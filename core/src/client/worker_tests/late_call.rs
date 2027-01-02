//! A call of `attempt.app` that holds its place in the worker when its attempt
//! ends, on PostgreSQL with the core test child (a real process): the attempt
//! returns, passes its timeout, is cancelled, or loses its claim. The call
//! writes nothing, and the thread that made it reads `ATTEMPT_LOST_CLAIM`.
//!
//! The call cancels another task run. A session of the test holds the entry of
//! that run, so the call waits in the worker until the attempt ended.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::json;
use tokio_postgres::Client;
use uuid::Uuid;

use crate::client::worker_tests::relay::client_of_the_worker;
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::core::declarations::TaskOptionsSpec;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::owed_notices::{drain_run, RunDeadline};
use perennial_core_store::broker::task_run_cancel::test_cancels::cancel_of;
use perennial_core_store::broker::task_run_cancel::{
    cancel_task_run, CancelScope, CancelTaskRunCause, CancelTaskRunOutcome,
};
use perennial_core_store::history::enqueue::{TaskSendDue, TaskSendItem};
use perennial_core_store::test_support::connect;
use perennial_core_worker::worker::from_manifest::test_child::late_call_bodies::LATE_CALL_TASK;
use perennial_core_worker::worker::from_manifest::test_child::ECHO_TASK;
use perennial_core_worker::worker::from_manifest::tests::{
    ended_run, registered_class, send_item_when_open, send_named_when_open, END_WAIT, POLL,
};
use perennial_core_worker::worker::from_manifest::wake_up_seat_tests::{
    app_definitions, Children, TestWorker,
};

/// The stored options of the late call task: a timeout that leaves the call the
/// time to reach the worker, and a grace that its body does not use up.
const TIMEOUT_OF_FIVE_SECONDS: &str =
    r#"{"timeout_micros":5000000,"cancel_grace_micros":30000000}"#;
/// The options for the other ends: no order of the test reaches this timeout.
const TIMEOUT_OF_TWO_MINUTES: &str =
    r#"{"timeout_micros":120000000,"cancel_grace_micros":30000000}"#;

/// The delay of the task run that the call cancels: no worker claims it while
/// the test reads.
const TARGET_DELAY: Duration = Duration::from_secs(3_600);

/// How the attempt ends while its call is in the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttemptEnds {
    /// Its body returns.
    Returned,
    /// Its timeout passes.
    TimedOut,
    /// An operator cancels its run.
    Cancelled,
    /// Another claim takes its entry.
    LostItsClaim,
}

impl AttemptEnds {
    const fn options(self) -> &'static str {
        match self {
            Self::TimedOut => TIMEOUT_OF_FIVE_SECONDS,
            Self::Returned | Self::Cancelled | Self::LostItsClaim => TIMEOUT_OF_TWO_MINUTES,
        }
    }
}

/// A worker with one isolated child whose attempts serve `attempt.app`.
async fn started_worker(ends: AttemptEnds) -> TestWorker {
    let tasks = [
        (LATE_CALL_TASK, ExecutionMode::Isolated),
        (ECHO_TASK, ExecutionMode::Isolated),
    ];
    let mut definitions = app_definitions(&tasks, Vec::new());
    definitions.tasks[0].options =
        TaskOptionsSpec::from_encoded(ends.options().as_bytes().to_vec());
    let client = client_of_the_worker(&definitions, SendsAndStarts::Allowed);
    let children = Children {
        isolated: 1,
        shared_async: 0,
        shared_thread: 0,
    };
    TestWorker::start_serving_app(&children, &tasks, definitions, client.attempt_app()).await
}

/// Waits until `is_there` gives a value; panics with `what` after [`END_WAIT`].
async fn seen_within<T, F>(what: &str, mut is_there: impl FnMut() -> F) -> T
where
    F: std::future::Future<Output = Option<T>>,
{
    let looked = tokio::time::timeout(END_WAIT, async {
        loop {
            match is_there().await {
                Some(found) => break found,
                None => tokio::time::sleep(POLL).await,
            }
        }
    })
    .await;
    looked.unwrap_or_else(|_elapsed| panic!("{what} was not seen within {END_WAIT:?}"))
}

/// Waits until a session of the database waits for a row lock: the call holds
/// its place in the worker, and its transaction is open.
async fn call_waits_for_the_entry(observer: &Client) {
    seen_within("the wait of the call", || async {
        let waiting: i64 = observer
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event_type = 'Lock' \
                   AND wait_event IN ('transactionid', 'tuple')",
                &[],
            )
            .await
            .expect("read the lock waits")
            .get(0);
        (waiting > 0).then_some(())
    })
    .await;
}

/// Ends the attempt of `run` as `ends` says and waits until its end is
/// committed. The body returns when `returns_when` exists.
async fn end_the_attempt(worker: &TestWorker, run: Uuid, ends: AttemptEnds, returns_when: &str) {
    let outcome = match ends {
        AttemptEnds::Returned => {
            std::fs::write(returns_when, "").expect("let the body return");
            RunEndKind::Completed
        }
        AttemptEnds::TimedOut => RunEndKind::Failed,
        AttemptEnds::Cancelled => {
            let cancel = cancel_of(
                run,
                None,
                CancelTaskRunCause::Operator,
                CancelScope::StopIfRunning,
            );
            let requested = cancel_task_run(&worker.pool, StatementLog::Off, &cancel, None)
                .await
                .expect("the cancel");
            assert!(
                matches!(requested, CancelTaskRunOutcome::CancelRequested { .. }),
                "{requested:?}"
            );
            let _drained = drain_run(&worker.pool, RunDeadline::EachDrain).await;
            RunEndKind::Cancelled
        }
        AttemptEnds::LostItsClaim => {
            let taken = worker
                .database
                .client()
                .execute(
                    "UPDATE perennial.perennial_attempt_queue \
                     SET claim_generation = nextval('perennial.perennial_claim_generation') \
                     WHERE task_run_id = $1 AND state = 3",
                    &[&run],
                )
                .await
                .expect("give the entry another claim");
            assert_eq!(taken, 1);
            return;
        }
    };
    let record = ended_run(&worker.pool, run).await;
    assert_eq!(record.outcome, outcome, "{ends:?}: {record:?}");
}

/// The state of the entry of `target`, and how many commands name the run.
async fn facts_of_the_target(observer: &Client, target: Uuid) -> (i16, i64) {
    let row = observer
        .query_one(
            "SELECT (SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1), \
                    (SELECT count(*) FROM perennial.perennial_operator_commands WHERE subject_id = $1)",
            &[&target],
        )
        .await
        .expect("read the target");
    (row.get(0), row.get(1))
}

/// Runs an attempt whose call waits in the worker while the attempt ends as
/// `ends` says, lets the call go on, and checks that it wrote nothing.
async fn assert_a_late_call_is_refused(ends: AttemptEnds) {
    let worker = started_worker(ends).await;
    let class = registered_class(&worker.database).await;
    let mut delayed = TaskSendItem::new(ECHO_TASK, class, b"{}".to_vec());
    delayed.due = TaskSendDue::AfterDelay(TARGET_DELAY);
    let target = send_item_when_open(&worker.pool, &delayed).await;
    let holder = connect(worker.database.url()).await;
    holder.batch_execute("BEGIN").await.expect("begin");
    let _held = holder
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR UPDATE",
            &[&target],
        )
        .await
        .expect("hold the entry of the target");
    let dir = TestDir::new();
    let (seen_file, returns_when) = (dir.file("seen"), dir.file("returns"));
    let input = json!({
        "target": target.to_string(), "seen_file": seen_file, "returns_when": returns_when,
    });
    let run = send_named_when_open(
        &worker.pool,
        LATE_CALL_TASK,
        class,
        input.to_string().as_bytes(),
    )
    .await;
    let observer = connect(worker.database.url()).await;
    call_waits_for_the_entry(&observer).await;

    end_the_attempt(&worker, run, ends, &returns_when).await;
    holder
        .batch_execute("COMMIT")
        .await
        .expect("let the call go on");
    let seen = seen_within("the answer of the call", || async {
        std::fs::read_to_string(&seen_file)
            .ok()
            .filter(|text| !text.is_empty())
    })
    .await;

    assert_eq!(seen, "ATTEMPT_LOST_CLAIM", "{ends:?}");
    assert_eq!(
        facts_of_the_target(&observer, target).await,
        (1, 0),
        "{ends:?}: the target waits, and no command names it"
    );
    std::fs::write(&returns_when, "").expect("let the body return");
    drop(holder);
    drop(observer);
    let (_stopped, _children) = worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_in_the_worker_when_its_body_returned_writes_nothing_and_reads_the_lost_claim() {
    assert_a_late_call_is_refused(AttemptEnds::Returned).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_in_the_worker_when_its_attempt_timed_out_writes_nothing_and_reads_the_lost_claim() {
    assert_a_late_call_is_refused(AttemptEnds::TimedOut).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_in_the_worker_when_its_run_was_cancelled_writes_nothing_and_reads_the_lost_claim() {
    assert_a_late_call_is_refused(AttemptEnds::Cancelled).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_in_the_worker_when_its_attempt_lost_its_claim_writes_nothing_and_reads_it() {
    assert_a_late_call_is_refused(AttemptEnds::LostItsClaim).await;
}
