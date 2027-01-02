//! Tests of a worker built from its manifest for the hosting of wake-up
//! bodies in a shared child: the blocked-loop watch of a shared async child
//! reads the polls of a wake-up body as it reads the polls of a task body.
//! Each worker runs in this test process, and its children are real
//! processes of the core test child.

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
use uuid::Uuid;

use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::core_test_child_command;
use super::test_child::loss_bodies::STUCK_ONCE_FLOW;
use super::test_child::FLOW_OUTPUT;
use super::tests::POLL;
use super::wake_up_seat_tests::{app_definitions, manifest_document_of, Children, Workflow};
use super::wake_up_tests::{assert_nothing_left, start_when_open, wake_up_records, workflow_class};
use crate::worker::executor::protocol::LOOP_BLOCK_LIMIT;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{SeatEndCode, WorkflowRunState};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::workflow_reads::{
    read_workflow_run, WorkflowReadOutcome, WorkflowRunDetail,
};
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::test_support::TestDatabase;

/// The wake-up time limit of the blocked-loop test: well past the blocked
/// loop limit of the child, so the child's own watch reports first and the
/// time limit and its cancel grace never pass.
const WAKE_UP_TIME_LIMIT_MICROS: u64 = 40_000_000;

/// The wake-up time slice of the blocked-loop test: below the time limit.
const WAKE_UP_TIME_SLICE_MICROS: u64 = 1_000_000;

/// The wake-up linger of the blocked-loop test: none.
const WAKE_UP_LINGER_MICROS: u64 = 0;

/// The pause of the stuck body: past every bound of the test, so only the
/// kill of its child ends it.
const BODY_PAUSE_MICROS: u64 = 300_000_000;

/// The longest wait for the end of the run: the kill of the child at the
/// blocked-loop limit, and the replacement wake-up, with room.
const RUN_END_WAIT: Duration = Duration::from_secs(120);

/// The most time from the begin of the wake-up to the kill of its child
/// when the child's watch reported the blocked loop: the blocked-loop
/// limit, one pass of the watch (250 ms), and the begin of the poll after
/// the begin of the wake-up, with room. Well below the wake-up time limit.
fn blocked_loop_kill_bound() -> Duration {
    LOOP_BLOCK_LIMIT + Duration::from_secs(10)
}

/// The detail of `run` once it ended, within [`RUN_END_WAIT`].
async fn ended_run_detail(pool: &CorePool, run: Uuid) -> WorkflowRunDetail {
    tokio::time::timeout(RUN_END_WAIT, async {
        loop {
            let read = read_workflow_run(pool, StatementLog::Off, run, None, None)
                .await
                .expect("read the run");
            match read {
                WorkflowReadOutcome::Found(detail) if detail.run.end_kind.is_some() => {
                    break detail
                }
                WorkflowReadOutcome::Found(_) | WorkflowReadOutcome::Absent(_) => {
                    tokio::time::sleep(POLL).await;
                }
            }
        }
    })
    .await
    .expect("the run ends within the end wait of the blocked-loop test")
}

/// A wake-up body that blocks a runtime thread of a shared async child past
/// the blocked-loop limit is reported by the child's poll watch, as the body
/// of a task is: the worker kills the child at the limit, long before the
/// wake-up's time limit and its cancel grace would pass. The report names the
/// wake-up as the culprit: its record has the blocked-loop seat end and the
/// run counts one crash. The run's next wake-up runs on the isolated child
/// and ends the run. The body blocks
/// with a thread sleep inside its poll.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_up_body_that_blocks_a_runtime_thread_of_a_shared_async_child_is_killed_at_the_blocked_loop_limit(
) {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let workflows = vec![Workflow {
        name: STUCK_ONCE_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::SharedAsync,
        steps: Vec::new(),
    }];
    let command = core_test_child_command(pid_directory.path());
    let children = Children {
        isolated: 1,
        shared_async: 1,
        shared_thread: 0,
    };
    let mut document = manifest_document_of(database.url(), &command, &children, &[]);
    document["recovery"]["wake_up_time_limit_micros"] = json!(WAKE_UP_TIME_LIMIT_MICROS);
    document["recovery"]["wake_up_time_slice_micros"] = json!(WAKE_UP_TIME_SLICE_MICROS);
    document["recovery"]["wake_up_linger_micros"] = json!(WAKE_UP_LINGER_MICROS);
    let worker = RunningWorker::start(parsed(&document), app_definitions(&[], workflows));
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let flags = TestDir::new();
    let flag = flags.file("stuck-once");
    std::fs::write(&flag, b"").expect("write the stuck flag");
    let input = json!({ "micros": BODY_PAUSE_MICROS, "stuck_flag": flag }).to_string();
    let run = start_when_open(&pool, STUCK_ONCE_FLOW, class, input.as_bytes()).await;

    let detail = ended_run_detail(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(FLOW_OUTPUT.to_vec()))
    );
    let records = wake_up_records(&database, run).await;
    assert_eq!(records.len(), 2, "{records:?}");
    assert_eq!(records[1].0, SeatEndCode::WorkflowRunEnded);
    let (first_end, exit) = records[0];
    assert_eq!(exit, Some(1), "the child was killed: {first_end:?}");
    assert_eq!(
        first_end,
        SeatEndCode::BlockedSharedEventLoop,
        "the wake-up held the event loop: it is the named culprit"
    );
    assert_eq!(
        wake_up_crash_count(&database, run).await,
        1,
        "the blamed wake-up counts one crash"
    );
    let held = first_wake_up_time(&database, run).await;
    assert!(
        held >= LOOP_BLOCK_LIMIT.saturating_sub(Duration::from_millis(500)),
        "the kill came at the blocked-loop limit, not before: {held:?}"
    );
    assert!(
        held < blocked_loop_kill_bound(),
        "the child's watch reported the blocked loop, not the time limit: {held:?}"
    );
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let _children = assert_nothing_left(pid_directory.path(), &database).await;
    database.drop().await;
}

/// The crash count of the wake-ups of `run`.
async fn wake_up_crash_count(database: &TestDatabase, run: Uuid) -> i16 {
    let row = database
        .client()
        .query_one(
            "SELECT wake_up_crash_count FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the run");
    row.get(0)
}

/// The time from the begin to the end of the first wake-up record of `run`.
async fn first_wake_up_time(database: &TestDatabase, run: Uuid) -> Duration {
    let row = database
        .client()
        .query_one(
            "SELECT began_at, ended_at FROM perennial.perennial_workflow_run_wake_ups \
             WHERE workflow_run_id = $1 ORDER BY wake_up_generation LIMIT 1",
            &[&run],
        )
        .await
        .expect("the first wake-up record");
    let began: chrono::DateTime<chrono::Utc> = row.get(0);
    let ended: chrono::DateTime<chrono::Utc> = row.get(1);
    (ended - began).to_std().expect("ended after it began")
}
