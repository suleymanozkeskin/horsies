//! The linger of a wake-up that waits for a child run or for a signal, on a worker
//! with real child processes: the answer that comes within the linger time goes on
//! in the same wake-up, a child run that finds no free seat gets the seat of its
//! parent, and a crash during the linger loses no signal.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use uuid::Uuid;

use super::test_child::lingering_wait_bodies::{CHILD_WAIT_FLOW, SIGNAL_WAIT_FLOW, WAITED_SIGNAL};
use super::test_child::{recorded_child_pids, FLOW_OUTPUT, LEAF_FLOW};
use super::tests::POLL;
use super::wake_up_seat_tests::{app_definitions, Children, TestWorker, Workflow};
use super::wake_up_tests::{ended_workflow_run, start_when_open, wake_up_records};
use super::*;
use perennial_core_model::catalog::{SeatEndCode, WorkflowRunState};
use perennial_core_model::core::declarations::{SignalDeclaration, WaitTarget, WorkflowForm};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendAnswer, SignalSendRequest,
    SignalSender,
};

/// The linger time of the tests: no answer of a test takes this long, so a wake-up
/// that suspended did so for another cause.
const LONG_LINGER: Duration = Duration::from_secs(30);
/// The payload of the signal of the tests.
const PAYLOAD: &[u8] = br#"{"answer":42}"#;

fn durable(name: &'static str, steps: Vec<WaitTarget>) -> Workflow {
    Workflow {
        name,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::Isolated,
        steps,
    }
}

/// A worker of `isolated` children, one seat each, with the flows of the tests.
async fn worker_of(isolated: u32) -> TestWorker {
    let children = Children {
        isolated,
        shared_async: 0,
        shared_thread: 0,
    };
    let leaf = WaitTarget::Workflow(LEAF_FLOW.to_owned());
    let mut app = app_definitions(
        &[],
        vec![
            durable(CHILD_WAIT_FLOW, vec![leaf]),
            durable(LEAF_FLOW, Vec::new()),
            durable(SIGNAL_WAIT_FLOW, Vec::new()),
        ],
    );
    for workflow in &mut app.workflows {
        if workflow.name == SIGNAL_WAIT_FLOW {
            workflow.signals = vec![SignalDeclaration {
                name: WAITED_SIGNAL.to_owned(),
                buffer_limit: 1,
                match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
            }];
        }
    }
    for version in &mut app.workflow_versions {
        if version.workflow_name == SIGNAL_WAIT_FLOW {
            version.signals = vec![WAITED_SIGNAL.to_owned()];
        }
    }
    TestWorker::start_lingering_with(&children, &[], app, LONG_LINGER).await
}

/// Waits until the body of `run` stands at its open wait with the wake-up claimed.
/// A failure names the state of the run, its quarantine, its entry, its open waits
/// and the ends of its wake-ups.
async fn until_it_waits(worker: &TestWorker, run: Uuid) {
    let waiting = tokio::time::timeout(LONG_LINGER / 2, async {
        while !waits_with_its_claim(worker, run).await {
            tokio::time::sleep(POLL).await;
        }
    })
    .await;
    if waiting.is_ok() {
        return;
    }
    let row = worker
        .database
        .client()
        .query_one(
            "SELECT concat_ws('; ', \
                 'run ' || (SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1), \
                 'quarantine ' || (SELECT string_agg(to_jsonb(q)::text, ',') \
                                   FROM perennial.perennial_workflow_run_quarantines q \
                                   WHERE q.workflow_run_id = $1), \
                 'entry ' || (SELECT to_jsonb(e)::text FROM perennial.perennial_wake_up_queue e \
                              WHERE e.workflow_run_id = $1), \
                 'open waits ' || (SELECT count(*) FROM perennial.perennial_workflow_run_open_waits \
                                   WHERE workflow_run_id = $1))",
            &[&run],
        )
        .await
        .expect("read the state of the run");
    let records = wake_up_records(&worker.database, run).await;
    let state: String = row.get(0);
    panic!("the run does not wait in its wake-up: {state}; wake-ups {records:?}");
}

async fn waits_with_its_claim(worker: &TestWorker, run: Uuid) -> bool {
    worker
        .database
        .client()
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM perennial.perennial_workflow_run_open_waits \
                            WHERE workflow_run_id = $1) \
                AND EXISTS (SELECT 1 FROM perennial.perennial_wake_up_queue \
                            WHERE workflow_run_id = $1 AND state = 2)",
            &[&run],
        )
        .await
        .expect("read the wait of the run")
        .get(0)
}

async fn send_the_signal(worker: &TestWorker, run: Uuid) {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: worker.class,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            SIGNAL_WAIT_FLOW.to_owned(),
        ),
        signal_name: WAITED_SIGNAL.to_owned(),
        payload: PAYLOAD.to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    };
    let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
    let answer = send_signal(&worker.pool, StatementLog::Off, None, None, &prepared)
        .await
        .expect("the signal is sent");
    assert!(
        matches!(answer, SignalSendAnswer::Accepted { .. }),
        "{answer:?}"
    );
}

/// How the wake-ups of `run`, which completed with `output`, ended.
async fn ends_of_completed(worker: &TestWorker, run: Uuid, output: &[u8]) -> Vec<SeatEndCode> {
    let detail = ended_workflow_run(&worker.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let expected = DecodedValue::Decoded(output.to_vec());
    assert_eq!(detail.result_or_error, Some(expected));
    let records = wake_up_records(&worker.database, run).await;
    records.into_iter().map(|(end, _exit)| end).collect()
}

/// The child run is due at once and a seat is free for it: its end comes within the
/// linger time of the parent, whose one wake-up ends the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_run_that_ends_within_the_linger_time_goes_on_in_the_same_wake_up() {
    let worker = worker_of(2).await;
    let run = start_when_open(&worker.pool, CHILD_WAIT_FLOW, worker.class, b"{}").await;
    let ends = ends_of_completed(&worker, run, FLOW_OUTPUT).await;
    assert_eq!(ends, [SeatEndCode::WorkflowRunEnded]);
    let _stopped = worker.stop().await;
}

/// The parent holds the only seat: the due wake-up of its child finds none, so the
/// parent suspends at once and not at the end of its linger time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parent_on_the_only_seat_gives_it_to_its_child_run_at_once() {
    let worker = worker_of(1).await;
    let run = start_when_open(&worker.pool, CHILD_WAIT_FLOW, worker.class, b"{}").await;
    let ends = ends_of_completed(&worker, run, FLOW_OUTPUT).await;
    assert_eq!(
        ends,
        [SeatEndCode::Suspended, SeatEndCode::WorkflowRunEnded]
    );
    let row = worker
        .database
        .client()
        .query_one(
            "SELECT extract(epoch FROM max(ended_at) - min(began_at))::float8 \
             FROM perennial.perennial_workflow_run_wake_ups WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the times of the wake-ups");
    let took = Duration::from_secs_f64(row.get(0));
    assert!(
        took < LONG_LINGER / 2,
        "the child waited for the linger: {took:?}"
    );
    let _stopped = worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signal_that_comes_within_the_linger_time_goes_on_in_the_same_wake_up() {
    let worker = worker_of(1).await;
    let run = start_when_open(&worker.pool, SIGNAL_WAIT_FLOW, worker.class, b"{}").await;
    until_it_waits(&worker, run).await;
    send_the_signal(&worker, run).await;
    let ends = ends_of_completed(&worker, run, PAYLOAD).await;
    assert_eq!(ends, [SeatEndCode::WorkflowRunEnded]);
    let _stopped = worker.stop().await;
}

/// The child process dies while its wake-up lingers for a signal. The signal comes
/// after the death: the next wake-up replays the wait and takes the signal once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_during_a_lingering_signal_wait_loses_no_signal() {
    let worker = worker_of(1).await;
    let run = start_when_open(&worker.pool, SIGNAL_WAIT_FLOW, worker.class, b"{}").await;
    until_it_waits(&worker, run).await;
    let pids = recorded_child_pids(worker.pid_directory.path());
    let [child] = pids[..] else {
        panic!("one child serves the worker: {pids:?}");
    };
    // SAFETY: SIGKILL to the child of this worker, which the worker has not reaped:
    // it holds the wake-up of the run.
    let killed = unsafe { libc::kill(child, libc::SIGKILL) };
    assert_eq!(killed, 0, "the child was alive");
    send_the_signal(&worker, run).await;

    let ends = ends_of_completed(&worker, run, PAYLOAD).await;
    let [crashed, last] = ends[..] else {
        panic!("the lingering wake-up and one more ran the run: {ends:?}");
    };
    assert_ne!(crashed, SeatEndCode::Suspended, "it still held its claim");
    assert_eq!(last, SeatEndCode::WorkflowRunEnded);
    let taken: i64 = worker
        .database
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_signals \
             WHERE workflow_run_id = $1 AND consumed_by_step_seq IS NOT NULL",
            &[&run],
        )
        .await
        .expect("count the taken signals")
        .get(0);
    assert_eq!(taken, 1);
    let _stopped = worker.stop().await;
}
