//! The operator commands, the end request and the signal of a caller, each in a
//! transaction of its own that waits for the lock of the run.

use tokio::sync::oneshot;
use uuid::Uuid;

use super::super::harness::{wait_until_blocked_by, Holder, LockWait};
use super::super::support::{at, caller_signal, end_command};
use super::{
    fixture, raises, step_through_the_run_lock, COMMAND_WITHOUT_STATE_CHANGE, GO, HELD,
    STATE_CHANGE, VERSION_MOVE_REFUSED,
};
use perennial_core_durable::durable::DurableTurnOutcome;
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowEventKind};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_history::{
    read_history_sources, HistoryPosition, HistorySource, HistorySourceRows,
};
use perennial_core_store::broker::workflow_reads::WorkflowReadOutcome;
use perennial_core_store::workflow_engine::lifecycle::{CommandAnswer, WorkflowRunCommandAction};
use perennial_core_store::workflow_engine::signals::{
    request_end, send_signal, SignalDedup, SignalSendAnswer,
};

const CANCEL: WorkflowRunCommandAction = WorkflowRunCommandAction::Cancel {
    running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
};
const CANCEL_WITH_RUNNING_STEPS: WorkflowRunCommandAction = WorkflowRunCommandAction::Cancel {
    running_steps: EndingTaskPolicy::IncludeRunning,
};
const MOVE_TO_VERSION_2: WorkflowRunCommandAction =
    WorkflowRunCommandAction::MoveToVersion { version: 2 };
const MOVE_BACK_TO_VERSION_1: WorkflowRunCommandAction =
    WorkflowRunCommandAction::MoveToVersion { version: 1 };

/// Runs `action` on `run` through the held lock: it applies, and every time
/// that it writes, `expected` among them, is from under the lock.
async fn command_under_the_lock(
    h: &GraphTestHarness,
    run: Uuid,
    action: WorkflowRunCommandAction,
    expected: &[&str],
) {
    let (answer, writes) = step_through_the_run_lock(h, run, h.command(run, action)).await;
    assert!(
        matches!(
            answer,
            Ok(CommandAnswer::Applied { .. } | CommandAnswer::VersionMoveRecorded { .. })
        ),
        "{action:?}: {answer:?}"
    );
    writes.assert_under_the_lock(&format!("{action:?}"), expected);
}

#[tokio::test]
async fn a_pause_a_resume_a_cancel_and_a_wider_cancel_write_times_read_under_the_run_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let pause = WorkflowRunCommandAction::Pause;
    command_under_the_lock(&h, run, pause, &[STATE_CHANGE, "command row kind 1 "]).await;
    let resume = WorkflowRunCommandAction::Resume;
    command_under_the_lock(&h, run, resume, &[STATE_CHANGE, "command row kind 2 "]).await;
    let ending = [STATE_CHANGE, "command row kind 5 ", "run ending_started_at"];
    command_under_the_lock(&h, run, CANCEL, &ending).await;
    let widened = [COMMAND_WITHOUT_STATE_CHANGE, "command row kind 5 "];
    command_under_the_lock(&h, run, CANCEL_WITH_RUNNING_STEPS, &widened).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_fail_writes_times_read_under_the_run_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let fail = WorkflowRunCommandAction::Fail {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    let ending = [STATE_CHANGE, "command row kind 4 ", "run ending_started_at"];
    command_under_the_lock(&h, run, fail, &ending).await;
    h.teardown().await;
}

#[tokio::test]
async fn an_unblock_writes_times_read_under_the_run_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let report = h.durable_turn_of(HELD, raises).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Quarantined { .. }),
        "got {:?}",
        report.outcome
    );
    let observer = h.db.connect().await;
    let quarantine: i64 = observer
        .query_one(
            "SELECT quarantine_event_seq FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the quarantine of the run")
        .get(0);
    let unblock = WorkflowRunCommandAction::Unblock {
        quarantine: QuarantineId::from_event_seq(quarantine),
    };
    command_under_the_lock(&h, run, unblock, &[STATE_CHANGE, "command row kind 3 "]).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_version_move_its_clear_and_its_refusal_at_a_cancel_write_times_read_under_the_run_lock()
{
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let command = [COMMAND_WITHOUT_STATE_CHANGE, "command row kind 6 "];
    command_under_the_lock(&h, run, MOVE_TO_VERSION_2, &command).await;
    command_under_the_lock(&h, run, MOVE_BACK_TO_VERSION_1, &command).await;
    command_under_the_lock(&h, run, MOVE_TO_VERSION_2, &command).await;
    let refused_at_the_ending = [
        VERSION_MOVE_REFUSED,
        STATE_CHANGE,
        "command row kind 5 ",
        "run ending_started_at",
    ];
    command_under_the_lock(&h, run, CANCEL, &refused_at_the_ending).await;
    h.teardown().await;
}

#[tokio::test]
async fn an_end_request_writes_times_read_under_the_run_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let command = end_command(&h, run);
    let request = request_end(&h.pool, StatementLog::Off, None, None, &command);
    let (answer, writes) = step_through_the_run_lock(&h, run, request).await;
    let _recorded = answer.expect("the end request is recorded");
    writes.assert_under_the_lock("the end request", &["signal ", "command row kind 11 "]);
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_writes_its_arrival_read_under_the_run_lock() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let signal = caller_signal(&h, run, HELD, GO, SignalDedup::ByRequestId);
    let send = send_signal(&h.pool, StatementLog::Off, None, None, &signal);
    let (answer, writes) = step_through_the_run_lock(&h, run, send).await;
    assert!(
        matches!(answer, Ok(SignalSendAnswer::Accepted { .. })),
        "got {answer:?}"
    );
    writes.assert_under_the_lock("the signal", &["signal "]);
    h.teardown().await;
}

/// The history sources of `run`, read by the production reader.
async fn history_of(h: &GraphTestHarness, run: Uuid) -> HistorySourceRows {
    let read = read_history_sources(&h.pool, StatementLog::Off, at(h, run), None, 100)
        .await
        .expect("read the history sources");
    match read {
        WorkflowReadOutcome::Found(rows) => rows,
        WorkflowReadOutcome::Absent(reason) => panic!("the run is absent: {reason:?}"),
    }
}

#[tokio::test]
async fn a_cancel_that_waits_for_the_run_lock_behind_a_signal_stands_after_it_in_the_history() {
    let h = fixture().await;
    let run = h.start_graph(HELD, 1, b"{}").await;
    let observer = h.db.connect().await;
    let gate = Holder::connect(h.db.url()).await;
    gate.begin().await;
    gate.lock_run_exclusive(run).await;
    let signal = caller_signal(&h, run, HELD, GO, SignalDedup::ByRequestId);
    let (go, signal_waits) = oneshot::channel::<()>();
    let (sent, cancelled, ()) = tokio::join!(
        send_signal(&h.pool, StatementLog::Off, None, None, &signal),
        async {
            signal_waits.await.expect("the signal waits for the lock");
            h.command(run, CANCEL).await
        },
        async {
            let sender = wait_until_blocked_by(&observer, gate.pid(), LockWait::Advisory).await;
            go.send(()).expect("start the cancel");
            let _cancel = wait_until_blocked_by(&observer, sender, LockWait::Advisory).await;
            gate.rollback().await;
        }
    );
    assert!(
        matches!(sent, Ok(SignalSendAnswer::Accepted { .. })),
        "the signal holds the lock first: {sent:?}"
    );
    assert!(
        matches!(cancelled, Ok(CommandAnswer::Applied { .. })),
        "the cancel holds the lock after it: {cancelled:?}"
    );
    let history = history_of(&h, run).await;
    let [arrival] = history.signals.as_slice() else {
        panic!("expected one signal, got {:?}", history.signals);
    };
    let [cancel] = history.events.as_slice() else {
        panic!("expected one event, got {:?}", history.events);
    };
    assert_eq!(cancel.kind, WorkflowEventKind::StateChange);
    let signal_at = HistoryPosition::of(
        arrival.arrived_at,
        HistorySource::Signal,
        arrival.signal_seq,
    );
    let cancel_at = HistoryPosition::of(cancel.at, HistorySource::StoredEvent, cancel.seq);
    assert!(
        signal_at < cancel_at,
        "the signal held the run lock first: {signal_at:?} is not before {cancel_at:?}"
    );
    h.teardown().await;
}
