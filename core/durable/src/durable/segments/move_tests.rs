//! Live PostgreSQL tests of a new segment and a version move of the same run:
//! a move that is recorded while the body runs stays pending over the new
//! segment that the body starts, and the wake-up that replays a move gives a
//! refused `new_segment` the step number that every later replay gives it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use uuid::Uuid;

use crate::durable::waits::{WaitMember, WaitUntil};
use crate::durable::{
    DurableBodyError, DurableBodyResult, DurableContext, DurableHandle, DurableTaskRequest,
    DurableTurnOutcome,
};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{WorkflowEventKind, WorkflowRunState};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::stored_run::DurableStepKind;
use perennial_core_store::workflow_engine::version_move::MoveDifference;

const WORKFLOW: &str = "dur.seg";
const TASK: &str = "t.a";
const SIGNAL: &str = "approve";
/// The input that a new segment carries.
const CARRY: &[u8] = b"{\"round\":2}";

fn durable(version: i16) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        version,
        ..WorkflowSpecConfig::graph(WORKFLOW)
    }
}

/// `dur.seg` versions 1 to 3. Version 2 does not accept the signal `approve`.
async fn fixture() -> GraphTestHarness {
    let config = HarnessConfig::default()
        .with_workflow(durable(1).with_signal(SIGNAL, 4))
        .with_workflow(durable(2))
        .with_workflow(durable(3).with_signal(SIGNAL, 4));
    GraphTestHarness::new(config).await
}

fn version_id(h: &GraphTestHarness, version: i16) -> i32 {
    h.ids.workflow_versions[&(WORKFLOW.to_owned(), version)]
}

fn at(h: &GraphTestHarness, run: Uuid) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    }
}

/// The operator command that moves `run` to `version`.
fn move_command(h: &GraphTestHarness, run: Uuid, version: i16) -> WorkflowRunCommand {
    WorkflowRunCommand {
        target: at(h, run),
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "deploy the next version".to_owned(),
        issuer: CommandIssuer::Operator,
        action: WorkflowRunCommandAction::MoveToVersion { version },
    }
}

/// Sends `command`, which must record a move that a later wake-up replays.
async fn record_move(pool: &CorePool, command: &WorkflowRunCommand) {
    let answer = run_workflow_run_command(pool, StatementLog::Off, None, command)
        .await
        .expect("the move is recorded");
    assert!(
        matches!(answer, CommandAnswer::VersionMoveRecorded { .. }),
        "{answer:?}"
    );
}

/// The version id of `run` and the id of its pending version.
async fn versions_of(h: &GraphTestHarness, run: Uuid) -> (i32, Option<i32>) {
    let record = h.read_run(run, None).await.run;
    (record.workflow_version_id, record.pending_version_id)
}

/// The data of the events of `kind` of `run`, in order.
async fn events_of(h: &GraphTestHarness, run: Uuid, kind: WorkflowEventKind) -> Vec<Vec<u8>> {
    h.db.client()
        .query(
            "SELECT coalesce(data, '\\x'::bytea) FROM perennial.perennial_workflow_run_events \
             WHERE workflow_run_id = $1 AND kind = $2 ORDER BY seq",
            &[&run, &kind.to_db_code()],
        )
        .await
        .expect("the events of the run")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The data of the event "version moved" from version `from` to version `to`.
fn moved(h: &GraphTestHarness, from: i16, to: i16) -> Vec<u8> {
    [
        version_id(h, from).to_be_bytes(),
        version_id(h, to).to_be_bytes(),
    ]
    .concat()
}

/// The kinds of the recorded steps of `run`, in step order.
async fn journal_of(h: &GraphTestHarness, run: Uuid) -> Vec<DurableStepKind> {
    h.db.client()
        .query(
            "SELECT kind FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("the steps of the run")
        .iter()
        .map(|row| DurableStepKind::from_db_code(row.get(0)).expect("a step kind"))
        .collect()
}

// ---------------------------------------------------------------------------
// A move that is recorded while the body runs
// ---------------------------------------------------------------------------

/// A code that ends its run at once.
fn completes(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) })
}

/// A code that starts a new segment for `target_version`, with `command` sent
/// before that call.
fn is_moved_then_starts_a_segment(
    pool: Arc<CorePool>,
    command: WorkflowRunCommand,
    target_version: Option<i16>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            record_move(&pool, &command).await;
            ctx.new_segment(CARRY.to_vec(), target_version)
        })
    }
}

/// Starts a run on version 1, whose first wake-up records the move to version
/// 2 and then starts a new segment for `target_version`.
async fn segment_after_a_recorded_move(h: &GraphTestHarness, target_version: Option<i16>) -> Uuid {
    let run = h.start_graph(WORKFLOW, 1, b"{}").await;
    let command = move_command(h, run, 2);
    let body = is_moved_then_starts_a_segment(Arc::clone(&h.pool), command, target_version);
    let report = h.durable_turn_of(WORKFLOW, body).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::NewSegment { .. }),
        "{:?}",
        report.outcome
    );
    run
}

/// Runs the next wake-up of the run with a code that ends it.
async fn run_to_the_end(h: &GraphTestHarness) {
    let report = h.durable_turn_of(WORKFLOW, completes).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
}

/// A client names a version at every new segment, also when the run stays on
/// its own version. The move is not lost with the segment: it stays pending,
/// and the next wake-up replays it.
#[tokio::test]
async fn a_move_recorded_while_the_body_runs_stays_pending_over_its_new_segment() {
    for target_version in [Some(1), None] {
        let h = fixture().await;
        let run = segment_after_a_recorded_move(&h, target_version).await;
        assert_eq!(
            versions_of(&h, run).await,
            (version_id(&h, 1), Some(version_id(&h, 2))),
            "the move is pending after a segment that names {target_version:?}"
        );
        assert!(events_of(&h, run, WorkflowEventKind::VersionMoved)
            .await
            .is_empty());

        run_to_the_end(&h).await;
        assert_eq!(versions_of(&h, run).await, (version_id(&h, 2), None));
        assert_eq!(
            events_of(&h, run, WorkflowEventKind::VersionMoved).await,
            vec![moved(&h, 1, 2)]
        );
        let _events =
            perennial_core_store::feed::support::assert_pending_events_known(h.db.url()).await;
        h.teardown().await;
    }
}

/// A new segment that names a third version moves the run to it, and the
/// recorded move goes on from there.
#[tokio::test]
async fn a_new_segment_that_names_a_third_version_keeps_the_recorded_move() {
    let h = fixture().await;
    let run = segment_after_a_recorded_move(&h, Some(3)).await;
    assert_eq!(
        versions_of(&h, run).await,
        (version_id(&h, 3), Some(version_id(&h, 2)))
    );

    run_to_the_end(&h).await;
    assert_eq!(versions_of(&h, run).await, (version_id(&h, 2), None));
    assert_eq!(
        events_of(&h, run, WorkflowEventKind::VersionMoved).await,
        vec![moved(&h, 1, 3), moved(&h, 3, 2)]
    );
    h.teardown().await;
}

/// A new segment that names the version of the recorded move is that move: the
/// run moves once.
#[tokio::test]
async fn a_new_segment_that_names_the_version_of_the_recorded_move_moves_the_run_once() {
    let h = fixture().await;
    let run = segment_after_a_recorded_move(&h, Some(2)).await;
    assert_eq!(versions_of(&h, run).await, (version_id(&h, 2), None));

    run_to_the_end(&h).await;
    assert_eq!(versions_of(&h, run).await, (version_id(&h, 2), None));
    assert_eq!(
        events_of(&h, run, WorkflowEventKind::VersionMoved).await,
        vec![moved(&h, 1, 2)]
    );
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// A refused new segment in the code that a move replays
// ---------------------------------------------------------------------------

async fn start_the_task(ctx: &mut DurableContext) -> Result<DurableHandle, DurableBodyError> {
    ctx.start_task(DurableTaskRequest::new(TASK, b"1".to_vec()))
        .await
}

/// A code that starts a task.
fn starts_a_task(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _task = start_the_task(ctx).await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// A code that starts a task and records the time.
fn starts_a_task_and_records_the_time(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _task = start_the_task(ctx).await?;
        let _now = ctx.now().await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// [`starts_a_task_and_records_the_time`], which asks for a new segment while
/// its task is open.
fn asks_for_a_segment_before_it_records_the_time(
    ctx: &mut DurableContext,
) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _task = start_the_task(ctx).await?;
        match ctx.new_segment(CARRY.to_vec(), None) {
            Err(DurableBodyError::NewSegment(_)) => {}
            ended => return ended,
        }
        let _now = ctx.now().await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// A code that asks for a new segment while its task is open, waits for the
/// task, and then starts the segment.
fn starts_a_segment_after_its_task(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let task = start_the_task(ctx).await?;
        match ctx.new_segment(CARRY.to_vec(), None) {
            Err(DurableBodyError::NewSegment(_)) => {}
            ended => return ended,
        }
        let _ended = ctx
            .wait_all(&[WaitMember::Step(task)], &[], WaitUntil::NoTimeBound)
            .await?;
        ctx.new_segment(CARRY.to_vec(), None)
    })
}

/// Ends the one open task of the run.
async fn end_the_task(h: &GraphTestHarness) {
    let running = h.claim_and_begin_one_task().await.expect("the task is due");
    h.finish_running_attempt(&running, TaskHandlerOutcome::ok_bytes(b"1".to_vec()), None)
        .await;
}

/// The refusal is a recorded step of the new version. After the task ended,
/// the replay reads the refusal from its record, so the calls after it match.
#[tokio::test]
async fn a_moved_run_replays_the_refused_new_segment_that_its_move_met() {
    let h = fixture().await;
    let run = h.start_graph(WORKFLOW, 1, b"{}").await;
    let _first = h.durable_turn_of(WORKFLOW, starts_a_task).await;
    record_move(&h.pool, &move_command(&h, run, 2)).await;

    let waits = h
        .durable_turn_of(WORKFLOW, starts_a_segment_after_its_task)
        .await;
    assert!(
        matches!(waits.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        waits.outcome
    );
    assert_eq!(versions_of(&h, run).await, (version_id(&h, 2), None));

    end_the_task(&h).await;
    let segment = h
        .durable_turn_of(WORKFLOW, starts_a_segment_after_its_task)
        .await;
    assert!(
        matches!(segment.outcome, DurableTurnOutcome::NewSegment { .. }),
        "a move never quarantines its run: {:?}",
        segment.outcome
    );
    assert_eq!(
        journal_of(&h, run).await,
        vec![
            DurableStepKind::QueuedTask,
            DurableStepKind::RecordedValue,
            DurableStepKind::WaitAll,
        ],
        "the refusal has its record between the task and the wait"
    );
    let _events =
        perennial_core_store::feed::support::assert_pending_events_known(h.db.url()).await;
    h.teardown().await;
}

/// Asserts that `outcome` refused the move of `run` to version 2 for
/// `difference`, with nothing of the replay written.
async fn assert_move_refused(
    h: &GraphTestHarness,
    run: Uuid,
    outcome: &DurableTurnOutcome,
    difference: MoveDifference,
    journal: &[DurableStepKind],
) {
    assert_eq!(
        *outcome,
        DurableTurnOutcome::VersionMoveRefused {
            difference,
            steps_recorded: 0,
        }
    );
    assert_eq!(versions_of(h, run).await, (version_id(h, 1), None));
    assert_eq!(
        events_of(h, run, WorkflowEventKind::VersionMoveRefused)
            .await
            .len(),
        1
    );
    assert_eq!(journal_of(h, run).await, journal);
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Active,
        "a move never quarantines its run"
    );
}

/// The refusal takes the step number of the recorded time: the code of the new
/// version differs there, also when it goes on with the recorded calls.
#[tokio::test]
async fn a_refused_new_segment_before_a_recorded_step_refuses_the_move() {
    let h = fixture().await;
    let run = h.start_graph(WORKFLOW, 1, b"{}").await;
    let _first = h
        .durable_turn_of(WORKFLOW, starts_a_task_and_records_the_time)
        .await;
    record_move(&h.pool, &move_command(&h, run, 2)).await;

    let replay = h
        .durable_turn_of(WORKFLOW, asks_for_a_segment_before_it_records_the_time)
        .await;
    assert_move_refused(
        &h,
        run,
        &replay.outcome,
        MoveDifference::JournalMismatch { step_seq: 2 },
        &[DurableStepKind::QueuedTask, DurableStepKind::RecordedValue],
    )
    .await;
    h.teardown().await;
}

/// Sends the signal `approve` to `run`, which has no open wait.
async fn buffer_the_signal(h: &GraphTestHarness, run: Uuid) {
    let request = SignalSendRequest {
        target: at(h, run),
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            WORKFLOW.to_owned(),
        ),
        signal_name: SIGNAL.to_owned(),
        payload: b"{}".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    };
    let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
    let _accepted = send_signal(&h.pool, StatementLog::Off, None, None, &prepared)
        .await
        .expect("the signal is accepted");
}

/// The run moves before the record of a refused `new_segment` is written, so a
/// move that a buffered signal refuses leaves no record of it.
#[tokio::test]
async fn a_move_that_a_buffered_signal_refuses_records_no_refused_new_segment() {
    let h = fixture().await;
    let run = h.start_graph(WORKFLOW, 1, b"{}").await;
    let _first = h.durable_turn_of(WORKFLOW, starts_a_task).await;
    record_move(&h.pool, &move_command(&h, run, 2)).await;
    buffer_the_signal(&h, run).await;
    let signal_name_id: i32 =
        h.db.client()
            .query_one(
                "SELECT signal_name_id FROM perennial.perennial_signal_names WHERE name = $1",
                &[&SIGNAL],
            )
            .await
            .expect("the signal name")
            .get(0);

    let replay = h
        .durable_turn_of(WORKFLOW, starts_a_segment_after_its_task)
        .await;
    assert_move_refused(
        &h,
        run,
        &replay.outcome,
        MoveDifference::BufferedSignalNotAccepted { signal_name_id },
        &[DurableStepKind::QueuedTask],
    )
    .await;
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// A step number with no record
// ---------------------------------------------------------------------------

fn records_three_times(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        for _call in 0..3 {
            let _now = ctx.now().await?;
        }
        Ok(DurableBodyResult::Yield)
    })
}

fn records_the_time_and_starts_a_task(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _now = ctx.now().await?;
        let _task = start_the_task(ctx).await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// A call that was refused before its record leaves its step number with no
/// record. New work at such a number, before steps that the code did not
/// replay, is a difference: the run stays on its version.
#[tokio::test]
async fn new_work_at_a_step_number_with_no_record_before_recorded_steps_refuses_the_move() {
    let h = fixture().await;
    let run = h.start_graph(WORKFLOW, 1, b"{}").await;
    let _first = h.durable_turn_of(WORKFLOW, records_three_times).await;
    for table in ["step_outcomes", "steps"] {
        let removed =
            h.db.client()
                .execute(
                    &format!(
                        "DELETE FROM perennial.perennial_workflow_run_{table} \
                         WHERE workflow_run_id = $1 AND step_seq = 2"
                    ),
                    &[&run],
                )
                .await
                .expect("remove the record of the second step");
        assert_eq!(removed, 1, "{table}");
    }
    record_move(&h.pool, &move_command(&h, run, 2)).await;

    let replay = h
        .durable_turn_of(WORKFLOW, records_the_time_and_starts_a_task)
        .await;
    assert_move_refused(
        &h,
        run,
        &replay.outcome,
        MoveDifference::JournalMismatch { step_seq: 2 },
        &[
            DurableStepKind::RecordedValue,
            DurableStepKind::RecordedValue,
        ],
    )
    .await;
    h.teardown().await;
}
