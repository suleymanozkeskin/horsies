//! Live PostgreSQL tests of the version move: the command and its records and
//! refusals, the replay that moves the run or refuses the move (also for a
//! signal that arrived after the move was recorded), the move of a
//! quarantined run that its unblock replays, the move to ending, the
//! recorded move of a durable function, and the wake-up that a move owes: on
//! which version's route it waits, with which priority and until when.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use crate::durable::recorded_calls::RecordedWorkflowCommand;
use crate::durable::wake_up::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};
use crate::durable::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableContext, DurableRunOptions,
    DurableSleepRequest, DurableTaskRequest, DurableTurnOutcome, DurableWakeUpReport, LingerWait,
    LingerWindow,
};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::durable_test_support::run_end::try_begin_wake_up_of;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{
    EndingTaskPolicy, QuarantineReason, WorkflowCommand, WorkflowRunState,
};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WaitTarget,
};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandError, CommandIssuer, CommandRefusal,
    CommandValidationError, WorkflowRunCommand, WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalDelivery, SignalMatchKey, SignalRefusal,
    SignalSendAnswer, SignalSendError, SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::version_move::MoveDifference;

type BodyFuture<'a> = DurableBodyFuture<'a>;

fn durable(name: &str, version: i16) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: perennial_core_model::core::declarations::WorkflowForm::DurableFunction,
        version,
        ..WorkflowSpecConfig::graph(name)
    }
}

/// `dur.mv` versions 1 and 2 (no run limit), 3 (a WAIT run limit) and 4
/// (another wake-up priority); `dur.boss` commands other runs.
async fn fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_run_limit(RunLimitDeclaration {
            name: "moves.limit".to_owned(),
            initial_max_open: 4,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_workflow(durable("dur.mv", 1))
        .with_workflow(durable("dur.mv", 2))
        .with_workflow(
            durable("dur.mv", 3)
                .with_run_limit(RunLimitBinding {
                    limit_name: "moves.limit".to_owned(),
                    scope: RunLimitScope::WholeLimit,
                })
                .with_step_definitions(vec![WaitTarget::Task("t.a".to_owned())]),
        )
        .with_workflow(durable("dur.mv", 4).with_wake_ups_on("default", 20))
        .with_workflow(durable("dur.boss", 1));
    GraphTestHarness::new(cfg).await
}

fn version_id(h: &GraphTestHarness, version: i16) -> i32 {
    h.ids.workflow_versions[&("dur.mv".to_owned(), version)]
}

fn at(h: &GraphTestHarness, run: Uuid) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    }
}

/// Runs the next due wake-up of a `dur.mv` run with `body` as its code.
async fn turn<F>(h: &GraphTestHarness, body: F) -> DurableWakeUpReport
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
{
    h.durable_turn_of("dur.mv", body).await
}

async fn turn_of<F>(h: &GraphTestHarness, workflow: &str, body: F) -> DurableWakeUpReport
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
{
    h.durable_turn_of(workflow, body).await
}

/// The code of version 1: one recorded time, then a yield.
fn records_the_time(ctx: &mut DurableContext) -> BodyFuture<'_> {
    Box::pin(async move {
        let _now = ctx.now().await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// A code whose first call is a task step: another kind than the recorded time.
fn starts_a_task(ctx: &mut DurableContext) -> BodyFuture<'_> {
    Box::pin(async move {
        let _step = ctx
            .start_task(DurableTaskRequest::new("t.a", b"1".to_vec()))
            .await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// A code that replays the recorded time and records a new one.
fn records_two_times(ctx: &mut DurableContext) -> BodyFuture<'_> {
    Box::pin(async move {
        let _first = ctx.now().await?;
        let _second = ctx.now().await?;
        Ok(DurableBodyResult::Yield)
    })
}

fn command(h: &GraphTestHarness, run: Uuid, version: i16) -> WorkflowRunCommand {
    WorkflowRunCommand {
        target: at(h, run),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "deploy the fixed code".to_owned(),
        issuer: CommandIssuer::Operator,
        action: WorkflowRunCommandAction::MoveToVersion { version },
    }
}

async fn send(
    pool: &CorePool,
    command: &WorkflowRunCommand,
) -> Result<CommandAnswer, CommandError> {
    run_workflow_run_command(pool, StatementLog::Off, None, command).await
}

async fn move_to(
    h: &GraphTestHarness,
    run: Uuid,
    version: i16,
) -> Result<CommandAnswer, CommandError> {
    send(&h.pool, &command(h, run, version)).await
}

/// The run's version id and pending version id.
async fn versions_of(h: &GraphTestHarness, run: Uuid) -> (i32, Option<i32>) {
    let record = h.read_run(run, None).await.run;
    (record.workflow_version_id, record.pending_version_id)
}

/// The events of a kind of the run: (code, step, data), in order.
async fn events_of(
    h: &GraphTestHarness,
    run: Uuid,
    kind: i16,
) -> Vec<(Option<i16>, Option<i32>, Vec<u8>)> {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query(
            "SELECT code, step_seq, coalesce(data, '\\x'::bytea) FROM perennial.perennial_workflow_run_events \
             WHERE workflow_run_id = $1 AND kind = $2 ORDER BY seq",
            &[&run, &kind],
        )
        .await
        .expect("events")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

async fn count(h: &GraphTestHarness, sql: &str, run: Uuid) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client.query_one(sql, &[&run]).await.expect("count").get(0)
}

const STEP_ROWS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1";
const VERSION_MOVE_COMMAND_ROWS: &str =
    "SELECT count(*) FROM perennial.perennial_operator_commands WHERE subject_id = $1 AND kind = 6 AND answer = 1";
const VERSION_MOVE_INBOX_ROWS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1 AND kind = 4 AND command = 6";

fn pair_data(from: i32, to: i32) -> Vec<u8> {
    [from.to_be_bytes(), to.to_be_bytes()].concat()
}

#[tokio::test]
async fn a_move_is_recorded_once_and_the_replay_that_matches_every_call_moves_the_run() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let first = turn(&h, records_the_time).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Yield { .. }));
    let move_command = command(&h, run, 2);
    let recorded = send(&h.pool, &move_command).await.expect("recorded");
    assert!(matches!(
        recorded,
        CommandAnswer::VersionMoveRecorded { version: 2, .. }
    ));
    assert!(matches!(
        send(&h.pool, &move_command).await,
        Ok(CommandAnswer::AlreadyApplied { .. })
    ));
    assert_eq!(
        move_to(&h, run, 2).await.expect("a second move"),
        CommandAnswer::AlreadyInTargetState {
            state: WorkflowRunState::Active
        }
    );
    assert_eq!(
        versions_of(&h, run).await,
        (version_id(&h, 1), Some(version_id(&h, 2)))
    );
    assert_eq!(count(&h, VERSION_MOVE_COMMAND_ROWS, run).await, 1);
    assert_eq!(count(&h, VERSION_MOVE_INBOX_ROWS, run).await, 1);
    assert_eq!(
        events_of(&h, run, 7).await.len(),
        1,
        "the command event, kind 7"
    );

    let moved = turn(&h, records_two_times).await;
    assert!(matches!(moved.outcome, DurableTurnOutcome::Yield { .. }));
    assert_eq!(versions_of(&h, run).await, (version_id(&h, 2), None));
    assert_eq!(
        events_of(&h, run, 9).await,
        vec![(None, None, pair_data(version_id(&h, 1), version_id(&h, 2)))]
    );
    assert_eq!(
        count(&h, STEP_ROWS, run).await,
        2,
        "the new code recorded its new step"
    );
    let events = perennial_core_store::feed::support::assert_pending_events_known(h.db.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            perennial_core_store::feed::event::FeedEvent::WorkflowRun(
                perennial_core_store::feed::event::WorkflowRunEvent::VersionMoved {
                    version: 2,
                    ..
                }
            )
        )),
        "the move names the version it moved to: {events:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_replay_that_differs_refuses_the_move_writes_nothing_of_it_and_the_old_code_runs_next() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let _first = turn(&h, records_the_time).await;
    let _recorded = move_to(&h, run, 2).await.expect("recorded");
    let refused = turn(&h, starts_a_task).await;
    assert_eq!(
        refused.outcome,
        DurableTurnOutcome::VersionMoveRefused {
            difference: MoveDifference::JournalMismatch { step_seq: 1 },
            steps_recorded: 0,
        }
    );
    assert_eq!(versions_of(&h, run).await, (version_id(&h, 1), None));
    let data = [
        pair_data(version_id(&h, 1), version_id(&h, 2)),
        1_i32.to_be_bytes().to_vec(),
    ]
    .concat();
    assert_eq!(events_of(&h, run, 8).await, vec![(Some(1), None, data)]);
    assert_eq!(
        count(&h, STEP_ROWS, run).await,
        1,
        "nothing of the replay is written"
    );
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Active,
        "a move never quarantines its run"
    );
    let old_code = turn(&h, records_two_times).await;
    assert!(matches!(old_code.outcome, DurableTurnOutcome::Yield { .. }));
    assert_eq!(count(&h, STEP_ROWS, run).await, 2);
    let _events =
        perennial_core_store::feed::support::assert_pending_events_known(h.db.url()).await;
    h.teardown().await;
}

fn starts_task_with(
    input: &'static [u8],
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            let _step = ctx
                .start_task(DurableTaskRequest::new("t.a", input.to_vec()))
                .await?;
            Ok(DurableBodyResult::Yield)
        })
    }
}

#[tokio::test]
async fn a_replay_whose_step_input_changed_refuses_the_move_with_that_step() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let _first = turn(&h, starts_task_with(b"1")).await;
    let _recorded = move_to(&h, run, 2).await.expect("recorded");
    let refused = turn(&h, starts_task_with(b"2")).await;
    assert_eq!(
        refused.outcome,
        DurableTurnOutcome::VersionMoveRefused {
            difference: MoveDifference::StepInputChanged { step_seq: 1 },
            steps_recorded: 0,
        }
    );
    let refusals = events_of(&h, run, 8).await;
    assert_eq!(refusals.len(), 1);
    assert_eq!(refusals[0].0, Some(2));
    assert_eq!(versions_of(&h, run).await, (version_id(&h, 1), None));
    h.teardown().await;
}

fn records_the_time_then_raises(ctx: &mut DurableContext) -> BodyFuture<'_> {
    Box::pin(async move {
        let _now = ctx.now().await?;
        Err(DurableBodyError::Quarantine(
            perennial_core_store::workflow_engine::quarantine::QuarantineDetail::code_raised(
                perennial_core_store::workflow_engine::quarantine::CodePlace::DurableFunctionBody,
                "the old code raises",
            ),
        ))
    })
}

async fn current_quarantine(h: &GraphTestHarness, run: Uuid) -> QuarantineId {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let seq: i64 = client
        .query_one(
            "SELECT quarantine_event_seq FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("quarantine id")
        .get(0);
    QuarantineId::from_event_seq(seq)
}

#[tokio::test]
async fn a_move_of_a_quarantined_run_stays_pending_and_the_replay_after_its_unblock_moves_it() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let raised = turn(&h, records_the_time_then_raises).await;
    assert!(matches!(
        raised.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::WorkflowCodeRaised,
            ..
        }
    ));
    let recorded = move_to(&h, run, 2).await.expect("recorded");
    assert!(matches!(
        recorded,
        CommandAnswer::VersionMoveRecorded { version: 2, .. }
    ));
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Quarantined
    );
    let quarantine = current_quarantine(&h, run).await;
    h.command_applies(run, WorkflowRunCommandAction::Unblock { quarantine })
        .await;
    let fixed = turn(&h, records_the_time).await;
    assert!(matches!(fixed.outcome, DurableTurnOutcome::Yield { .. }));
    assert_eq!(versions_of(&h, run).await, (version_id(&h, 2), None));
    assert_eq!(events_of(&h, run, 9).await.len(), 1);
    h.teardown().await;
}

#[tokio::test]
async fn a_move_to_the_current_version_clears_a_pending_move_and_the_move_to_ending_refuses_one() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let _first = turn(&h, records_the_time).await;
    let _recorded = move_to(&h, run, 2).await.expect("recorded");
    assert!(matches!(
        move_to(&h, run, 1).await,
        Ok(CommandAnswer::Applied { .. })
    ));
    assert_eq!(versions_of(&h, run).await, (version_id(&h, 1), None));
    assert_eq!(
        move_to(&h, run, 1).await.expect("on its version"),
        CommandAnswer::AlreadyInTargetState {
            state: WorkflowRunState::Active
        }
    );
    let _again = move_to(&h, run, 2).await.expect("recorded again");
    h.command_applies(
        run,
        WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::IncludeRunning,
        },
    )
    .await;
    assert_eq!(versions_of(&h, run).await, (version_id(&h, 1), None));
    assert_eq!(
        events_of(&h, run, 8).await,
        vec![(
            Some(3),
            None,
            pair_data(version_id(&h, 1), version_id(&h, 2))
        )]
    );
    assert!(matches!(
        move_to(&h, run, 2).await,
        Err(CommandError::Refused(CommandRefusal::NotAllowedInState {
            state: WorkflowRunState::Ending
        }))
    ));
    h.teardown().await;
}

#[tokio::test]
async fn the_ending_function_clears_a_pending_move_with_the_refused_event() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let _first = turn(&h, records_the_time).await;
    let _recorded = move_to(&h, run, 2).await.expect("recorded");
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let status: String = client
        .query_one(
            "SELECT perennial.perennial_enter_workflow_ending($1, $2, 9::smallint, 2::smallint, 11::smallint)",
            &[&run, &h.workflow_class_id],
        )
        .await
        .expect("enter ending")
        .get(0);
    assert_eq!(status, "ENDING");
    assert_eq!(versions_of(&h, run).await, (version_id(&h, 1), None));
    assert_eq!(
        events_of(&h, run, 8).await,
        vec![(
            Some(3),
            None,
            pair_data(version_id(&h, 1), version_id(&h, 2))
        )]
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_move_refuses_a_graph_run_an_unregistered_version_other_limit_facts_and_an_ended_run() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let refused = |answer: Result<CommandAnswer, CommandError>| match answer {
        Err(CommandError::Refused(refusal)) => refusal,
        other => panic!("expected a refusal, got {other:?}"),
    };
    assert_eq!(
        refused(move_to(&h, run, 9).await),
        CommandRefusal::VersionNotRegistered { version: 9 }
    );
    assert_eq!(
        refused(move_to(&h, run, 3).await),
        CommandRefusal::VersionMoveChangesRunLimit { version: 3 }
    );
    assert!(matches!(
        move_to(&h, run, 0).await,
        Err(CommandError::Invalid(
            CommandValidationError::VersionNotPositive { version: 0 }
        ))
    ));
    assert_eq!(count(&h, VERSION_MOVE_COMMAND_ROWS, run).await, 0);
    let _ended = turn(&h, |ctx| {
        Box::pin(async move {
            let _now = ctx.now().await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert!(matches!(
        refused(move_to(&h, run, 2).await),
        CommandRefusal::RunAlreadyEnded {
            state: WorkflowRunState::Completed,
            ..
        }
    ));
    let graph = h.start_graph("wf.main", 1, b"{}").await;
    assert_eq!(
        refused(move_to(&h, graph, 2).await),
        CommandRefusal::RunOfAnotherDefinition {
            found: perennial_core_model::refusal::RegisteredName::new("wf.main".to_owned())
                .expect("a name"),
        }
    );
    h.teardown().await;
}

/// Replays the recorded time, then, before its next call, another operator
/// move to version 1 clears the pending move: the replay's move then finds
/// another pending version.
fn a_second_move_lands_during_the_replay(
    pool: Arc<CorePool>,
    second: WorkflowRunCommand,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            let _first = ctx.now().await?;
            let cleared = send(&pool, &second).await.expect("the second move");
            assert!(matches!(cleared, CommandAnswer::Applied { .. }));
            let _second = ctx.now().await?;
            Ok(DurableBodyResult::Yield)
        })
    }
}

#[tokio::test]
async fn a_second_move_during_the_replay_leaves_nothing_of_the_first_written() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let _first = turn(&h, records_the_time).await;
    let _recorded = move_to(&h, run, 2).await.expect("recorded");
    let second = command(&h, run, 1);
    let report = turn(
        &h,
        a_second_move_lands_during_the_replay(Arc::clone(&h.pool), second),
    )
    .await;
    assert_eq!(
        report.outcome,
        DurableTurnOutcome::VersionMoveSuperseded { steps_recorded: 0 }
    );
    assert_eq!(versions_of(&h, run).await, (version_id(&h, 1), None));
    assert_eq!(
        count(&h, STEP_ROWS, run).await,
        1,
        "the new step is not written"
    );
    assert!(events_of(&h, run, 9).await.is_empty());
    assert!(events_of(&h, run, 8).await.is_empty());
    h.teardown().await;
}

fn moves_another_run(
    target: WorkflowRunLocation,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            let action = WorkflowRunCommandAction::MoveToVersion { version: 2 };
            let answer = ctx.command_workflow_run(target, action, "move it").await?;
            assert!(
                matches!(
                    answer,
                    RecordedWorkflowCommand::Answered(CommandAnswer::VersionMoveRecorded {
                        version: 2,
                        ..
                    })
                ),
                "expected the recorded move, got {answer:?}"
            );
            Ok(DurableBodyResult::Yield)
        })
    }
}

#[tokio::test]
async fn a_recorded_move_from_a_durable_function_moves_once_and_its_replay_commands_nothing_again()
{
    let h = fixture().await;
    let target = h.start_graph("dur.mv", 1, b"{}").await;
    let _target_turn = turn(&h, records_the_time).await;
    let boss = h.start_graph("dur.boss", 1, b"{}").await;
    let first = turn_of(&h, "dur.boss", moves_another_run(at(&h, target))).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Yield { .. }));
    assert_eq!(versions_of(&h, target).await.1, Some(version_id(&h, 2)));
    let issued =
        "SELECT count(*) FROM perennial.perennial_operator_commands WHERE issued_by_run_id = $1 AND kind = 6";
    assert_eq!(count(&h, issued, boss).await, 1);
    let replayed = turn_of(&h, "dur.boss", moves_another_run(at(&h, target))).await;
    assert!(matches!(replayed.outcome, DurableTurnOutcome::Yield { .. }));
    assert_eq!(
        count(&h, issued, boss).await,
        1,
        "the replay commands nothing again"
    );
    let moved = turn(&h, records_the_time).await;
    assert!(matches!(moved.outcome, DurableTurnOutcome::Yield { .. }));
    assert_eq!(versions_of(&h, target).await, (version_id(&h, 2), None));
    h.teardown().await;
}

#[tokio::test]
async fn the_state_read_lists_the_version_move_for_a_durable_run_only_and_shows_a_pending_move() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let graph = h.start_graph("wf.main", 1, b"{}").await;
    let durable_read = h.read_run(run, None).await.run;
    assert!(durable_read
        .allowed_commands
        .contains(&WorkflowCommand::MoveToVersion));
    let graph_read = h.read_run(graph, None).await.run;
    assert!(!graph_read
        .allowed_commands
        .contains(&WorkflowCommand::MoveToVersion));
    let _recorded = move_to(&h, run, 2).await.expect("recorded");
    let pending_read = h.read_run(run, None).await.run;
    assert_eq!(pending_read.pending_version_id, Some(version_id(&h, 2)));
    assert_eq!(pending_read.pending_version, Some(2));
    assert_eq!(durable_read.pending_version, None);
    assert_eq!(pending_read.workflow_version_id, version_id(&h, 1));
    h.teardown().await;
}

/// `dur.sg` version 1 accepts `approve` and `reject`, version 2 only
/// `approve`, version 3 both again.
async fn signals_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(
            durable("dur.sg", 1)
                .with_signal("approve", 4)
                .with_signal("reject", 4),
        )
        .with_workflow(durable("dur.sg", 2).with_signal("approve", 4))
        .with_workflow(
            durable("dur.sg", 3)
                .with_signal("approve", 4)
                .with_signal("reject", 4),
        );
    GraphTestHarness::new(cfg).await
}

/// Sends the signal `name` with no key to `run`.
async fn try_signal(
    h: &GraphTestHarness,
    run: Uuid,
    name: &str,
) -> Result<SignalSendAnswer, SignalSendError> {
    let request = SignalSendRequest {
        target: at(h, run),
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            "dur.sg".to_owned(),
        ),
        signal_name: name.to_owned(),
        payload: b"{}".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("request id"),
    };
    let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
    send_signal(&h.pool, StatementLog::Off, None, None, &prepared).await
}

async fn buffer_signal(h: &GraphTestHarness, run: Uuid, name: &str) {
    let answer = try_signal(h, run, name)
        .await
        .expect("the signal is accepted");
    assert!(
        matches!(
            answer,
            SignalSendAnswer::Accepted {
                delivery: SignalDelivery::Buffered,
                ..
            }
        ),
        "no wait is open: {answer:?}"
    );
}

/// Version 2 has no wait for `reject`, which the versions 1 and 3 declare. A run
/// on version 2 refuses it, and accepts it when it moves to version 3.
#[tokio::test]
async fn a_signal_that_only_another_version_declares_is_refused() {
    let h = signals_fixture().await;
    let run = h.start_graph("dur.sg", 2, b"{}").await;
    let refused = try_signal(&h, run, "reject").await;
    assert!(
        matches!(
            refused,
            Err(SignalSendError::Refused(SignalRefusal::NotDeclared))
        ),
        "{refused:?}"
    );
    buffer_signal(&h, run, "approve").await;
    assert!(matches!(
        move_to(&h, run, 3).await,
        Ok(CommandAnswer::VersionMoveRecorded { version: 3, .. })
    ));
    buffer_signal(&h, run, "reject").await;
    h.teardown().await;
}

#[tokio::test]
async fn a_move_to_a_version_that_does_not_accept_a_buffered_signal_is_refused_and_writes_nothing()
{
    let h = signals_fixture().await;
    let run = h.start_graph("dur.sg", 1, b"{}").await;
    let first = h.durable_turn_of("dur.sg", records_the_time).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Yield { .. }));
    buffer_signal(&h, run, "approve").await;
    buffer_signal(&h, run, "reject").await;

    assert_eq!(
        move_to(&h, run, 2).await.map_err(|error| match error {
            CommandError::Refused(refusal) => refusal,
            other @ (CommandError::Absent(_)
            | CommandError::Invalid(_)
            | CommandError::CommandIdReused { .. }
            | CommandError::OutcomeUnknown { .. }
            | CommandError::Broker(_)) => panic!("expected a refusal, got {other:?}"),
        }),
        Err(CommandRefusal::VersionMoveDropsBufferedSignal {
            version: 2,
            signal: "reject".to_owned(),
        })
    );
    let version_of = |version: i16| h.ids.workflow_versions[&("dur.sg".to_owned(), version)];
    assert_eq!(versions_of(&h, run).await, (version_of(1), None));
    assert_eq!(count(&h, VERSION_MOVE_COMMAND_ROWS, run).await, 0);
    assert_eq!(count(&h, VERSION_MOVE_INBOX_ROWS, run).await, 0);

    assert!(matches!(
        move_to(&h, run, 3).await,
        Ok(CommandAnswer::VersionMoveRecorded { version: 3, .. })
    ));
    assert!(
        matches!(move_to(&h, run, 1).await, Ok(CommandAnswer::Applied { .. })),
        "a move to the run's own version clears the pending move with no signal check"
    );
    assert_eq!(versions_of(&h, run).await, (version_of(1), None));
    assert_eq!(count(&h, VERSION_MOVE_COMMAND_ROWS, run).await, 2);
    h.teardown().await;
}

/// The id of the signal name `name` of `dur.sg`.
async fn signal_name_id(h: &GraphTestHarness, name: &str) -> i32 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT sn.signal_name_id FROM perennial.perennial_signal_names sn \
             JOIN perennial.perennial_workflows w ON w.workflow_id = sn.workflow_id \
             WHERE w.name = 'dur.sg' AND sn.name = $1",
            &[&name],
        )
        .await
        .expect("signal name")
        .get(0)
}

const BUFFERED_SIGNALS: &str = "SELECT count(*) FROM perennial.perennial_workflow_run_signals \
     WHERE workflow_run_id = $1 AND consumed_by_step_seq IS NULL";

#[tokio::test]
async fn a_signal_that_arrives_after_a_move_is_recorded_refuses_the_move_when_its_replay_would_commit(
) {
    let h = signals_fixture().await;
    let run = h.start_graph("dur.sg", 1, b"{}").await;
    let _first = h.durable_turn_of("dur.sg", records_the_time).await;
    assert!(matches!(
        move_to(&h, run, 2).await,
        Ok(CommandAnswer::VersionMoveRecorded { version: 2, .. })
    ));
    buffer_signal(&h, run, "reject").await;
    let reject = signal_name_id(&h, "reject").await;

    let refused = h.durable_turn_of("dur.sg", records_two_times).await;
    assert_eq!(
        refused.outcome,
        DurableTurnOutcome::VersionMoveRefused {
            difference: MoveDifference::BufferedSignalNotAccepted {
                signal_name_id: reject
            },
            steps_recorded: 0,
        }
    );
    let version_of = |version: i16| h.ids.workflow_versions[&("dur.sg".to_owned(), version)];
    assert_eq!(versions_of(&h, run).await, (version_of(1), None));
    let data = [
        pair_data(version_of(1), version_of(2)),
        reject.to_be_bytes().to_vec(),
    ]
    .concat();
    assert_eq!(events_of(&h, run, 8).await, vec![(Some(4), None, data)]);
    assert!(
        events_of(&h, run, 9).await.is_empty(),
        "the run never moved"
    );
    assert_eq!(
        count(&h, STEP_ROWS, run).await,
        1,
        "nothing of the replay is written"
    );
    assert_eq!(
        count(&h, BUFFERED_SIGNALS, run).await,
        1,
        "the signal stays"
    );
    let old_code = h.durable_turn_of("dur.sg", records_two_times).await;
    assert!(matches!(old_code.outcome, DurableTurnOutcome::Yield { .. }));
    assert_eq!(
        count(&h, STEP_ROWS, run).await,
        2,
        "the run's own code runs"
    );
    h.teardown().await;
}

/// Sends `action` to `run` as an operator command.
async fn command_run(
    h: &GraphTestHarness,
    run: Uuid,
    action: WorkflowRunCommandAction,
) -> CommandAnswer {
    let command = WorkflowRunCommand {
        action,
        ..command(h, run, 1)
    };
    send(&h.pool, &command).await.expect("the command applies")
}

/// Writes one event row of `kind` for `run` with its `code`, step and data.
async fn write_event(
    h: &GraphTestHarness,
    run: Uuid,
    kind: i16,
    code: Option<i16>,
    step_seq: Option<i32>,
    data: &[u8],
) {
    let born = perennial_core_store::history::identity::uuid7::uuid7_birth_at(run)
        .expect("a uuid7 run id");
    let _covered = perennial_core_store::test_support::partitions::covered_workflow_range(
        &h.pool,
        h.workflow_class_id,
        born,
    )
    .await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let written = client
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_events (workflow_run_id, seq, at, step_seq, kind, \
                 code, retention_class_id, data, operator_reason) \
             VALUES ($1, nextval('perennial.perennial_workflow_run_event_seq'), perennial.perennial_now(), $2, $3, $4, \
                 $5, $6, NULL)",
            &[&run, &step_seq, &kind, &code, &h.workflow_class_id, &data],
        )
        .await
        .expect("an event row");
    assert_eq!(written, 1);
}

#[tokio::test]
async fn the_history_of_one_run_reads_every_one_of_the_eleven_event_kinds_in_order() {
    use perennial_core_model::catalog::WorkflowEventKind;
    use perennial_core_store::broker::workflow_reads::{
        read_workflow_run_events, WorkflowReadOutcome,
    };

    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let _first = turn(&h, records_the_time).await;
    let paused = command_run(&h, run, WorkflowRunCommandAction::Pause).await;
    assert!(matches!(paused, CommandAnswer::Applied { .. }));
    let _resumed = command_run(&h, run, WorkflowRunCommandAction::Resume).await;
    let _refused_move = move_to(&h, run, 2).await.expect("recorded");
    let _refused = turn(&h, starts_a_task).await;
    let _moved_move = move_to(&h, run, 2).await.expect("recorded");
    let moved = turn(&h, records_two_times).await;
    assert!(matches!(moved.outcome, DurableTurnOutcome::Yield { .. }));
    // The kinds that no path of this run writes: one row of each, as their
    // writers store them (their own tests cover the writers).
    write_event(&h, run, 2, Some(4), None, &[0, 3, 0, 3]).await;
    write_event(&h, run, 3, Some(2), Some(1), &7_i64.to_be_bytes()).await;
    write_event(&h, run, 4, None, None, &[1, 2, 3]).await;
    write_event(&h, run, 5, Some(6), None, &[]).await;
    write_event(&h, run, 6, None, Some(1), &[]).await;
    write_event(&h, run, 10, Some(1), None, &[1]).await;
    write_event(&h, run, 11, None, Some(2), &[9, 9]).await;

    let events = match read_workflow_run_events(&h.pool, StatementLog::Off, run, None)
        .await
        .expect("the history")
    {
        WorkflowReadOutcome::Found(events) => events,
        WorkflowReadOutcome::Absent(reason) => panic!("the run is absent: {reason:?}"),
    };
    let seqs: Vec<i64> = events.iter().map(|event| event.seq).collect();
    let mut ordered = seqs.clone();
    ordered.sort_unstable();
    assert_eq!(seqs, ordered, "the history is in seq order");
    let kinds: std::collections::BTreeSet<i16> =
        events.iter().map(|event| event.kind.to_db_code()).collect();
    let all: std::collections::BTreeSet<i16> = WorkflowEventKind::ALL
        .iter()
        .map(|kind| kind.to_db_code())
        .collect();
    assert_eq!(kinds, all, "one history holds all 11 kinds: {events:?}");
    let consumed = events
        .iter()
        .find(|event| event.kind == WorkflowEventKind::SignalConsumed)
        .expect("kind 11");
    assert_eq!(
        (consumed.code, consumed.step_seq, consumed.data.as_deref()),
        (None, Some(2), Some([9_u8, 9].as_slice()))
    );
    let moved_event = events
        .iter()
        .find(|event| event.kind == WorkflowEventKind::VersionMoved)
        .expect("kind 9");
    assert_eq!(
        moved_event.data.as_deref(),
        Some(pair_data(version_id(&h, 1), version_id(&h, 2)).as_slice())
    );
    h.teardown().await;
}

/// Replays a pending version move whose code issues `action` on its own run
/// and then calls a task step, which differs from the recorded time step.
async fn turn_after_command_and_task_mismatch(
    h: &GraphTestHarness,
    run: Uuid,
    action: WorkflowRunCommandAction,
) -> DurableWakeUpReport {
    let pool = Arc::clone(&h.pool);
    let location = at(h, run);
    turn(h, move |ctx| {
        Box::pin(async move {
            let command = WorkflowRunCommand {
                target: location,
                command_id: mint_workflow_id().expect("command id"),
                operator_reason: "command during the move replay".to_owned(),
                issuer: CommandIssuer::Operator,
                action,
            };
            let answer = send(&pool, &command).await.expect("the command applies");
            assert!(
                matches!(answer, CommandAnswer::Applied { .. }),
                "the command applies, got {answer:?}"
            );
            let _step = ctx
                .start_task(DurableTaskRequest::new("t.a", b"1".to_vec()))
                .await?;
            Ok(DurableBodyResult::Yield)
        })
    })
    .await
}

#[tokio::test]
async fn a_refused_move_yields_when_paused_and_drains_when_ending() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let _first = turn(&h, records_the_time).await;
    let _recorded = move_to(&h, run, 2).await.expect("recorded");
    let report =
        turn_after_command_and_task_mismatch(&h, run, WorkflowRunCommandAction::Pause).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::RunPausedAtCall { .. }),
        "a paused refused move yields: {:?}",
        report.outcome
    );
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Paused
    );
    assert_eq!(
        versions_of(&h, run).await,
        (version_id(&h, 1), Some(version_id(&h, 2))),
        "the pending move stays while paused"
    );
    assert_eq!(events_of(&h, run, 8).await.len(), 0);
    h.teardown().await;

    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let _first = turn(&h, records_the_time).await;
    let _recorded = move_to(&h, run, 2).await.expect("recorded");
    let report = turn_after_command_and_task_mismatch(
        &h,
        run,
        WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
        },
    )
    .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Cancelled { .. }),
        "an ending refused move drains: {:?}",
        report.outcome
    );
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Cancelled
    );
    h.teardown().await;
}

/// The move put the wake-up on the route of version 4 with the priority of
/// version 4. The refusal gives it the route and the priority of version 1.
#[tokio::test]
async fn a_claim_finds_the_run_after_a_refused_move_to_a_version_of_another_wake_up_priority() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let _first = turn(&h, records_the_time).await;
    let _recorded = move_to(&h, run, 4).await.expect("recorded");
    let refused = turn(&h, starts_a_task).await;
    assert!(
        matches!(
            refused.outcome,
            DurableTurnOutcome::VersionMoveRefused { .. }
        ),
        "{:?}",
        refused.outcome
    );
    let next = try_begin_wake_up_of(&h, "dur.mv").await;
    assert_eq!(
        next.map(|begun| (begun.workflow_run_id, begun.pending_version_id)),
        Some((run, None)),
        "a claim on the route of version 1 finds the run"
    );
    h.teardown().await;
}

/// A code that records the time and then sleeps for an hour.
fn records_the_time_and_sleeps(ctx: &mut DurableContext) -> BodyFuture<'_> {
    Box::pin(async move {
        let _now = ctx.now().await?;
        ctx.sleep(DurableSleepRequest::after(Duration::from_secs(3_600)))
            .await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

/// [`records_the_time_and_sleeps`], with `move_command` sent before the sleep.
fn is_moved_before_it_sleeps(
    pool: Arc<CorePool>,
    move_command: WorkflowRunCommand,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            let _now = ctx.now().await?;
            let recorded = send(&pool, &move_command).await.expect("the move");
            assert!(matches!(
                recorded,
                CommandAnswer::VersionMoveRecorded { .. }
            ));
            ctx.sleep(DurableSleepRequest::after(Duration::from_secs(3_600)))
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// The version of the route on which the wake-up of `run` waits, and whether
/// the wake-up is due.
async fn waits_on_version_and_is_due(h: &GraphTestHarness, run: Uuid) -> (i16, bool) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT v.version, q.due_at <= perennial.perennial_now() \
             FROM perennial.perennial_wake_up_queue q \
             JOIN perennial.perennial_claim_routes r ON r.route_id = q.route_id \
             JOIN perennial.perennial_workflow_versions v \
               ON v.workflow_version_id = r.workflow_version_id \
             WHERE q.workflow_run_id = $1 AND q.state = 1",
            &[&run],
        )
        .await
        .expect("the waiting wake-up entry of the run");
    (row.get(0), row.get(1))
}

/// Gives `run` a deadline in one hour.
async fn set_a_deadline(h: &GraphTestHarness, run: Uuid) {
    let set =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_workflow_runs \
                 SET deadline = perennial.perennial_now() + interval '1 hour' WHERE id = $1",
                &[&run],
            )
            .await
            .expect("set the deadline");
    assert_eq!(set, 1);
}

/// [`records_the_time_then_raises`], with `move_command` sent before the error.
fn is_moved_before_it_raises(
    pool: Arc<CorePool>,
    move_command: WorkflowRunCommand,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            let recorded = send(&pool, &move_command).await.expect("the move");
            assert!(matches!(
                recorded,
                CommandAnswer::VersionMoveRecorded { .. }
            ));
            records_the_time_then_raises(ctx).await
        })
    }
}

/// A quarantined run keeps one wake-up entry, for its deadline. The workers of
/// version 1 can be gone when the deadline passes.
#[tokio::test]
async fn the_deadline_of_a_quarantined_run_waits_on_the_route_of_the_version_that_it_moves_to() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    set_a_deadline(&h, run).await;
    let stopped = turn(&h, records_the_time_then_raises).await;
    assert!(
        matches!(stopped.outcome, DurableTurnOutcome::Quarantined { .. }),
        "{:?}",
        stopped.outcome
    );
    assert_eq!(waits_on_version_and_is_due(&h, run).await, (1, false));
    let _recorded = move_to(&h, run, 4).await.expect("recorded");
    assert_eq!(waits_on_version_and_is_due(&h, run).await, (4, false));
    h.teardown().await;
}

/// The same when the move came first: the wake-up that quarantines the run
/// still runs the code of version 1, on the route of version 1.
#[tokio::test]
async fn the_deadline_of_a_run_that_is_quarantined_with_a_pending_move_waits_on_the_new_version() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    set_a_deadline(&h, run).await;
    let body = is_moved_before_it_raises(Arc::clone(&h.pool), command(&h, run, 4));
    let stopped = turn(&h, body).await;
    assert!(
        matches!(stopped.outcome, DurableTurnOutcome::Quarantined { .. }),
        "{:?}",
        stopped.outcome
    );
    assert_eq!(waits_on_version_and_is_due(&h, run).await, (4, false));
    h.teardown().await;
}

/// A wake-up that lingers runs the engine again for the inbox item of a move.
/// That run consumes the item, and its code is still the code of version 1. The
/// move does not wait for the timer at which the code suspends.
#[tokio::test]
async fn a_move_that_reaches_a_lingering_wake_up_is_replayed_at_once_and_not_at_the_next_timer() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let begun = h.begin_next_wake_up_of("dur.mv").await;
    let options = DurableRunOptions {
        linger: LingerWindow::open_for(std::time::Duration::from_secs(60)),
        ..DurableRunOptions::for_test_url(h.db.url())
    };
    let pool = Arc::clone(&h.pool);
    let moved_in_its_body = is_moved_before_it_sleeps(pool, command(&h, run, 2));
    let pool = Arc::clone(&h.pool);
    let first = run_durable_wake_up(pool, StatementLog::Off, &begun, &options, moved_in_its_body)
        .await
        .expect("the first run of the engine");
    assert!(
        matches!(
            first.outcome,
            DurableTurnOutcome::Lingering {
                wait: LingerWait::InboxHasItems,
                ..
            }
        ),
        "{:?}",
        first.outcome
    );
    let again = records_the_time_and_sleeps;
    let pool = Arc::clone(&h.pool);
    let second = run_durable_wake_up(pool, StatementLog::Off, &begun, &options, again)
        .await
        .expect("the second run of the engine");
    assert!(
        matches!(second.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        second.outcome
    );
    assert_eq!(count(&h, VERSION_MOVE_INBOX_ROWS, run).await, 0);
    assert_eq!(
        waits_on_version_and_is_due(&h, run).await,
        (2, true),
        "the pending move is due at once on the route of version 2"
    );
    let _replayed = turn(&h, records_the_time_and_sleeps).await;
    assert_eq!(versions_of(&h, run).await, (version_id(&h, 2), None));
    h.teardown().await;
}

/// The begin of the claim `claim_generation` of `run`, by a worker that serves
/// every version.
fn begin_of(h: &GraphTestHarness, run: Uuid, claim_generation: i64) -> BeginWakeUpRequest {
    BeginWakeUpRequest {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
        worker_id: h.ids.worker_id,
        claim_generation,
        served_version_ids: None,
        crash_limit: None,
    }
}

/// A worker that lost the reply of a begin sends the begin again. The wake-up
/// began for the code of version 1, so the second answer names no later move.
#[tokio::test]
async fn a_repeated_begin_names_no_move_that_was_recorded_after_the_first_one() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let first = h.begin_next_wake_up_of("dur.mv").await;
    assert_eq!(first.pending_version_id, None);
    let _recorded = move_to(&h, run, 2).await.expect("recorded");
    let repeat = begin_of(&h, run, first.claim_generation);
    let second = begin_wake_up(&h.pool, StatementLog::Off, &repeat)
        .await
        .expect("the second begin");
    assert_eq!(second, BeginWakeUpOutcome::AlreadyBegun(first));
    h.teardown().await;
}

/// A move that is cleared between the claim on the route of version 2 and the
/// begin leaves the run on version 1: none of the code of version 2 runs.
#[tokio::test]
async fn a_move_that_is_cleared_after_the_claim_gives_the_wake_up_back_to_version_1() {
    let h = fixture().await;
    let run = h.start_graph("dur.mv", 1, b"{}").await;
    let _recorded = move_to(&h, run, 2).await.expect("recorded");
    let claim = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let claimed = claim_wake_ups(&h.pool, StatementLog::Off, &claim)
        .await
        .expect("the claim")
        .claimed;
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].workflow_version, 2);
    let cleared = move_to(&h, run, 1).await;
    assert!(matches!(cleared, Ok(CommandAnswer::Applied { .. })));
    let begin = begin_of(&h, run, claimed[0].claim_generation);
    let begun = begin_wake_up(&h.pool, StatementLog::Off, &begin)
        .await
        .expect("the begin");
    assert_eq!(
        begun,
        BeginWakeUpOutcome::ReleasedToVersionRoute {
            target_version_id: version_id(&h, 1)
        }
    );
    assert_eq!(waits_on_version_and_is_due(&h, run).await, (1, true));
    h.teardown().await;
}
