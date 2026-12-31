//! Races of the workflow run commands: a repeat of one command id, a
//! recorded cancel from a durable function against an operator pause of the
//! same run in both orders, and a version move against the begin of a
//! wake-up claimed before it and against a frontier of a running wake-up.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};

use tokio::sync::oneshot;
use uuid::Uuid;

use super::harness::{count, wait_until_blocked_by, Holder, LockWait};
use super::support::{at, checkout_statement, durable, hand_off, pid_in, HandOff};
use perennial_core_db::db::IsolationLevel;
use perennial_core_durable::durable::recorded_calls::RecordedWorkflowCommand;
use perennial_core_durable::durable::wake_up::{
    begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest,
};
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableContext, DurableRunOptions,
    DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig,
};
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState};
use perennial_core_model::core::declarations::WaitTarget;
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::lifecycle::{
    run_command_locked_in_tx, run_workflow_run_command, CommandAnswer, CommandError, CommandIssuer,
    CommandOutcome, CommandRefusal, WorkflowRunCommand, WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The durable function that commands [`PEER`] runs.
pub(super) const BOSS: &str = "dur.boss";
/// The durable function that is commanded.
pub(super) const PEER: &str = "dur.peer";
/// The signal of [`PEER`].
pub(super) const ASK: &str = "ask";
/// A durable function with versions 1, 2 and 3.
const MOVED: &str = "dur.mv";

pub(super) async fn fixture() -> GraphTestHarness {
    let boss = durable(BOSS)
        .with_step_definitions(vec![WaitTarget::Workflow(PEER.to_owned())])
        .with_observed(WaitTarget::Workflow(PEER.to_owned()));
    let mut cfg = HarnessConfig::default()
        .with_workflow(boss)
        .with_workflow(durable(PEER).with_signal(ASK, 4));
    for version in 1..=3 {
        let mut moved = durable(MOVED);
        moved.version = version;
        cfg = cfg.with_workflow(moved);
    }
    GraphTestHarness::new(cfg).await
}

fn operator_command(
    h: &GraphTestHarness,
    run: Uuid,
    action: WorkflowRunCommandAction,
) -> WorkflowRunCommand {
    WorkflowRunCommand {
        target: at(h, run),
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a race test".to_owned(),
        issuer: CommandIssuer::Operator,
        action,
    }
}

async fn state_of(h: &GraphTestHarness, run: Uuid) -> WorkflowRunState {
    h.read_run(run, None).await.run.state
}

#[tokio::test]
async fn a_repeat_of_a_command_id_that_waits_for_the_first_answers_already_applied_with_one_row() {
    let h = fixture().await;
    let run = h.start_graph(PEER, 1, b"{}").await;
    let observer = h.db.connect().await;
    let pause = operator_command(&h, run, WorkflowRunCommandAction::Pause);
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let first = pid_in(&mut tx, deadline).await;
    let applied = run_command_locked_in_tx(&mut tx, StatementLog::Off, &pause, deadline)
        .await
        .expect("the first copy");
    assert!(
        matches!(applied, CommandOutcome::Written(_)),
        "got {applied:?}"
    );
    let (repeat, ()) = tokio::join!(
        run_workflow_run_command(&h.pool, StatementLog::Off, None, &pause),
        async {
            let _waits = wait_until_blocked_by(&observer, first, LockWait::AnyLock).await;
            tx.commit(deadline).await.expect("commit the first copy");
        }
    );
    assert!(
        matches!(repeat, Ok(CommandAnswer::AlreadyApplied { .. })),
        "the probe runs after the row lock: {repeat:?}"
    );
    let rows = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_operator_commands WHERE command_id = $1",
        &[&pause.command_id],
    )
    .await;
    assert_eq!(rows, 1);
    h.teardown().await;
}

type Answers = Arc<Mutex<Vec<RecordedWorkflowCommand>>>;

/// The boss's code: one recorded cancel of `target`, then a yield.
fn cancels(
    target: Uuid,
    class: i16,
    answers: &Answers,
) -> impl for<'a> FnOnce(
    &'a mut perennial_core_durable::durable::DurableContext,
) -> perennial_core_durable::durable_test_support::graph_harness::DurableBodyFuture<'a>{
    let answers = Arc::clone(answers);
    move |ctx| {
        Box::pin(async move {
            let location = perennial_core_store::broker::workflow_reads::WorkflowRunLocation {
                workflow_run_id: target,
                retention_class_id: class,
            };
            let cancel = WorkflowRunCommandAction::Cancel {
                running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
            };
            let answer = ctx
                .command_workflow_run(location, cancel, "boss cancels")
                .await?;
            answers.lock().expect("answers").push(answer);
            Ok(DurableBodyResult::Yield)
        })
    }
}

fn recorded_answers(answers: &Answers) -> Vec<RecordedWorkflowCommand> {
    answers.lock().expect("answers").clone()
}

#[tokio::test]
async fn a_recorded_cancel_that_holds_the_targets_row_makes_an_operator_pause_wait_and_refuse() {
    let h = fixture().await;
    let peer = h.start_graph(PEER, 1, b"{}").await;
    let _boss = h.start_graph(BOSS, 1, b"{}").await;
    let observer = h.db.connect().await;
    let gate = Holder::connect(h.db.url()).await;
    gate.begin().await;
    gate.lock_run_exclusive(peer).await;
    let answers: Answers = Arc::new(Mutex::new(Vec::new()));
    let pause = operator_command(&h, peer, WorkflowRunCommandAction::Pause);
    let (go, started) = oneshot::channel::<()>();
    let paused = async {
        started.await.expect("the start of the pause");
        run_workflow_run_command(&h.pool, StatementLog::Off, None, &pause).await
    };
    let controller = async {
        let cancel = wait_until_blocked_by(&observer, gate.pid(), LockWait::Advisory).await;
        go.send(()).expect("start the pause");
        let _pause_waits = wait_until_blocked_by(&observer, cancel, LockWait::Row).await;
        gate.rollback().await;
    };
    let (turn, pause_answer, ()) = tokio::join!(
        h.durable_turn_of(BOSS, cancels(peer, h.workflow_class_id, &answers)),
        paused,
        controller
    );
    assert!(matches!(turn.outcome, DurableTurnOutcome::Yield { .. }));
    assert!(matches!(
        recorded_answers(&answers).as_slice(),
        [RecordedWorkflowCommand::Answered(
            CommandAnswer::Applied { .. }
        )]
    ));
    assert!(
        matches!(
            pause_answer,
            Err(CommandError::Refused(CommandRefusal::NotAllowedInState {
                state: WorkflowRunState::Ending
            }))
        ),
        "got {pause_answer:?}"
    );
    assert_eq!(state_of(&h, peer).await, WorkflowRunState::Ending);
    h.teardown().await;
}

#[tokio::test]
async fn a_recorded_cancel_that_waits_for_an_operator_pause_cancels_the_paused_run_once() {
    let h = fixture().await;
    let peer = h.start_graph(PEER, 1, b"{}").await;
    let boss = h.start_graph(BOSS, 1, b"{}").await;
    let observer = h.db.connect().await;
    let pause = operator_command(&h, peer, WorkflowRunCommandAction::Pause);
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let pauser = pid_in(&mut tx, deadline).await;
    let applied = run_command_locked_in_tx(&mut tx, StatementLog::Off, &pause, deadline)
        .await
        .expect("the pause");
    assert!(
        matches!(applied, CommandOutcome::Written(_)),
        "got {applied:?}"
    );
    let answers: Answers = Arc::new(Mutex::new(Vec::new()));
    let (turn, ()) = tokio::join!(
        h.durable_turn_of(BOSS, cancels(peer, h.workflow_class_id, &answers)),
        async {
            let _cancel_waits = wait_until_blocked_by(&observer, pauser, LockWait::Row).await;
            tx.commit(deadline).await.expect("commit the pause");
        }
    );
    assert!(matches!(turn.outcome, DurableTurnOutcome::Yield { .. }));
    assert_eq!(state_of(&h, peer).await, WorkflowRunState::Ending);
    let replay = h
        .durable_turn_of(BOSS, cancels(peer, h.workflow_class_id, &answers))
        .await;
    assert!(matches!(replay.outcome, DurableTurnOutcome::Yield { .. }));
    let answers = recorded_answers(&answers);
    assert!(
        matches!(
            answers.as_slice(),
            [
                RecordedWorkflowCommand::Answered(CommandAnswer::Applied { .. }),
                RecordedWorkflowCommand::Answered(CommandAnswer::Applied { .. })
            ]
        ),
        "the replay reads the recorded answer: {answers:?}"
    );
    let cancels = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_operator_commands \
         WHERE subject_id = $1 AND issued_by_run_id = $2",
        &[&peer, &boss],
    )
    .await;
    assert_eq!(cancels, 1, "the replay commands nothing again");
    h.teardown().await;
}

fn version_id(h: &GraphTestHarness, version: i16) -> i32 {
    h.ids.workflow_versions[&(MOVED.to_owned(), version)]
}

/// Claims the one due wake-up of a run of `version` on its version's route.
async fn claim_on_version(h: &GraphTestHarness, version: i16) -> (Uuid, i64) {
    let version_id = version_id(h, version);
    let routes = h
        .all_wake_up_routes()
        .into_iter()
        .filter(|route| route.workflow_version_id == version_id)
        .collect();
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes,
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let entry = claim_wake_ups(&h.pool, StatementLog::Off, &request)
        .await
        .expect("claim")
        .claimed
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("no wake-up is due on the route of version {version}"));
    (entry.workflow_run_id, entry.claim_generation)
}

/// The begin of `claimed` on a worker that serves the versions `served`.
fn begin_request(h: &GraphTestHarness, claimed: (Uuid, i64), served: &[i16]) -> BeginWakeUpRequest {
    BeginWakeUpRequest {
        workflow_run_id: claimed.0,
        retention_class_id: h.workflow_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: claimed.1,
        served_version_ids: Some(served.iter().map(|one| version_id(h, *one)).collect()),
        crash_limit: None,
    }
}

/// A worker of the versions `served` claims a run of version 2 on the route of
/// version 2, and its begin waits for a move of the run to version 3: the begin
/// releases the wake-up to the route of version 3.
async fn begin_behind_a_version_move(served: &[i16]) {
    let h = fixture().await;
    let run = h.start_graph(MOVED, 2, b"{}").await;
    let observer = h.db.connect().await;
    let claimed = claim_on_version(&h, 2).await;
    assert_eq!(claimed.0, run);
    let move_to_3 = operator_command(
        &h,
        run,
        WorkflowRunCommandAction::MoveToVersion { version: 3 },
    );
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let mover = pid_in(&mut tx, deadline).await;
    let recorded = run_command_locked_in_tx(&mut tx, StatementLog::Off, &move_to_3, deadline)
        .await
        .expect("the move");
    assert!(
        matches!(recorded, CommandOutcome::Written(_)),
        "got {recorded:?}"
    );
    let begin = begin_request(&h, claimed, served);
    let (begun, ()) = tokio::join!(begin_wake_up(&h.pool, StatementLog::Off, &begin), async {
        let _begin_waits = wait_until_blocked_by(&observer, mover, LockWait::AnyLock).await;
        tx.commit(deadline).await.expect("commit the move");
    });
    assert!(
        matches!(begun, Ok(BeginWakeUpOutcome::ReleasedToVersionRoute { target_version_id }) if target_version_id == version_id(&h, 3)),
        "a claim on the route of version 2 runs no code for the move to version 3: {begun:?}"
    );
    let reclaimed = claim_on_version(&h, 3).await;
    let begin = begin_request(&h, reclaimed, &[3]);
    let begun = begin_wake_up(&h.pool, StatementLog::Off, &begin)
        .await
        .expect("the begin on version 3");
    assert!(
        matches!(begun, BeginWakeUpOutcome::Begun(_)),
        "a worker of version 3 begins it: {begun:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_begin_that_waits_for_a_version_move_releases_the_wake_up_to_the_new_versions_route() {
    begin_behind_a_version_move(&[2]).await;
}

/// The claimed route names the code that a wake-up runs. The begin of a worker
/// that also serves the new version does not replay the move with the old code.
#[tokio::test]
async fn a_worker_of_both_versions_whose_begin_waits_for_a_version_move_releases_the_wake_up_too() {
    begin_behind_a_version_move(&[2, 3]).await;
}

/// The code of the moved run in its running wake-up: the hand-off, two
/// recorded values, each its own frontier, then a yield.
async fn records_twice(
    ctx: &mut DurableContext,
    hand_off: HandOff,
) -> Result<DurableBodyResult, DurableBodyError> {
    hand_off.meet().await;
    let _one = ctx.record(|| b"1".to_vec()).await?;
    let _two = ctx.record(|| b"2".to_vec()).await?;
    Ok(DurableBodyResult::Yield)
}

/// Claims and begins the one due wake-up of a run of version 2.
async fn begun_on_version_2(h: &GraphTestHarness) -> BegunWakeUp {
    let claimed = claim_on_version(h, 2).await;
    let begin = begin_request(h, claimed, &[2]);
    match begin_wake_up(&h.pool, StatementLog::Off, &begin)
        .await
        .expect("the begin")
    {
        BeginWakeUpOutcome::Begun(begun) => begun,
        other @ (BeginWakeUpOutcome::AlreadyBegun(_)
        | BeginWakeUpOutcome::EndedOwedE2 { .. }
        | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
        | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
        | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
        | BeginWakeUpOutcome::LostClaim
        | BeginWakeUpOutcome::RunAbsent
        | BeginWakeUpOutcome::Defect) => panic!("expected a begun wake-up, got {other:?}"),
    }
}

#[tokio::test]
async fn a_version_move_that_waits_for_a_frontier_of_a_running_wake_up_is_recorded_and_the_wake_up_runs_on(
) {
    let h = fixture().await;
    let run = h.start_graph(MOVED, 2, b"{}").await;
    let observer = h.db.connect().await;
    let begun = begun_on_version_2(&h).await;
    let gate = Holder::connect(h.db.url()).await;
    let (hand_off, ready, go) = hand_off();
    let move_to_3 = operator_command(
        &h,
        run,
        WorkflowRunCommandAction::MoveToVersion { version: 3 },
    );
    let options = DurableRunOptions::for_test_url(h.db.url());
    let (turn, moved) = tokio::join!(
        run_durable_wake_up(
            Arc::clone(&h.pool),
            StatementLog::Off,
            &begun,
            &options,
            |ctx| { Box::pin(records_twice(ctx, hand_off)) }
        ),
        async {
            ready.await.expect("the code reached its first frontier");
            gate.begin().await;
            gate.lock_run_exclusive(run).await;
            go.send(()).expect("the code waits");
            let frontier = wait_until_blocked_by(&observer, gate.pid(), LockWait::Advisory).await;
            let (moved, ()) = tokio::join!(
                run_workflow_run_command(&h.pool, StatementLog::Off, None, &move_to_3),
                async {
                    let _move_waits_for_the_run_row =
                        wait_until_blocked_by(&observer, frontier, LockWait::Row).await;
                    gate.rollback().await;
                }
            );
            moved
        }
    );
    assert!(
        matches!(
            moved,
            Ok(CommandAnswer::VersionMoveRecorded { version: 3, .. })
        ),
        "got {moved:?}"
    );
    let turn = turn.expect("the wake-up");
    assert!(
        matches!(turn.outcome, DurableTurnOutcome::Yield { .. }),
        "the frontier after the move commits too: {:?}",
        turn.outcome
    );
    let steps = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1",
        &[&run],
    )
    .await;
    assert_eq!(steps, 2, "both frontiers of the running wake-up committed");
    let record = h.read_run(run, None).await.run;
    assert_eq!(record.pending_version_id, Some(version_id(&h, 3)));
    let move_items = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_inbox \
         WHERE workflow_run_id = $1 AND kind = 4 AND command = 6",
        &[&run],
    )
    .await;
    assert_eq!(move_items, 1);
    h.teardown().await;
}
