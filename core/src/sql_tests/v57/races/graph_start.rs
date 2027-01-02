//! Races of the start of a graph run: two schedulers that fire one fire time
//! of a graph schedule, a cancel that commits before the first wake-up of
//! the run begins and builds it, and a cancel that waits for the build.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::harness::{count, wait_until_blocked_by, wait_until_lock_waiters, Holder, LockWait};
use super::support::{at, checkout_statement, pid_in, signals_fixture, GRAPH};
use perennial_core_db::db::IsolationLevel;
use perennial_core_durable::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use perennial_core_durable::durable::wake_up::{
    begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest,
};
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState};
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_model::core::defaults::LOCK_NS_SHAPE;
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::schedules::{
    create_data_schedule, fire_schedule_slot, CreateDataScheduleOutcome, CreateDataScheduleRequest,
    FireScheduleSlotOutcome, FireSlotOutcome, ScheduleError, ScheduleTarget,
};
use perennial_core_store::broker::workflow_reads::GraphShapeReadOutcome;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::{
    run_command_locked_in_tx, run_workflow_run_command, CommandAnswer, CommandIssuer,
    CommandOutcome, WorkflowRunCommand, WorkflowRunCommandAction,
};

async fn graph_schedule(h: &GraphTestHarness) -> (i32, DateTime<Utc>) {
    let request = CreateDataScheduleRequest {
        name: "graph.every_minute".to_owned(),
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a graph schedule".to_owned(),
        pattern: SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(60),
        }),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Workflow {
            workflow_name: GRAPH.to_owned(),
            version: 1,
        },
        plain_input: b"{}".to_vec(),
        retention_class_id: h.workflow_class_id,
        catch_up: 1,
    };
    match create_data_schedule(&h.pool, StatementLog::Off, &request, None)
        .await
        .expect("create")
    {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id,
            next_fire_at,
            ..
        } => (schedule_name_id, next_fire_at),
        other @ (CreateDataScheduleOutcome::AlreadyApplied { .. }
        | CreateDataScheduleOutcome::SameDefinitionExists { .. }) => {
            panic!("expected a new schedule, got {other:?}")
        }
    }
}

/// What one scheduler's fire did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SchedulerFire {
    FiredOneRun,
    FoundTheFireDone,
}

fn scheduler_fire(outcome: Result<FireScheduleSlotOutcome, ScheduleError>) -> SchedulerFire {
    match outcome.expect("a fire") {
        FireScheduleSlotOutcome::Processed { slots, .. } => match slots.as_slice() {
            [FireSlotOutcome::Fired { .. }] => SchedulerFire::FiredOneRun,
            other => panic!("expected one fired run, got {other:?}"),
        },
        FireScheduleSlotOutcome::NotDueYet { .. } => SchedulerFire::FoundTheFireDone,
        other @ (FireScheduleSlotOutcome::NotFoundOrRemoved
        | FireScheduleSlotOutcome::Paused { .. }) => {
            panic!("expected a fire or a fire done, got {other:?}")
        }
    }
}

#[tokio::test]
async fn two_schedulers_that_fire_one_fire_time_of_a_graph_schedule_make_one_run_with_one_wake_up()
{
    let h = signals_fixture().await;
    let (schedule, next_fire_at) = graph_schedule(&h).await;
    let observer = h.db.connect().await;
    let due = next_fire_at - chrono::Duration::minutes(10);
    let changed = observer
        .execute(
            "UPDATE perennial.perennial_schedule_state SET next_fire_at = $2 WHERE schedule_name_id = $1",
            &[&schedule, &due],
        )
        .await
        .expect("make the schedule due");
    assert_eq!(changed, 1);
    let gate = Holder::connect(h.db.url()).await;
    gate.begin().await;
    let _locked = gate
        .query(
            "SELECT 1 FROM perennial.perennial_schedule_state WHERE schedule_name_id = $1 FOR UPDATE",
            &[&schedule],
        )
        .await;
    let (first, second, ()) = tokio::join!(
        fire_schedule_slot(&h.pool, StatementLog::Off, None, schedule, 1),
        fire_schedule_slot(&h.pool, StatementLog::Off, None, schedule, 1),
        async {
            let _head_waits = wait_until_blocked_by(&observer, gate.pid(), LockWait::Row).await;
            wait_until_lock_waiters(&observer, LockWait::Row, 2).await;
            gate.rollback().await;
        }
    );
    let mut fires = [scheduler_fire(first), scheduler_fire(second)];
    fires.sort_by_key(|fire| *fire == SchedulerFire::FoundTheFireDone);
    assert_eq!(
        fires,
        [SchedulerFire::FiredOneRun, SchedulerFire::FoundTheFireDone]
    );
    let runs = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE schedule_name_id = $1",
        &[&schedule],
    )
    .await;
    assert_eq!(runs, 1);
    let entries = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_wake_up_queue q \
         JOIN perennial.perennial_workflow_runs w ON w.id = q.workflow_run_id \
         WHERE w.schedule_name_id = $1",
        &[&schedule],
    )
    .await;
    assert_eq!(entries, 1, "one first wake-up, which builds the graph");
    h.teardown().await;
}

#[tokio::test]
async fn a_cancel_that_commits_before_the_first_wake_up_begins_leaves_the_graph_unbuilt_and_cancelled(
) {
    let mut h = signals_fixture().await;
    let built = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&built);
    h.register_builder(GRAPH, 1, move |_| {
        seen.store(true, Ordering::SeqCst);
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "a",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let begin_request = claim_the_wake_up(&h, run).await;
    let observer = h.db.connect().await;
    let begun = begin_while_a_cancel_commits(&h, run, &begin_request).await;
    assert_eq!(begun.run_state, WorkflowRunState::Ending);
    let _ended = execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    )
    .await
    .expect("the wake-up of the ending run");
    assert!(!built.load(Ordering::SeqCst), "the builder never runs");
    let end = h.read_run(run, None).await;
    assert_eq!(end.run.state, WorkflowRunState::Cancelled);
    let steps = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1",
        &[&run],
    )
    .await;
    assert_eq!(steps, 0, "nothing of the graph is written");
    h.teardown().await;
}

/// Holds a cancel of `run` in its transaction, begins the claimed wake-up
/// while the cancel holds the run, and commits the cancel once the begin
/// waits for it; returns the begun wake-up of the ending run.
async fn begin_while_a_cancel_commits(
    h: &GraphTestHarness,
    run: Uuid,
    begin_request: &BeginWakeUpRequest,
) -> perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp {
    let observer = h.db.connect().await;
    let cancel = WorkflowRunCommand {
        target: at(h, run),
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a race test".to_owned(),
        issuer: CommandIssuer::Operator,
        action: WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::IncludeRunning,
        },
    };
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let canceller = pid_in(&mut tx, deadline).await;
    let written = run_command_locked_in_tx(&mut tx, StatementLog::Off, &cancel, deadline)
        .await
        .expect("the cancel");
    assert!(
        matches!(written, CommandOutcome::Written(_)),
        "got {written:?}"
    );
    let (begun, ()) = tokio::join!(
        begin_wake_up(&h.pool, StatementLog::Off, begin_request),
        async {
            let _begin_waits = wait_until_blocked_by(&observer, canceller, LockWait::AnyLock).await;
            tx.commit(deadline).await.expect("commit the cancel");
        }
    );
    match begun.expect("the begin") {
        BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => begun,
        other @ (BeginWakeUpOutcome::EndedOwedE2 { .. }
        | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
        | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
        | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
        | BeginWakeUpOutcome::LostClaim
        | BeginWakeUpOutcome::RunAbsent
        | BeginWakeUpOutcome::Defect) => panic!("expected the begun ending run, got {other:?}"),
    }
}

/// Claims the first wake-up of `run` (before any command on it).
async fn claim_the_wake_up(h: &GraphTestHarness, run: Uuid) -> BeginWakeUpRequest {
    let claimed = claim_wake_ups(
        &h.pool,
        StatementLog::Off,
        &ClaimWakeUpsRequest {
            registration: registration_of(&h.pool, h.ids.worker_id).await,
            routes: h.all_wake_up_routes(),
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim")
    .claimed
    .into_iter()
    .next()
    .expect("the first wake-up is due");
    assert_eq!(claimed.workflow_run_id, run);
    BeginWakeUpRequest {
        workflow_run_id: claimed.workflow_run_id,
        retention_class_id: claimed.retention_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: claimed.claim_generation,
        served_version_ids: None,
        crash_limit: None,
    }
}

/// The most wake-ups that the drain of a cancelled graph run takes.
const DRAIN_WAKE_UPS: usize = 8;

/// An operator's cancel of `run` that ends its running steps too.
fn operator_cancel(h: &GraphTestHarness, run: Uuid) -> WorkflowRunCommand {
    WorkflowRunCommand {
        target: at(h, run),
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a race test".to_owned(),
        issuer: CommandIssuer::Operator,
        action: WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::IncludeRunning,
        },
    }
}

/// A graph of two task nodes: `a`, then `b` after it.
fn two_task_graph() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::task(
                2,
                "b",
                GraphTaskNodeSpec::new("t.b"),
                vec![GraphEdge::succeeded(1)],
            ),
        ],
        end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
    }
}

/// Runs the first wake-up of `run`, whose build waits for a gate on the
/// lock of a new shape after it holds the run row, and an operator's cancel
/// that waits for the build's run row; the gate opens once the cancel
/// waits. Returns the wake-up's and the cancel's answers.
async fn build_while_a_cancel_waits(
    h: &GraphTestHarness,
    run: Uuid,
) -> (
    Result<GraphWakeUpOutcome, perennial_core_store::broker::BrokerError>,
    Result<CommandAnswer, perennial_core_store::workflow_engine::lifecycle::CommandError>,
) {
    let begin_request = claim_the_wake_up(h, run).await;
    let begun = match begin_wake_up(&h.pool, StatementLog::Off, &begin_request)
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
    };
    let observer = h.db.connect().await;
    let gate = Holder::connect(h.db.url()).await;
    gate.begin().await;
    let _gate_locked = gate
        .query("SELECT pg_advisory_xact_lock($1, 0)", &[&LOCK_NS_SHAPE])
        .await;
    let cancel = operator_cancel(h, run);
    tokio::join!(
        execute_graph_wake_up(
            &h.pool,
            StatementLog::Off,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        ),
        async {
            let builder = wait_until_blocked_by(&observer, gate.pid(), LockWait::Advisory).await;
            let (answer, ()) = tokio::join!(
                run_workflow_run_command(&h.pool, StatementLog::Off, None, &cancel),
                async {
                    let _cancel_waits =
                        wait_until_blocked_by(&observer, builder, LockWait::Row).await;
                    gate.rollback().await;
                }
            );
            answer
        }
    )
}

#[tokio::test]
async fn a_cancel_that_waits_for_a_held_graph_build_ends_the_built_run_cancelled() {
    let mut h = signals_fixture().await;
    h.register_builder(GRAPH, 1, |_| Ok(two_task_graph()));
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let (built, cancelled) = build_while_a_cancel_waits(&h, run).await;
    let _built = built.expect("the build wake-up");
    assert!(
        matches!(cancelled, Ok(CommandAnswer::Applied { .. })),
        "the cancel applies to the built run: {cancelled:?}"
    );
    assert!(
        matches!(h.read_shape(run).await, GraphShapeReadOutcome::Found(_)),
        "the build committed its shape before the cancel"
    );
    let observer = h.db.connect().await;
    let steps = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1",
        &[&run],
    )
    .await;
    assert_eq!(steps, 2, "every node of the graph has its step");
    for _ in 0..DRAIN_WAKE_UPS {
        if h.pump_one_wake_up(None).await.is_none() {
            break;
        }
    }
    let end = h.read_run(run, None).await;
    assert_eq!(end.run.state, WorkflowRunState::Cancelled);
}
