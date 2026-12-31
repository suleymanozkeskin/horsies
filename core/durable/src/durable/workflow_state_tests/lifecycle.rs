//! Live PostgreSQL tests of the commands on a workflow run: the state rules, the follow-ups of the wake-up, the records and the refusals.

use crate::durable::wake_up::{
    begin_wake_up, record_wake_up_crash_or_quarantine, BeginWakeUpOutcome, BeginWakeUpRequest,
    WakeUpCrashRecordRequest, WakeUpFailureKind,
};
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::durable_test_support::lifecycle::{stop_at_the_crash_limit, CRASH_LIMIT};
use perennial_core_db::db::IsolationLevel;
use perennial_core_model::catalog::{
    ChildProcessExitKind, EndingTaskPolicy, PauseReason, QuarantineReason, SeatEndCode,
    WorkflowEventKind, WorkflowRunState, WorkflowStateChangeCause,
};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::wake_up_fence::WakeUpFence;
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::{mint_task_id_at, mint_workflow_id};
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::{
    decode_command_event_data, run_workflow_run_command, CommandAnswer, CommandError,
    CommandEventData, CommandIssuer, CommandRefusal, WorkflowRunCommand, WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::quarantine::{
    quarantine_run_in, CurrentQuarantine, QuarantineRequest, QuarantineWrite,
};
use perennial_core_store::workflow_engine::start::WorkflowStartDue;
use perennial_core_store::workflow_engine::unbegun_wake_up::{
    BegunWakeUp, StepsRecorded, WakeUpExitFacts, WakeUpReleaseOutcome,
};
use std::time::Duration;
use uuid::Uuid;

const STOP: EndingTaskPolicy = EndingTaskPolicy::IncludeRunning;

const FINISH: EndingTaskPolicy = EndingTaskPolicy::WaitingOrClaimedOnly;

fn one_task_graph() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "only",
            GraphTaskNodeSpec::new("t.a"),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

/// `wf.main`: a graph of one task step `t.a`; `wf.limited`: the same graph under
/// a WAIT run limit of one place.
async fn harness() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_run_limit(RunLimitDeclaration {
            name: "commands.wait".to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_workflow(
            WorkflowSpecConfig::graph("wf.limited").with_run_limit(RunLimitBinding {
                limit_name: "commands.wait".to_owned(),
                scope: RunLimitScope::WholeLimit,
            }),
        );
    let mut h = GraphTestHarness::new(cfg).await;
    h.on_task("t.a", |_| {
        TaskHandlerOutcome::ok_json(&serde_json::json!("done"))
    });
    for name in ["wf.main", "wf.limited"] {
        h.register_builder(name, 1, |_| Ok(one_task_graph()));
    }
    h
}

fn at(h: &GraphTestHarness, run: Uuid) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    }
}

fn command_with(
    h: &GraphTestHarness,
    run: Uuid,
    action: WorkflowRunCommandAction,
    command_id: Uuid,
    issuer: CommandIssuer,
) -> WorkflowRunCommand {
    WorkflowRunCommand {
        target: at(h, run),
        command_id,
        operator_reason: "lifecycle test".to_owned(),
        issuer,
        action,
    }
}

async fn run_command(
    h: &GraphTestHarness,
    command: &WorkflowRunCommand,
) -> Result<CommandAnswer, CommandError> {
    run_workflow_run_command(&h.pool, StatementLog::Off, None, command).await
}

/// Claims and begins the one due wake-up, which must be of `run`.
async fn begin_for(h: &GraphTestHarness, run: Uuid) -> BegunWakeUp {
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let entry = claim_wake_ups(&h.pool, StatementLog::Off, &request)
        .await
        .expect("claim")
        .claimed
        .into_iter()
        .next()
        .expect("a wake-up is due");
    assert_eq!(
        entry.workflow_run_id, run,
        "the due wake-up is of another run"
    );
    let begin = BeginWakeUpRequest {
        workflow_run_id: entry.workflow_run_id,
        retention_class_id: entry.retention_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: entry.claim_generation,
        served_version_ids: None,
        crash_limit: None,
    };
    match begin_wake_up(&h.pool, StatementLog::Off, &begin)
        .await
        .expect("begin")
    {
        BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => begun,
        other @ (BeginWakeUpOutcome::EndedOwedE2 { .. }
        | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
        | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
        | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
        | BeginWakeUpOutcome::LostClaim
        | BeginWakeUpOutcome::RunAbsent
        | BeginWakeUpOutcome::Defect) => panic!("unexpected begin {other:?}"),
    }
}

/// Quarantines `run` from its begun wake-up with `reason`.
pub(crate) async fn quarantine_by_wake_up(
    h: &GraphTestHarness,
    run: Uuid,
    reason: QuarantineReason,
) -> CurrentQuarantine {
    let begun = begin_for(h, run).await;
    let detail = perennial_core_store::test_support::quarantine_detail::sample_detail(reason);
    let request = QuarantineRequest {
        run: at(h, run),
        detail: &detail,
        fence: WakeUpFence {
            worker_id: begun.worker_id,
            claim_generation: begun.claim_generation,
        },
        steps_recorded:
            perennial_core_store::workflow_engine::unbegun_wake_up::StepsRecorded::Known(0),
    };
    let deadline = h.pool.caller_work_deadline();
    let mut conn = h
        .pool
        .checkout_before(perennial_core_db::db::CheckoutClass::Batch, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let written = quarantine_run_in(&mut tx, StatementLog::Off, &request, deadline)
        .await
        .expect("quarantine");
    tx.commit(deadline).await.expect("commit");
    match written {
        QuarantineWrite::Quarantined(current) => current,
        other @ (QuarantineWrite::AlreadyQuarantined(_)
        | QuarantineWrite::AlreadyEnded(_)
        | QuarantineWrite::StateKept(_)
        | QuarantineWrite::LostClaim
        | QuarantineWrite::RunAbsent) => panic!("expected Quarantined, got {other:?}"),
    }
}

const A_MONTH: Duration = Duration::from_secs(2_592_000);

/// Starts a run of `wf.limited`, which declares its WAIT limit of one place.
async fn start_limited(h: &GraphTestHarness) -> Uuid {
    start_limited_due(h, WorkflowStartDue::Immediate).await
}

async fn start_limited_due(h: &GraphTestHarness, due: WorkflowStartDue) -> Uuid {
    let mut item = perennial_core_store::workflow_engine::start::WorkflowStartItem::new(
        "wf.limited",
        Some(1),
        h.workflow_class_id,
        b"{}".to_vec(),
    );
    item.declared_run_limit = Some(
        perennial_core_store::history::enqueue::DeclaredRunLimitBinding::whole("commands.wait"),
    );
    item.due = due;
    let config =
        perennial_core_store::workflow_engine::start::PrepareWorkflowStartConfig::default();
    let prepared =
        perennial_core_store::workflow_engine::start::prepare_workflow_start(&item, &config)
            .expect("prepare");
    let started = perennial_core_store::workflow_engine::start_statement::start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        perennial_core_store::workflow_engine::start_statement::StartMode::Fresh,
    )
    .await
    .expect("start");
    match started.item {
        perennial_core_store::workflow_engine::start_statement::StartWorkflowItemOutcome::Started {
            workflow_run_id,
            ..
        } => workflow_run_id,
        other => panic!("expected Started, got {other:?}"),
    }
}

async fn count(h: &GraphTestHarness, sql: &str, run: Uuid) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client.query_one(sql, &[&run]).await.expect("count").get(0)
}

async fn last_event(
    h: &GraphTestHarness,
    run: Uuid,
) -> perennial_core_store::broker::workflow_reads::WorkflowRunEventRecord {
    h.read_events(run)
        .await
        .into_iter()
        .max_by_key(|e| e.seq)
        .expect("an event")
}

fn applied(answer: Result<CommandAnswer, CommandError>) -> chrono::DateTime<chrono::Utc> {
    match answer {
        Ok(CommandAnswer::Applied { applied_at }) => applied_at,
        other => panic!("expected Applied, got {other:?}"),
    }
}

fn refused(answer: Result<CommandAnswer, CommandError>) -> CommandRefusal {
    match answer {
        Err(CommandError::Refused(refusal)) => refusal,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

const ATTEMPT_STATE: &str =
    "SELECT state::int8 FROM perennial.perennial_attempt_queue WHERE workflow_run_id = $1";

const COMMAND_ROWS: &str =
    "SELECT count(*) FROM perennial.perennial_operator_commands WHERE subject_id = $1";

const QUARANTINE_ROWS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_quarantines WHERE workflow_run_id = $1";

#[tokio::test]
async fn a_pause_writes_its_typed_event_and_command_row_and_a_repeat_or_a_second_pause_writes_nothing(
) {
    let h = harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let pause = command_with(
        &h,
        run,
        WorkflowRunCommandAction::Pause,
        mint_workflow_id().unwrap(),
        CommandIssuer::Operator,
    );
    let applied_at = applied(run_command(&h, &pause).await);
    let paused = h.read_run(run, None).await.run;
    assert_eq!(
        (paused.state, paused.pause_reason),
        (WorkflowRunState::Paused, Some(PauseReason::Operator))
    );
    let event = last_event(&h, run).await;
    assert_eq!(event.kind, WorkflowEventKind::StateChange);
    assert_eq!(
        event.code,
        Some(WorkflowStateChangeCause::PausedByOperator.to_db_code())
    );
    assert_eq!(Some(event.seq), paused.pause_event_seq);
    assert_eq!(event.operator_reason.as_deref(), Some("lifecycle test"));
    let data =
        decode_command_event_data(event.data.as_deref().expect("data")).expect("command data");
    let expected = CommandEventData {
        command_id: pause.command_id,
        issuer: CommandIssuer::Operator,
    };
    assert_eq!(data, expected);
    assert_eq!(count(&h, COMMAND_ROWS, run).await, 1);
    assert_eq!(
        run_command(&h, &pause).await.expect("repeat"),
        CommandAnswer::AlreadyApplied { applied_at }
    );
    assert_eq!(
        h.command(run, WorkflowRunCommandAction::Pause)
            .await
            .expect("second pause"),
        CommandAnswer::AlreadyInTargetState {
            state: WorkflowRunState::Paused
        }
    );
    assert_eq!(count(&h, COMMAND_ROWS, run).await, 1);

    let packed = perennial_core_store::feed::support::assert_pending_events_known(h.db.url()).await;
    assert!(
        packed.iter().any(|event| matches!(
            event,
            perennial_core_store::feed::event::FeedEvent::WorkflowRun(
                perennial_core_store::feed::event::WorkflowRunEvent::StateChanged {
                    state: perennial_core_model::catalog::WorkflowRunStateCode::Paused,
                    command: Some(_),
                    ..
                }
            )
        )),
        "the pause event names the state after it: {packed:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_pause_follow_up_parks_a_waiting_step_and_the_resume_follow_up_restores_it() {
    let h = harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    assert_eq!(
        count(&h, ATTEMPT_STATE, run).await,
        1,
        "the step entry waits"
    );
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    while h.pump_one_wake_up(None).await.is_some() {}
    assert_eq!(
        count(&h, ATTEMPT_STATE, run).await,
        4,
        "the step entry is parked"
    );
    assert!(h.claim_and_begin_one_task().await.is_none());

    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let resumed = h.read_run(run, None).await.run;
    assert_eq!(
        (resumed.state, resumed.pause_reason),
        (WorkflowRunState::Active, None)
    );
    assert_eq!(
        last_event(&h, run).await.code,
        Some(WorkflowStateChangeCause::ResumedByOperator.to_db_code())
    );
    assert_eq!(
        h.command(run, WorkflowRunCommandAction::Resume)
            .await
            .expect("second resume"),
        CommandAnswer::AlreadyInTargetState {
            state: WorkflowRunState::Active
        }
    );
    let _ = h.drive_until_quiescent(None, 30).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

#[tokio::test]
async fn unblock_of_a_quarantined_run_restores_its_parked_step_and_refuses_a_stale_id_and_a_second_unblock(
) {
    let h = harness().await;
    // A built run whose waiting step entry is parked, as a begin parks it.
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    while h.pump_one_wake_up(None).await.is_some() {}
    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let q = quarantine_by_wake_up(&h, run, QuarantineReason::WorkflowCodeRaised).await;
    assert_eq!(
        count(&h, ATTEMPT_STATE, run).await,
        4,
        "parked while quarantined"
    );
    let stale = QuarantineId::from_event_seq(q.quarantine.event_seq() - 1);
    assert_eq!(
        refused(
            h.command(run, WorkflowRunCommandAction::Unblock { quarantine: stale })
                .await
        ),
        CommandRefusal::QuarantineNotCurrent {
            current: q.quarantine
        }
    );
    let unblock = WorkflowRunCommandAction::Unblock {
        quarantine: q.quarantine,
    };
    h.command_applies(run, unblock).await;
    let unblocked = h.read_run(run, None).await.run;
    assert_eq!(
        (
            unblocked.state,
            unblocked.quarantine_reason,
            unblocked.wake_up_crash_count
        ),
        (WorkflowRunState::Active, None, 0)
    );
    assert_eq!(count(&h, QUARANTINE_ROWS, run).await, 0);
    assert_eq!(
        last_event(&h, run).await.code,
        Some(WorkflowStateChangeCause::UnblockedByOperator.to_db_code())
    );
    assert_eq!(
        refused(h.command(run, unblock).await),
        CommandRefusal::NotQuarantined {
            state: WorkflowRunState::Active
        }
    );
    let _ = h.drive_until_quiescent(None, 30).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

#[tokio::test]
async fn unblock_returns_a_run_quarantined_while_paused_to_paused_and_one_quarantined_while_ending_to_ending(
) {
    let h = harness().await;
    let paused = h.start_graph("wf.main", 1, b"{}").await;
    h.command_applies(paused, WorkflowRunCommandAction::Pause)
        .await;
    let q6 = quarantine_by_wake_up(&h, paused, QuarantineReason::RecordUnreadable).await;
    assert_eq!(
        h.read_run(paused, None).await.run.state,
        WorkflowRunState::QuarantinedWhilePaused
    );
    let unblock6 = WorkflowRunCommandAction::Unblock {
        quarantine: q6.quarantine,
    };
    h.command_applies(paused, unblock6).await;
    let run6 = h.read_run(paused, None).await.run;
    assert_eq!(
        (run6.state, run6.pause_reason),
        (WorkflowRunState::Paused, Some(PauseReason::Operator))
    );
    assert_eq!(count(&h, QUARANTINE_ROWS, paused).await, 0);
    while h.pump_one_wake_up(None).await.is_some() {}

    let ending = h.start_graph("wf.main", 1, b"{}").await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: FINISH,
    };
    h.command_applies(ending, cancel).await;
    let q5 = quarantine_by_wake_up(&h, ending, QuarantineReason::WakeUpEndNotRecorded).await;
    let unblock5 = WorkflowRunCommandAction::Unblock {
        quarantine: q5.quarantine,
    };
    h.command_applies(ending, unblock5).await;
    let run5 = h.read_run(ending, None).await.run;
    assert_eq!(
        (run5.state, run5.intended_end, run5.ending_task_policy),
        (
            WorkflowRunState::Ending,
            Some(WorkflowRunState::Cancelled),
            Some(FINISH)
        )
    );
    let _ = h.drive_until_quiescent(None, 30).await;
    assert_eq!(
        h.read_run(ending, None).await.run.state,
        WorkflowRunState::Cancelled
    );
    h.teardown().await;
}

#[tokio::test]
async fn resume_of_a_run_quarantined_while_paused_keeps_its_quarantine_and_row_until_the_unblock() {
    let h = harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let q = quarantine_by_wake_up(&h, run, QuarantineReason::WakeUpCrashLimitReached).await;
    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let resumed = h.read_run(run, None).await.run;
    assert_eq!(
        (
            resumed.state,
            resumed.pause_reason,
            resumed.quarantine_event_seq
        ),
        (
            WorkflowRunState::Quarantined,
            None,
            Some(q.quarantine.event_seq())
        )
    );
    assert_eq!(count(&h, QUARANTINE_ROWS, run).await, 1);
    assert!(
        h.pump_one_wake_up(None).await.is_none(),
        "a quarantined run runs no wake-up"
    );
    h.command_applies(
        run,
        WorkflowRunCommandAction::Unblock {
            quarantine: q.quarantine,
        },
    )
    .await;
    let _ = h.drive_until_quiescent(None, 30).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

/// An end event of a run names the state after it.
async fn assert_an_end_event_names_its_state(h: &GraphTestHarness) {
    let events = perennial_core_store::feed::support::assert_pending_events_known(h.db.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            perennial_core_store::feed::event::FeedEvent::WorkflowRun(
                perennial_core_store::feed::event::WorkflowRunEvent::Ended { .. }
            )
        )),
        "an end event is the end of the run: {events:?}"
    );
}

#[tokio::test]
async fn fail_and_cancel_end_each_open_state_and_a_cancel_of_an_ending_keeps_its_intended_end() {
    let h = harness().await;
    // A quarantined run fails; quarantined again while ending, a cancel keeps the failed end.
    let failing = h.start_graph("wf.main", 1, b"{}").await;
    let q = quarantine_by_wake_up(&h, failing, QuarantineReason::GraphBuildRefused).await;
    let fail = WorkflowRunCommandAction::Fail {
        running_steps: FINISH,
    };
    h.command_applies(failing, fail).await;
    assert_eq!(count(&h, QUARANTINE_ROWS, failing).await, 0);
    assert_eq!(
        last_event(&h, failing).await.code,
        Some(WorkflowStateChangeCause::EndingByOperatorFail.to_db_code())
    );
    let q5 = quarantine_by_wake_up(&h, failing, QuarantineReason::RecordUnreadable).await;
    assert_ne!(q5.quarantine, q.quarantine);
    h.command_applies(
        failing,
        WorkflowRunCommandAction::Cancel {
            running_steps: STOP,
        },
    )
    .await;
    let run = h.read_run(failing, None).await.run;
    assert_eq!(
        (run.state, run.intended_end, run.ending_task_policy),
        (
            WorkflowRunState::Ending,
            Some(WorkflowRunState::Failed),
            Some(STOP)
        )
    );
    let _ = h.drive_until_quiescent(None, 30).await;
    assert_eq!(
        h.read_run(failing, None).await.run.state,
        WorkflowRunState::Failed
    );

    // Active, paused and quarantined while paused runs end cancelled.
    let active = h.start_graph("wf.main", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let paused = h.start_graph("wf.main", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    h.command_applies(paused, WorkflowRunCommandAction::Pause)
        .await;
    while h.pump_one_wake_up(None).await.is_some() {}
    let stopped = h.start_graph("wf.main", 1, b"{}").await;
    h.command_applies(stopped, WorkflowRunCommandAction::Pause)
        .await;
    let _q6 = quarantine_by_wake_up(&h, stopped, QuarantineReason::RecordUnreadable).await;
    for run in [active, paused, stopped] {
        h.command_applies(
            run,
            WorkflowRunCommandAction::Cancel {
                running_steps: STOP,
            },
        )
        .await;
        assert_eq!(
            last_event(&h, run).await.code,
            Some(WorkflowStateChangeCause::EndingByOperatorCancel.to_db_code())
        );
    }
    let _ = h.drive_until_quiescent(None, 30).await;
    for run in [active, paused, stopped] {
        assert_eq!(
            h.read_run(run, None).await.run.state,
            WorkflowRunState::Cancelled,
            "run {run}"
        );
        assert_eq!(count(&h, QUARANTINE_ROWS, run).await, 0);
    }
    assert_an_end_event_names_its_state(&h).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_cancel_widens_the_policy_of_an_ending_once_and_otherwise_finds_the_run_ending() {
    let h = harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let running = h.claim_and_begin_one_task().await.expect("the step runs");
    h.command_applies(
        run,
        WorkflowRunCommandAction::Cancel {
            running_steps: FINISH,
        },
    )
    .await;
    while h.pump_one_wake_up(None).await.is_some() {}
    assert_eq!(
        h.command(
            run,
            WorkflowRunCommandAction::Cancel {
                running_steps: FINISH
            }
        )
        .await
        .expect("same policy"),
        CommandAnswer::AlreadyInTargetState {
            state: WorkflowRunState::Ending
        }
    );
    h.command_applies(
        run,
        WorkflowRunCommandAction::Cancel {
            running_steps: STOP,
        },
    )
    .await;
    let event = last_event(&h, run).await;
    assert_eq!(
        (event.kind, event.code),
        (WorkflowEventKind::NoStateChangeCommand, Some(5))
    );
    assert_eq!(
        h.read_run(run, None).await.run.ending_task_policy,
        Some(STOP)
    );
    while h.pump_one_wake_up(None).await.is_some() {}
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let stop: (i16, Option<i16>) = client
        .query_one(
            "SELECT state, stop_cause FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&running.claimed.task_run_id],
        )
        .await
        .map(|row| (row.get(0), row.get(1)))
        .expect("entry");
    assert_eq!(
        stop,
        (5, Some(4)),
        "the widened policy requests the stop of the running step"
    );
    assert_eq!(
        h.command(
            run,
            WorkflowRunCommandAction::Cancel {
                running_steps: STOP
            }
        )
        .await
        .expect("widened"),
        CommandAnswer::AlreadyInTargetState {
            state: WorkflowRunState::Ending
        }
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_cancel_of_a_run_waiting_for_its_limit_place_takes_it_out_of_the_wait_line_and_ends_it() {
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: STOP,
    };
    ends_out_of_the_wait_line(cancel, WorkflowRunState::Cancelled).await;
}

#[tokio::test]
async fn a_fail_of_a_run_waiting_for_its_limit_place_takes_it_out_of_the_wait_line_and_ends_it() {
    let fail = WorkflowRunCommandAction::Fail {
        running_steps: STOP,
    };
    ends_out_of_the_wait_line(fail, WorkflowRunState::Failed).await;
}

/// `action` on the second run of a limit with one place ends it in `end` while
/// the first run still holds the place.
async fn ends_out_of_the_wait_line(action: WorkflowRunCommandAction, end: WorkflowRunState) {
    let h = harness().await;
    let holder = start_limited(&h).await;
    let waiter = start_limited(&h).await;
    let waiters =
        "SELECT count(*) FROM perennial.perennial_run_limit_waiters WHERE subject_id = $1";
    assert_eq!(
        count(&h, waiters, waiter).await,
        1,
        "the second run waits for the place"
    );
    h.command_applies(waiter, action).await;
    assert_eq!(count(&h, waiters, waiter).await, 0);
    let entry =
        "SELECT state::int8 FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1";
    assert_eq!(
        count(&h, entry, waiter).await,
        1,
        "the entry left the wait line and is due"
    );
    let _ = h.drive_until_quiescent(None, 30).await;
    assert_eq!(h.read_run(waiter, None).await.run.state, end);
    assert_eq!(
        h.read_run(holder, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

/// A delayed run of a limited workflow arrives at its limit when it is due. A
/// command that ends it does not wait for that time.
#[tokio::test]
async fn a_cancel_and_a_fail_of_a_delayed_limited_run_end_it_before_it_is_due() {
    let h = harness().await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: STOP,
    };
    let fail = WorkflowRunCommandAction::Fail {
        running_steps: STOP,
    };
    let entry =
        "SELECT state::int8 FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1";
    for (action, end) in [
        (cancel, WorkflowRunState::Cancelled),
        (fail, WorkflowRunState::Failed),
    ] {
        let run = start_limited_due(&h, WorkflowStartDue::AfterDelay(A_MONTH)).await;
        assert_eq!(count(&h, entry, run).await, 7, "the run arrives when due");
        h.command_applies(run, action).await;
        assert_eq!(count(&h, entry, run).await, 1, "the entry is claimable");
        let _ = h.drive_until_quiescent(None, 30).await;
        assert_eq!(h.read_run(run, None).await.run.state, end);
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_command_from_a_run_takes_the_run_cause_and_a_run_cannot_command_itself() {
    let h = harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let task_run_id = mint_task_id_at(chrono::Utc::now().timestamp_millis()).unwrap();
    let by_task = command_with(
        &h,
        run,
        WorkflowRunCommandAction::Pause,
        mint_workflow_id().unwrap(),
        CommandIssuer::TaskRun { task_run_id },
    );
    let _applied_at = applied(run_command(&h, &by_task).await);
    let paused = h.read_run(run, None).await.run;
    assert_eq!(paused.pause_reason, Some(PauseReason::Run));
    let event = last_event(&h, run).await;
    assert_eq!(
        event.code,
        Some(WorkflowStateChangeCause::PausedByRun.to_db_code())
    );
    assert_eq!(
        decode_command_event_data(event.data.as_deref().expect("data"))
            .expect("data")
            .issuer,
        CommandIssuer::TaskRun { task_run_id }
    );
    let issuer_of_row = "SELECT count(*) FROM perennial.perennial_operator_commands WHERE subject_id = $1 AND issued_by_run_id IS NOT NULL AND issued_by_step_seq IS NULL";
    assert_eq!(count(&h, issuer_of_row, run).await, 1);

    let other_run = mint_workflow_id().unwrap();
    let recorded = CommandIssuer::DurableRun {
        workflow_run_id: other_run,
        step_seq: 4,
    };
    let cancel = command_with(
        &h,
        run,
        WorkflowRunCommandAction::Cancel {
            running_steps: STOP,
        },
        Uuid::from_u128(other_run.as_u128() ^ 1),
        recorded,
    );
    let _applied_at = applied(run_command(&h, &cancel).await);
    assert_eq!(
        last_event(&h, run).await.code,
        Some(WorkflowStateChangeCause::EndingByRunCancel.to_db_code())
    );

    let own = command_with(
        &h,
        run,
        WorkflowRunCommandAction::Pause,
        mint_workflow_id().unwrap(),
        CommandIssuer::DurableRun {
            workflow_run_id: run,
            step_seq: 2,
        },
    );
    assert_eq!(
        refused(run_command(&h, &own).await),
        CommandRefusal::CommandOnOwnRun
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_repeat_whose_row_the_sweep_may_have_deleted_answers_that_the_record_is_lost() {
    let h = harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let _marked = client
        .execute(
            "UPDATE perennial.perennial_sweep_marks SET deleted_below = now() - interval '1 hour' WHERE record_kind = 2",
            &[],
        )
        .await
        .expect("mark");
    let day_ago = chrono::Utc::now().timestamp_millis() - 86_400_000;
    let old = command_with(
        &h,
        run,
        WorkflowRunCommandAction::Pause,
        mint_task_id_at(day_ago).unwrap(),
        CommandIssuer::Operator,
    );
    assert!(matches!(
        refused(run_command(&h, &old).await),
        CommandRefusal::RequestRecordLostToRetention { .. }
    ));
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Active,
        "nothing was written"
    );
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    h.teardown().await;
}

#[tokio::test]
async fn two_commands_at_once_serialize_on_the_run_row_and_one_applies() {
    let h = harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let (first, second) = tokio::join!(
        h.command(run, WorkflowRunCommandAction::Pause),
        h.command(run, WorkflowRunCommandAction::Pause)
    );
    let answers = [first.expect("first"), second.expect("second")];
    let applied_count = answers
        .iter()
        .filter(|a| matches!(a, CommandAnswer::Applied { .. }))
        .count();
    let in_target = answers
        .iter()
        .filter(|a| {
            **a == CommandAnswer::AlreadyInTargetState {
                state: WorkflowRunState::Paused,
            }
        })
        .count();
    assert_eq!((applied_count, in_target), (1, 1));
    assert_eq!(count(&h, COMMAND_ROWS, run).await, 1);
    h.teardown().await;
}

#[tokio::test]
async fn a_command_on_an_absent_run_answers_its_absence() {
    let h = harness().await;
    let absent = mint_workflow_id().unwrap();
    assert!(matches!(
        h.command(absent, WorkflowRunCommandAction::Pause).await,
        Err(CommandError::Absent(_))
    ));
    h.teardown().await;
}

const CRASH_COUNT: &str =
    "SELECT wake_up_crash_count::int8 FROM perennial.perennial_workflow_runs WHERE id = $1";

#[tokio::test]
async fn a_cancel_or_a_fail_of_a_run_stopped_at_the_crash_limit_sets_the_crash_count_to_0_and_its_ending_runs_to_the_end(
) {
    let h = harness().await;
    let cases = [
        (
            WorkflowRunCommandAction::Cancel {
                running_steps: STOP,
            },
            WorkflowRunState::Cancelled,
        ),
        (
            WorkflowRunCommandAction::Fail {
                running_steps: STOP,
            },
            WorkflowRunState::Failed,
        ),
    ];
    for (action, end) in cases {
        let run = h.start_graph("wf.main", 1, b"{}").await;
        stop_at_the_crash_limit(&h, run).await;
        assert_eq!(
            h.read_run(run, None).await.run.state,
            WorkflowRunState::Quarantined
        );
        h.command_applies(run, action).await;
        assert_eq!(count(&h, CRASH_COUNT, run).await, 0, "{action:?}");
        let (woken, _) = h
            .pump_one_wake_up_under(None, Some(CRASH_LIMIT))
            .await
            .expect("the ending wake-up");
        assert_eq!(woken, run);
        assert_eq!(h.read_run(run, None).await.run.state, end, "{action:?}");
    }

    // Stopped at the crash limit while ending: a cancel returns the run to its
    // ending, which runs under the limit and ends the run.
    let run = h.start_graph("wf.main", 1, b"{}").await;
    h.command_applies(
        run,
        WorkflowRunCommandAction::Cancel {
            running_steps: FINISH,
        },
    )
    .await;
    stop_at_the_crash_limit(&h, run).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::QuarantinedWhileEnding
    );
    h.command_applies(
        run,
        WorkflowRunCommandAction::Cancel {
            running_steps: STOP,
        },
    )
    .await;
    assert_eq!(count(&h, CRASH_COUNT, run).await, 0);
    let _ending = h
        .pump_one_wake_up_under(None, Some(CRASH_LIMIT))
        .await
        .expect("the ending wake-up");
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Cancelled
    );
    h.teardown().await;
}

/// Records that the worker killed the child process of `begun` as stuck, under a
/// crash limit of one wake-up.
async fn killed_as_stuck(h: &GraphTestHarness, begun: &BegunWakeUp) -> WakeUpReleaseOutcome {
    let killed = WakeUpExitFacts::new(ChildProcessExitKind::OsSignal, Some(9))
        .expect("an exit by a signal carries its number");
    let request = WakeUpCrashRecordRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        crash_limit: 1,
        failure: WakeUpFailureKind::BlamedCrash {
            ended_how: SeatEndCode::StuckChildKilled,
            exit: Some(killed),
            steps_recorded: StepsRecorded::CountFromJournal,
            next_due_at: None,
            next_route_id: None,
        },
    };
    record_wake_up_crash_or_quarantine(&h.pool, StatementLog::Off, &request)
        .await
        .expect("record the crash")
}

/// The code of a run does not stop at its cancel, and the worker kills the child
/// process. That wake-up began before the ending, so its crash does not stop the
/// ending, also under a crash limit of one. A crash of a wake-up of the ending
/// itself counts.
#[tokio::test]
async fn a_crash_of_the_wake_up_that_a_cancel_met_does_not_stop_the_ending() {
    let h = harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let met_by_the_cancel = begin_for(&h, run).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: STOP,
    };
    h.command_applies(run, cancel).await;

    assert_eq!(
        killed_as_stuck(&h, &met_by_the_cancel).await,
        WakeUpReleaseOutcome::Released
    );
    assert_eq!(count(&h, CRASH_COUNT, run).await, 0);

    let of_the_ending = begin_for(&h, run).await;
    assert_eq!(
        killed_as_stuck(&h, &of_the_ending).await,
        WakeUpReleaseOutcome::Quarantined
    );
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::QuarantinedWhileEnding
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_fail_ends_an_active_a_paused_and_a_quarantined_while_paused_run_with_the_fail_cause_as_its_stored_error(
) {
    let h = harness().await;
    let active = h.start_graph("wf.main", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let paused = h.start_graph("wf.main", 1, b"{}").await;
    h.command_applies(paused, WorkflowRunCommandAction::Pause)
        .await;
    while h.pump_one_wake_up(None).await.is_some() {}
    let stopped = h.start_graph("wf.main", 1, b"{}").await;
    h.command_applies(stopped, WorkflowRunCommandAction::Pause)
        .await;
    let _q = quarantine_by_wake_up(&h, stopped, QuarantineReason::RecordUnreadable).await;
    assert_eq!(
        h.read_run(stopped, None).await.run.state,
        WorkflowRunState::QuarantinedWhilePaused
    );
    for run in [active, paused, stopped] {
        h.command_applies(
            run,
            WorkflowRunCommandAction::Fail {
                running_steps: STOP,
            },
        )
        .await;
        assert_eq!(
            last_event(&h, run).await.code,
            Some(WorkflowStateChangeCause::EndingByOperatorFail.to_db_code())
        );
    }
    let _ = h.drive_until_quiescent(None, 30).await;
    for run in [active, paused, stopped] {
        let ended = h.read_run(run, None).await;
        assert_eq!(ended.run.state, WorkflowRunState::Failed, "run {run}");
        let failure = ended.failure.expect("the stored error of the fail");
        assert_eq!(failure.code, "FAILED_BY_OPERATOR");
        assert_eq!(failure.message.as_deref(), Some("operator test"));
        assert_eq!(count(&h, QUARANTINE_ROWS, run).await, 0);
    }
    h.teardown().await;
}

const PLACE_HOLDER: &str =
    "SELECT count(*) FROM perennial.perennial_run_limit_places WHERE holder_id = $1";

const LIMIT_WAITERS: &str =
    "SELECT count(*) FROM perennial.perennial_run_limit_waiters WHERE subject_id = $1";

#[tokio::test]
async fn a_paused_or_quarantined_limited_run_keeps_its_place_and_the_waiting_run_takes_it_at_its_end(
) {
    let h = harness().await;
    let holder = start_limited(&h).await;
    let waiter = start_limited(&h).await;
    assert_eq!(count(&h, PLACE_HOLDER, holder).await, 1);
    assert_eq!(count(&h, LIMIT_WAITERS, waiter).await, 1);

    h.command_applies(holder, WorkflowRunCommandAction::Pause)
        .await;
    while h.pump_one_wake_up(None).await.is_some() {}
    assert_eq!(count(&h, PLACE_HOLDER, holder).await, 1, "paused: kept");
    assert_eq!(count(&h, LIMIT_WAITERS, waiter).await, 1);

    h.command_applies(holder, WorkflowRunCommandAction::Resume)
        .await;
    let _q = quarantine_by_wake_up(&h, holder, QuarantineReason::GraphBuildRefused).await;
    assert_eq!(
        count(&h, PLACE_HOLDER, holder).await,
        1,
        "quarantined: kept"
    );
    assert_eq!(count(&h, LIMIT_WAITERS, waiter).await, 1);

    h.command_applies(
        holder,
        WorkflowRunCommandAction::Cancel {
            running_steps: STOP,
        },
    )
    .await;
    let _ = h.drive_until_quiescent(None, 30).await;
    assert_eq!(
        h.read_run(holder, None).await.run.state,
        WorkflowRunState::Cancelled
    );
    assert_eq!(count(&h, PLACE_HOLDER, holder).await, 0);
    assert_eq!(count(&h, LIMIT_WAITERS, waiter).await, 0);
    assert_eq!(
        h.read_run(waiter, None).await.run.state,
        WorkflowRunState::Completed,
        "the waiting run took the place and ran"
    );
    h.teardown().await;
}

/// The end of `run` as the feed holds it, read back through the feed decoder:
/// the end kind and its cause. Exactly one end event of the run is expected.
async fn end_in_the_feed(
    h: &GraphTestHarness,
    run: Uuid,
) -> (
    perennial_core_model::catalog::RunEndKind,
    perennial_core_store::feed::event::WorkflowRunEndCause,
) {
    use perennial_core_store::feed::event::{FeedEvent, WorkflowRunEvent};
    let events = perennial_core_store::feed::support::assert_pending_events_known(h.db.url()).await;
    let ends: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            FeedEvent::WorkflowRun(WorkflowRunEvent::Ended {
                run: ended,
                end,
                cause,
                ..
            }) if *ended == run => Some((*end, cause.clone())),
            FeedEvent::WorkflowRun(_)
            | FeedEvent::TaskRun(_)
            | FeedEvent::ChildProcessIncident(_)
            | FeedEvent::ScheduleFireRefused(_)
            | FeedEvent::TaskPlacementChanged(_)
            | FeedEvent::HeldCallRefused(_) => None,
        })
        .collect();
    assert_eq!(ends.len(), 1, "one end event of the run: {events:?}");
    ends[0].clone()
}

/// The `ending_cause` that the row of `run` stores.
async fn stored_ending_cause_of(h: &GraphTestHarness, run: Uuid) -> Option<i16> {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT ending_cause FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the ending cause")
        .get(0)
}

/// The codes of the state change events of `run`, in the order of the events.
async fn state_change_codes_of(h: &GraphTestHarness, run: Uuid) -> Vec<i16> {
    let mut events = h.read_events(run).await;
    events.sort_by_key(|event| event.seq);
    events
        .into_iter()
        .filter(|event| event.kind == WorkflowEventKind::StateChange)
        .filter_map(|event| event.code)
        .collect()
}

/// A cancel command that `issuer` gives with the policy `STOP`.
fn cancel_by(h: &GraphTestHarness, run: Uuid, issuer: CommandIssuer) -> WorkflowRunCommand {
    command_with(
        h,
        run,
        WorkflowRunCommandAction::Cancel {
            running_steps: STOP,
        },
        mint_workflow_id().unwrap(),
        issuer,
    )
}

/// A run that `entering` sent to ending, then quarantined while ending, and
/// that the cancel of `canceller` lifted: the codes of its state change
/// events, the `ending_cause` of its row after the lift, and the end of the
/// run with its end event as the feed decoder reads it.
async fn lift_the_quarantine_of_an_ending_run(
    h: &GraphTestHarness,
    entering: WorkflowRunCommandAction,
    canceller: CommandIssuer,
) -> (
    Vec<i16>,
    Option<i16>,
    WorkflowRunState,
    (
        perennial_core_model::catalog::RunEndKind,
        perennial_core_store::feed::event::WorkflowRunEndCause,
    ),
) {
    let run = h.start_graph("wf.main", 1, b"{}").await;
    h.command_applies(run, entering).await;
    let _q = quarantine_by_wake_up(h, run, QuarantineReason::WakeUpEndNotRecorded).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::QuarantinedWhileEnding
    );
    let entered_with = stored_ending_cause_of(h, run).await;
    let _applied_at = applied(run_command(h, &cancel_by(h, run, canceller)).await);
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Ending
    );
    let after_the_lift = stored_ending_cause_of(h, run).await;
    assert_eq!(
        after_the_lift, entered_with,
        "the lift of the quarantine leaves the cause that entered the ending"
    );
    let _ = h.drive_until_quiescent(None, 30).await;
    let state = h.read_run(run, None).await.run.state;
    let end = end_in_the_feed(h, run).await;
    (
        state_change_codes_of(h, run).await,
        after_the_lift,
        state,
        end,
    )
}

fn by_a_run() -> CommandIssuer {
    CommandIssuer::DurableRun {
        workflow_run_id: mint_workflow_id().unwrap(),
        step_seq: 4,
    }
}

#[tokio::test]
async fn an_operator_cancel_of_a_failing_run_quarantined_while_ending_lifts_the_quarantine_and_the_run_ends_failed_with_the_fail_cause(
) {
    use perennial_core_model::catalog::{RunEndKind, WorkflowFailureCause};
    use perennial_core_store::feed::event::WorkflowRunEndCause;
    let h = harness().await;
    let (codes, row_cause, state, end) = lift_the_quarantine_of_an_ending_run(
        &h,
        WorkflowRunCommandAction::Fail {
            running_steps: FINISH,
        },
        CommandIssuer::Operator,
    )
    .await;
    let fail = WorkflowStateChangeCause::EndingByOperatorFail.to_db_code();
    let lifted = WorkflowStateChangeCause::QuarantineLiftedByOperatorCancel.to_db_code();
    assert_eq!(lifted, 24);
    assert_eq!(&codes[..2], [fail, lifted]);
    assert_eq!(codes.iter().filter(|code| **code == lifted).count(), 1);
    assert_eq!(row_cause, Some(fail));
    assert_eq!(state, WorkflowRunState::Failed);
    assert_eq!(
        end,
        (
            RunEndKind::Failed,
            WorkflowRunEndCause::WorkflowFailure(WorkflowFailureCause::FailedByOperator)
        )
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_run_cancel_of_a_failing_run_quarantined_while_ending_lifts_the_quarantine_with_the_run_cause_and_the_run_ends_failed_with_the_fail_cause(
) {
    use perennial_core_model::catalog::{RunEndKind, WorkflowFailureCause};
    use perennial_core_store::feed::event::WorkflowRunEndCause;
    let h = harness().await;
    let (codes, row_cause, state, end) = lift_the_quarantine_of_an_ending_run(
        &h,
        WorkflowRunCommandAction::Fail {
            running_steps: FINISH,
        },
        by_a_run(),
    )
    .await;
    let fail = WorkflowStateChangeCause::EndingByOperatorFail.to_db_code();
    let lifted = WorkflowStateChangeCause::QuarantineLiftedByRunCancel.to_db_code();
    assert_eq!(lifted, 25);
    assert_eq!(&codes[..2], [fail, lifted]);
    assert_eq!(row_cause, Some(fail));
    assert_eq!(state, WorkflowRunState::Failed);
    assert_eq!(
        end,
        (
            RunEndKind::Failed,
            WorkflowRunEndCause::WorkflowFailure(WorkflowFailureCause::FailedByOperator)
        )
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_cancel_of_a_cancelling_run_quarantined_while_ending_keeps_the_cause_that_entered_its_ending(
) {
    use perennial_core_model::catalog::{CancelCause, RunEndKind};
    use perennial_core_store::feed::event::WorkflowRunEndCause;
    let h = harness().await;
    let (codes, row_cause, state, end) = lift_the_quarantine_of_an_ending_run(
        &h,
        WorkflowRunCommandAction::Cancel {
            running_steps: FINISH,
        },
        CommandIssuer::Operator,
    )
    .await;
    let cancel = WorkflowStateChangeCause::EndingByOperatorCancel.to_db_code();
    let lifted = WorkflowStateChangeCause::QuarantineLiftedByOperatorCancel.to_db_code();
    assert_eq!(&codes[..2], [cancel, lifted]);
    assert_eq!(row_cause, Some(cancel));
    assert_eq!(state, WorkflowRunState::Cancelled);
    assert_eq!(
        end,
        (
            RunEndKind::Cancelled,
            WorkflowRunEndCause::Cancel(CancelCause::CancelledByOperator)
        )
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_cancel_by_a_run_of_a_run_that_an_operator_cancel_sent_to_ending_ends_it_with_the_operator_cause(
) {
    use perennial_core_model::catalog::{CancelCause, RunEndKind};
    use perennial_core_store::feed::event::WorkflowRunEndCause;
    let h = harness().await;
    let (codes, row_cause, state, end) = lift_the_quarantine_of_an_ending_run(
        &h,
        WorkflowRunCommandAction::Cancel {
            running_steps: FINISH,
        },
        by_a_run(),
    )
    .await;
    let cancel = WorkflowStateChangeCause::EndingByOperatorCancel.to_db_code();
    let lifted = WorkflowStateChangeCause::QuarantineLiftedByRunCancel.to_db_code();
    assert_eq!(&codes[..2], [cancel, lifted]);
    assert_eq!(row_cause, Some(cancel));
    assert_eq!(state, WorkflowRunState::Cancelled);
    assert_eq!(
        end,
        (
            RunEndKind::Cancelled,
            WorkflowRunEndCause::Cancel(CancelCause::CancelledByOperator)
        )
    );
    h.teardown().await;
}
