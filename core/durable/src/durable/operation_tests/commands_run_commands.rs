//! Tests of the run commands: each refusal code of each command, the repeat
//! of a command after a lost reply, and the `attempt.app` forms.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_operations::operations::reads::{ExpectedDefinition, ExpectedForm};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome,
};
use perennial_core_db::db::{CancelRequestOutcome, StatementFailure, UnknownOutcomeCause};
use perennial_core_model::catalog::{
    DeployCode, EndingTaskPolicy, RetryCondition, RunEndKind, TransientCode, WorkflowRunState,
    WorkflowRunStateCode,
};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::lifecycle::{AttemptFence, AttemptQueueState};
use perennial_core_model::core::value_codec::ValueCodecError;
use perennial_core_model::refusal::{
    CurrentQuarantine, PerennialDefect, RefusalCode, RefusalKind, RunStateCode,
};
use perennial_core_model::refusal::{Failure, RunId, SubjectTarget, TaskRunId, WorkflowRunId};
use perennial_core_operations::client_calls::refusal_of::RefusalOf;
use perennial_core_operations::operations::commands::run_commands::convert::{
    absence_failure, cancel_outcome, CancelDone, OnRun,
};
use perennial_core_operations::operations::commands::run_commands::workflow::{
    CancelWorkflowRun, FailWorkflowRun, MoveWorkflowToVersion, PauseWorkflowRun,
    RequestWorkflowEnd, ResumeWorkflowRun, UnblockWorkflowRun,
};
use perennial_core_operations::operations::commands::run_commands::{
    workflow, CancelTaskRun, NoWait, WorkflowCommandFacts,
};
use perennial_core_operations::operations::commands::test_kit::{
    app_on, refusal_of, repeat_failure, run_first, run_from, run_repeat, run_under, seam_of,
    sweep_operator_commands, LostReplyHooks,
};
use perennial_core_operations::operations::commands::types::EndWindow;
use perennial_core_operations::operations::commands::types::{
    CommandEffect, CommandId, OperatorReason,
};
use perennial_core_operations::operations::operation::CoreOperation;
use perennial_core_operations::operations::{CallName, CallOrigin};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::task_run_cancel::CancelScope;
use perennial_core_store::broker::task_run_cancel::{CancelTaskRunError, CancelTaskRunOutcome};
use perennial_core_store::broker::wire_forms::commands_types::VersionNumber;
use perennial_core_store::broker::workflow_reads::WorkflowAbsenceReason;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::identity::uuid7::{mint_task_id, mint_workflow_id};
use perennial_core_store::history::reads::TaskAbsenceReason;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::workflow_engine::lifecycle::{CommandError, CommandRefusal};
use perennial_core_store::workflow_engine::signals::{
    EndRequestAnswer, EndRequestError, EndRequestRefusal, SignalRefusal, SignalSendError,
};

const REASON: &str = "a test command";

fn reason() -> OperatorReason {
    OperatorReason::new(REASON.to_owned()).expect("a short reason")
}

fn new_command() -> CommandId {
    CommandId::mint().expect("the clock is in range")
}

fn facts(run: Uuid) -> WorkflowCommandFacts {
    WorkflowCommandFacts {
        run: WorkflowRunId::new(run),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        command_id: new_command(),
        reason: reason(),
    }
}

fn cancel_task(run: Uuid, scope: CancelScope) -> CancelTaskRun {
    CancelTaskRun {
        run: TaskRunId::new(run),
        expected: ExpectedDefinition::Any,
        scope,
        command_id: new_command(),
        reason: reason(),
    }
}

async fn send_plain(fx: &TaskSendFixture, tag: &str) -> Uuid {
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, tag.as_bytes().to_vec());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepared");
    match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("sent")
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

/// Moves the entry of `task_run_id` to `state` (2 claimed, 3 begun) and
/// returns its claim generation.
async fn claim_entry(fx: &TaskSendFixture, task_run_id: Uuid, state: i16) -> i64 {
    sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = $3, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), \
             begun_at = CASE WHEN $3 = 3 THEN perennial.perennial_now() ELSE NULL END, \
             lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fx.ids.worker_id)
    .bind(state)
    .fetch_one(&fx.pool)
    .await
    .expect("the entry is claimed")
}

async fn workflow_harness() -> GraphTestHarness {
    let mut h = GraphTestHarness::new(HarnessConfig::default()).await;
    h.on_task("t.a", |_| {
        TaskHandlerOutcome::ok_json(&serde_json::json!("done"))
    });
    h.register_builder("wf.main", 1, |_| Ok(one_task_graph()));
    h
}

fn one_task_graph() -> perennial_core_store::workflow_engine::graph_runtime::GraphBlueprint {
    use perennial_core_store::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
    };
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

/// The run ids of an `OutcomeUnknowable` failure.
fn unknowable_ids(failure: Failure) -> Vec<RunId> {
    let RefusalKind::OutcomeUnknowable { run_ids } = failure_kind(failure) else {
        panic!("expected OutcomeUnknowable")
    };
    run_ids.ids().to_vec()
}

// ---- cancel of a task run ----

#[tokio::test]
async fn a_cancel_of_a_waiting_task_run_applies_and_its_repeat_answers_the_stored_answer() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let run = send_plain(&fx, "waiting").await;
    let op = cancel_task(run, CancelScope::StopIfRunning);
    let first = run_first(&on, op.clone())
        .await
        .expect("the cancel applies");
    assert_eq!(first.effect(), CommandEffect::Applied);
    let repeated = run_repeat(&on, op).await.expect("the repeat answers");
    assert_eq!(repeated.effect(), CommandEffect::AlreadyApplied);
    assert_eq!(repeated.applied_at(), first.applied_at());
}

/// A cancel of an id that names no run is refused with the reason of the
/// absence, and names the run. A young id is in an open id window: a
/// transaction of a caller may still commit its run. Once the id ranges that
/// cover it are closed, the run is not found.
#[tokio::test]
async fn a_cancel_of_an_absent_task_run_is_refused_with_the_reason_of_its_absence_and_names_the_run(
) {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let absent = mint_task_id().expect("an id");
    let open = refusal_of(run_first(&on, cancel_task(absent, CancelScope::StopIfRunning)).await);
    assert_eq!(open.kind, RefusalKind::RunNotFoundMayStillCommit);
    assert_eq!(open.subject.call, CallName::CancelRun);
    assert_eq!(
        open.subject.target,
        SubjectTarget::Run(RunId::Task(TaskRunId::new(absent)))
    );
    let closed = sql::query(
        "UPDATE perennial.perennial_partition_ranges SET state = 2, closed_at = now() \
         WHERE lower_id <= $1 AND upper_id > $1",
    )
    .bind(absent)
    .execute(&fx.pool)
    .await
    .expect("the id ranges close")
    .rows_affected();
    assert!(closed > 0, "no id range covers {absent}");
    let not_found =
        refusal_of(run_first(&on, cancel_task(absent, CancelScope::StopIfRunning)).await);
    assert_eq!(not_found.kind, RefusalKind::RunNotFound);
    assert_eq!(
        not_found.subject.target,
        SubjectTarget::Run(RunId::Task(TaskRunId::new(absent)))
    );
}

#[tokio::test]
async fn a_cancel_of_an_ended_task_run_is_refused_with_run_already_ended() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let run = send_plain(&fx, "ended").await;
    run_first(&on, cancel_task(run, CancelScope::StopIfRunning))
        .await
        .expect("the first cancel applies");
    let refusal = refusal_of(run_first(&on, cancel_task(run, CancelScope::StopIfRunning)).await);
    assert!(matches!(
        refusal.kind,
        RefusalKind::RunAlreadyEnded {
            end: RunEndKind::Cancelled,
            ..
        }
    ));
}

#[tokio::test]
async fn a_cancel_of_a_running_task_run_with_the_scope_only_if_not_running_is_refused() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let run = send_plain(&fx, "running").await;
    claim_entry(&fx, run, 3).await;
    let refusal = refusal_of(run_first(&on, cancel_task(run, CancelScope::OnlyIfNotRunning)).await);
    assert_eq!(refusal.kind, RefusalKind::CancelRefusedTaskRunning);
}

/// Drops the `perennial_task_run_ends` leaf partition of `run` in `class_id`
/// and returns its relation name.
async fn drop_task_run_ends_leaf(fx: &TaskSendFixture, run: Uuid, class_id: i16) -> String {
    let lower_id: Uuid = sql::query_scalar(
        "SELECT lower_id FROM perennial.perennial_partition_ranges \
         WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
    )
    .bind(class_id)
    .bind(run)
    .fetch_one(&fx.pool)
    .await
    .expect("the range of the task run exists");
    let lower_date = perennial_core_store::history::periods::uuid_utc_date(lower_id)
        .expect("the range lower date");
    let ends_leaf = perennial_core_store::history::ddl::runtime_names::period_leaf_name(
        "perennial_task_run_ends",
        class_id,
        lower_date,
    )
    .expect("the end leaf name");
    sql::raw_sql(&format!("DROP TABLE perennial.{}", ends_leaf.as_str()))
        .execute(&fx.pool)
        .await
        .expect("drop the task run ends leaf");
    ends_leaf.as_str().to_owned()
}

/// When a waiting task run belongs to an earlier open window whose
/// `perennial_task_run_ends` leaf is dropped outside retention, partition
/// maintenance does not recreate that leaf. Cancelling the run must answer
/// `DATABASE_PARTITION_MISSING` (retry `AFTER_DEPLOYMENT_CHANGE`), not
/// `ID_RANGE_NOT_OPEN` (retry `LATER`).
#[tokio::test]
async fn a_cancel_of_a_waiting_task_run_in_an_earlier_window_with_a_lost_end_leaf_does_not_answer_try_later(
) {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let run = send_plain(&fx, "earlier-window-lost-leaf").await;

    // Move database time past the run's 1-day window so the window is earlier
    // than today while its range stays open for the waiting run.
    let _now = fx.advance_clock(Duration::from_secs(2 * 86_400)).await;
    let leaf_name = drop_task_run_ends_leaf(&fx, run, fx.period_14d_class).await;

    // A normal maintenance pass covers today and ahead, not the earlier window.
    fx.ensure_coverage_now().await;
    let recreated: bool = sql::query_scalar("SELECT to_regclass('perennial.' || $1) IS NOT NULL")
        .bind(leaf_name.as_str())
        .fetch_one(&fx.pool)
        .await
        .expect("check whether maintenance recreated the earlier leaf");
    assert!(
        !recreated,
        "partition maintenance does not recreate the earlier window leaf {leaf_name}"
    );

    let refusal = refusal_of(run_first(&on, cancel_task(run, CancelScope::StopIfRunning)).await);
    assert_eq!(
        refusal.kind,
        RefusalKind::Deploy(DeployCode::DatabasePartitionMissing),
        "an earlier window's lost end leaf must answer DATABASE_PARTITION_MISSING; got {refusal:?}"
    );
    assert_eq!(refusal.code(), RefusalCode::DatabasePartitionMissing);
    assert_eq!(refusal.retry(), RetryCondition::AfterDeploymentChange);
}

/// When a waiting task run belongs to today's open window whose
/// `perennial_task_run_ends` leaf is missing, partition maintenance recreates it
/// on the next pass, so cancelling keeps answering `ID_RANGE_NOT_OPEN` (retry
/// `LATER`) and succeeds once maintenance runs.
#[tokio::test]
async fn a_cancel_of_a_waiting_task_run_in_todays_window_with_a_missing_end_leaf_answers_id_range_not_open_and_succeeds_after_maintenance(
) {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let run = send_plain(&fx, "today-window-missing-leaf").await;
    let _leaf_name = drop_task_run_ends_leaf(&fx, run, fx.period_14d_class).await;

    let refusal = refusal_of(run_first(&on, cancel_task(run, CancelScope::StopIfRunning)).await);
    assert_eq!(
        refusal.kind,
        RefusalKind::Transient(TransientCode::IdRangeNotOpen)
    );
    assert_eq!(refusal.code(), RefusalCode::IdRangeNotOpen);
    assert_eq!(refusal.retry(), RetryCondition::Later);

    fx.ensure_coverage_now().await;
    let applied = run_first(&on, cancel_task(run, CancelScope::StopIfRunning))
        .await
        .expect("cancel succeeds after maintenance recreates today's leaf");
    assert_eq!(applied.effect(), CommandEffect::Applied);
}

#[tokio::test]
async fn a_cancel_of_a_running_task_run_with_the_scope_stop_requests_the_stop_once() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let run = send_plain(&fx, "stopping").await;
    claim_entry(&fx, run, 3).await;
    let first = run_first(&on, cancel_task(run, CancelScope::StopIfRunning))
        .await
        .expect("the stop is requested");
    assert_eq!(first.effect(), CommandEffect::Applied);
    let second = run_first(&on, cancel_task(run, CancelScope::StopIfRunning))
        .await
        .expect("a stop is requested already");
    assert_eq!(second.effect(), CommandEffect::AlreadyInTargetState);
    assert_eq!(second.applied_at(), None);
}

#[tokio::test]
async fn the_cancel_of_its_own_run_from_the_body_of_the_attempt_is_refused_with_command_on_own_run()
{
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let run = send_plain(&fx, "own").await;
    let generation = claim_entry(&fx, run, 3).await;
    let fence = AttemptFence::new(run, generation, fx.ids.worker_id, 1).expect("a valid fence");
    let op = NoWait(cancel_task(run, CancelScope::StopIfRunning));
    let refusal = refusal_of(
        run_from(
            &on,
            op,
            CallOrigin::Attempt(
                perennial_core_operations::operations::QueuedAttempt::of_own_root(fence),
            ),
        )
        .await,
    );
    assert_eq!(refusal.kind, RefusalKind::CommandOnOwnRun);
}

#[tokio::test]
async fn a_body_cancels_another_task_run_through_its_attempt_handle_and_not_its_own() {
    let fx = TaskSendFixture::new().await;
    let on = Arc::new(app_on(fx.pool.url()).await);
    let own = send_plain(&fx, "own-attempt").await;
    let other = send_plain(&fx, "other-run").await;
    let generation = claim_entry(&fx, own, 3).await;
    let fence = AttemptFence::new(own, generation, fx.ids.worker_id, 1).expect("a valid fence");
    let attempt = perennial_core_operations::client_calls::attempt::AttemptHandle::direct(
        CallOrigin::Attempt(
            perennial_core_operations::operations::QueuedAttempt::of_own_root(fence),
        ),
        Arc::clone(&on),
        perennial_core_model::core::fault_seam::FaultSeam::Production,
    );
    let cancelled = attempt
        .run_here(NoWait(cancel_task(other, CancelScope::StopIfRunning)))
        .await
        .expect("another run is cancelled");
    assert_eq!(cancelled.effect(), CommandEffect::Applied);
    let refusal = refusal_of(
        attempt
            .run_here(NoWait(cancel_task(own, CancelScope::StopIfRunning)))
            .await,
    );
    assert_eq!(refusal.kind, RefusalKind::CommandOnOwnRun);
}

#[tokio::test]
async fn a_lost_reply_of_a_cancel_names_the_same_call_and_the_same_command_answers_the_stored_answer(
) {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let run = send_plain(&fx, "lost").await;
    let op = cancel_task(run, CancelScope::StopIfRunning);
    let hooks = Arc::new(LostReplyHooks::default());
    hooks.arm(CallName::CancelRun);
    let lost = refusal_of(run_under(&on, op.clone(), &seam_of(&hooks)).await);
    assert_eq!(lost.kind, RefusalKind::OutcomeUnknownReadsTheState);
    let repaired = run_repeat(&on, op).await.expect("the repeat answers");
    assert_eq!(repaired.effect(), CommandEffect::AlreadyApplied);
}

#[tokio::test]
async fn the_refusals_of_a_run_command_hold_command_on_own_run_only_in_the_attempt_form() {
    assert!(!CancelTaskRun::REFUSALS.contains(&RefusalCode::CommandOnOwnRun));
    assert!(
        <NoWait<CancelTaskRun> as CoreOperation>::REFUSALS.contains(&RefusalCode::CommandOnOwnRun)
    );
    assert!(!PauseWorkflowRun::REFUSALS.contains(&RefusalCode::CommandOnOwnRun));
    assert!(<NoWait<PauseWorkflowRun> as CoreOperation>::REFUSALS
        .contains(&RefusalCode::CommandOnOwnRun));
    assert!(CancelTaskRun::REFUSALS.contains(&RefusalCode::CancelRefusedTaskRunning));
    assert!(!PauseWorkflowRun::REFUSALS.contains(&RefusalCode::CancelRefusedTaskRunning));
}

// ---- a command id that another command used ----

#[tokio::test]
async fn a_cancel_with_the_command_id_of_another_cancel_is_refused_and_cancels_nothing() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let first = cancel_task(send_plain(&fx, "first").await, CancelScope::StopIfRunning);
    let used = first.command_id;
    run_first(&on, first)
        .await
        .expect("the first cancel applies");
    let run = send_plain(&fx, "second").await;
    let mut second = cancel_task(run, CancelScope::StopIfRunning);
    second.command_id = used;

    let refused = refusal_of(run_first(&on, second).await);

    assert_eq!(refused.kind, RefusalKind::CommandIdReused);
    let with_its_own_id = run_first(&on, cancel_task(run, CancelScope::StopIfRunning))
        .await
        .expect("the second run was not cancelled before");
    assert_eq!(with_its_own_id.effect(), CommandEffect::Applied);
}

#[tokio::test]
async fn a_resume_with_the_command_id_of_a_pause_is_refused_and_the_run_stays_paused() {
    let h = workflow_harness().await;
    let on = app_on(h.db.url()).await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let pause = PauseWorkflowRun { facts: facts(run) };
    let used = pause.facts.command_id;
    run_first(&on, pause).await.expect("the pause applies");
    let mut resume = ResumeWorkflowRun { facts: facts(run) };
    resume.facts.command_id = used;

    let refused = refusal_of(run_first(&on, resume).await);

    assert_eq!(refused.kind, RefusalKind::CommandIdReused);
    let paused = run_first(&on, PauseWorkflowRun { facts: facts(run) })
        .await
        .expect("the run is paused already");
    assert_eq!(paused.effect(), CommandEffect::AlreadyInTargetState);
}

// ---- commands on a workflow run ----

#[tokio::test]
async fn a_pause_applies_once_answers_its_repeat_and_a_second_pause_changes_nothing() {
    let h = workflow_harness().await;
    let on = app_on(h.db.url()).await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let op = PauseWorkflowRun { facts: facts(run) };
    let first = run_first(&on, op.clone()).await.expect("the pause applies");
    assert_eq!(first.effect(), CommandEffect::Applied);
    let repeated = run_repeat(&on, op).await.expect("the repeat answers");
    assert_eq!(repeated.effect(), CommandEffect::AlreadyApplied);
    assert_eq!(repeated.applied_at(), first.applied_at());
    let again = run_first(&on, PauseWorkflowRun { facts: facts(run) })
        .await
        .expect("the run is paused already");
    assert_eq!(again.effect(), CommandEffect::AlreadyInTargetState);
}

#[tokio::test]
async fn a_resume_applies_after_a_pause_and_changes_nothing_on_an_active_run() {
    let h = workflow_harness().await;
    let on = app_on(h.db.url()).await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let idle = run_first(&on, ResumeWorkflowRun { facts: facts(run) })
        .await
        .expect("an active run is in the target state");
    assert_eq!(idle.effect(), CommandEffect::AlreadyInTargetState);
    run_first(&on, PauseWorkflowRun { facts: facts(run) })
        .await
        .expect("the pause applies");
    let resumed = run_first(&on, ResumeWorkflowRun { facts: facts(run) })
        .await
        .expect("the resume applies");
    assert_eq!(resumed.effect(), CommandEffect::Applied);
}

#[tokio::test]
async fn a_cancel_applies_and_then_a_pause_is_refused_with_the_state_ending() {
    let h = workflow_harness().await;
    let on = app_on(h.db.url()).await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let cancel = CancelWorkflowRun {
        facts: facts(run),
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    let applied = run_first(&on, cancel).await.expect("the cancel applies");
    assert_eq!(applied.effect(), CommandEffect::Applied);
    let refusal = refusal_of(run_first(&on, PauseWorkflowRun { facts: facts(run) }).await);
    assert_eq!(
        refusal.kind,
        RefusalKind::CommandNotAllowedInState {
            state: RunStateCode::Workflow(WorkflowRunStateCode::Ending)
        }
    );
}

#[tokio::test]
async fn a_command_on_an_ended_workflow_run_is_refused_with_run_already_ended() {
    let h = workflow_harness().await;
    let on = app_on(h.db.url()).await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    run_first(
        &on,
        CancelWorkflowRun {
            facts: facts(run),
            running_steps: EndingTaskPolicy::IncludeRunning,
        },
    )
    .await
    .expect("the cancel applies");
    h.drive_until_quiescent(None, 8).await;
    let refusal = refusal_of(run_first(&on, PauseWorkflowRun { facts: facts(run) }).await);
    assert!(matches!(
        refusal.kind,
        RefusalKind::RunAlreadyEnded {
            end: RunEndKind::Cancelled,
            ..
        }
    ));
}

#[tokio::test]
async fn a_fail_applies_and_an_unblock_of_a_run_that_is_not_quarantined_is_refused() {
    let h = workflow_harness().await;
    let on = app_on(h.db.url()).await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let unblock = UnblockWorkflowRun {
        facts: facts(run),
        quarantine: QuarantineId::from_event_seq(1),
    };
    let refusal = refusal_of(run_first(&on, unblock).await);
    assert_eq!(refusal.kind, RefusalKind::NotQuarantined);
    let failed = run_first(
        &on,
        FailWorkflowRun {
            facts: facts(run),
            running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
        },
    )
    .await
    .expect("the fail applies");
    assert_eq!(failed.effect(), CommandEffect::Applied);
}

#[tokio::test]
async fn a_command_on_a_run_that_does_not_exist_is_refused_by_the_state_of_its_id_range() {
    let h = workflow_harness().await;
    let on = app_on(h.db.url()).await;
    let nil = refusal_of(
        run_first(
            &on,
            PauseWorkflowRun {
                facts: facts(Uuid::nil()),
            },
        )
        .await,
    );
    assert_eq!(nil.kind, RefusalKind::RunNotFound);
    let open_range = mint_workflow_id().expect("an id");
    let may_commit = refusal_of(
        run_first(
            &on,
            PauseWorkflowRun {
                facts: facts(open_range),
            },
        )
        .await,
    );
    assert_eq!(may_commit.kind, RefusalKind::RunNotFoundMayStillCommit);
    assert_eq!(
        may_commit.subject.target,
        SubjectTarget::Run(RunId::Workflow(WorkflowRunId::new(open_range)))
    );
}

/// The refusal of a command for durable functions on a run of the graph `name`.
fn run_of_graph(name: &str) -> RefusalKind {
    RefusalKind::RunOfAnotherDefinition {
        found: perennial_core_model::refusal::NamedTarget {
            kind: perennial_core_model::refusal::NameKind::Workflow,
            name: registered_name(name),
        },
    }
}

fn registered_name(name: &str) -> perennial_core_model::refusal::RegisteredName {
    perennial_core_model::refusal::RegisteredName::new(name.to_owned()).expect("a name")
}

#[tokio::test]
async fn an_end_request_and_a_version_move_of_a_graph_run_answer_the_graph_that_the_run_is_of() {
    let h = workflow_harness().await;
    let on = app_on(h.db.url()).await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let end = RequestWorkflowEnd {
        facts: facts(run),
        window: EndWindow::new(Duration::from_secs(60)).expect("a window"),
    };
    let end = refusal_of(run_first(&on, end).await);
    assert_eq!(end.kind, run_of_graph("wf.main"));
    assert!(end.detail.as_str().contains("graph wf.main"), "{end:?}");
    let moved = MoveWorkflowToVersion {
        facts: facts(run),
        version: VersionNumber::new(1).expect("a version"),
    };
    let moved = refusal_of(run_first(&on, moved).await);
    assert_eq!(moved.kind, run_of_graph("wf.main"));
    assert!(moved.detail.as_str().contains("graph wf.main"), "{moved:?}");
}

#[tokio::test]
async fn the_command_of_a_body_on_its_own_workflow_run_form_is_refused_with_command_on_own_run() {
    let h = workflow_harness().await;
    let on = app_on(h.db.url()).await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    // The fence of an attempt whose task run is the target: the issuer is a task run.
    let fence = AttemptFence::new(run, 1, 1, 1).expect("a valid fence");
    let refusal = refusal_of(
        run_from(
            &on,
            NoWait(PauseWorkflowRun { facts: facts(run) }),
            CallOrigin::Attempt(
                perennial_core_operations::operations::QueuedAttempt::of_own_root(fence),
            ),
        )
        .await,
    );
    assert_eq!(refusal.kind, RefusalKind::CommandOnOwnRun);
}

#[tokio::test]
async fn a_lost_reply_of_a_pause_names_the_same_call_and_the_same_command_answers_the_stored_answer(
) {
    let h = workflow_harness().await;
    let on = app_on(h.db.url()).await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let op = PauseWorkflowRun { facts: facts(run) };
    let hooks = Arc::new(LostReplyHooks::default());
    hooks.arm(CallName::PauseWorkflowRun);
    let lost = refusal_of(run_under(&on, op.clone(), &seam_of(&hooks)).await);
    assert_eq!(lost.kind, RefusalKind::OutcomeUnknownReadsTheState);
    let repaired = run_repeat(&on, op).await.expect("the repeat answers");
    assert_eq!(repaired.effect(), CommandEffect::AlreadyApplied);
}

// ---- conversions that a database state cannot reach cheaply ----

fn failure_kind(failure: Failure) -> RefusalKind {
    match failure {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(PerennialDefect { cause, .. }) => {
            panic!("expected a refusal, met {cause:?}")
        }
    }
}

fn run() -> RunId {
    RunId::Workflow(WorkflowRunId::new(Uuid::nil()))
}

fn site() -> perennial_core_operations::operations::CallSite {
    perennial_core_operations::operations::commands::support::command_site(
        CallName::PauseWorkflowRun,
    )
}

#[test]
fn every_refusal_of_the_state_of_a_workflow_run_has_its_class() {
    let ended_at = DateTime::<Utc>::UNIX_EPOCH;
    let cases = vec![
        (
            CommandRefusal::NotAllowedInState {
                state: WorkflowRunState::Paused,
            },
            RefusalKind::CommandNotAllowedInState {
                state: RunStateCode::Workflow(WorkflowRunStateCode::Paused),
            },
        ),
        (
            CommandRefusal::RunAlreadyEnded {
                state: WorkflowRunState::Expired,
                ended_at,
            },
            RefusalKind::RunAlreadyEnded {
                end: RunEndKind::DeadlinePassed,
                ended_at,
            },
        ),
        (
            CommandRefusal::NotQuarantined {
                state: WorkflowRunState::Active,
            },
            RefusalKind::NotQuarantined,
        ),
        (
            CommandRefusal::QuarantineNotCurrent {
                current: QuarantineId::from_event_seq(7),
            },
            RefusalKind::QuarantineNotCurrent {
                current: CurrentQuarantine::Quarantine(QuarantineId::from_event_seq(7)),
            },
        ),
        (
            CommandRefusal::CommandOnOwnRun,
            RefusalKind::CommandOnOwnRun,
        ),
        (
            CommandRefusal::RunOfAnotherDefinition {
                found: registered_name("wf.main"),
            },
            run_of_graph("wf.main"),
        ),
        (
            CommandRefusal::VersionNotRegistered { version: 3 },
            RefusalKind::Deploy(DeployCode::WorkflowVersionNotRegistered),
        ),
        (
            CommandRefusal::VersionMoveChangesRunLimit { version: 3 },
            RefusalKind::VersionMoveChangesRunLimit,
        ),
        (
            CommandRefusal::VersionMoveDropsBufferedSignal {
                version: 3,
                signal: "approve".to_owned(),
            },
            RefusalKind::VersionMoveDropsBufferedSignal {
                signal: perennial_core_model::refusal::RegisteredName::new("approve".to_owned())
                    .expect("a name"),
            },
        ),
    ];
    for (refusal, expected) in cases {
        let error = OnRun {
            error: CommandError::Refused(refusal),
            run: run(),
        };
        assert_eq!(failure_kind(error.failure(&site())), expected);
    }
}

#[test]
fn a_record_that_retention_may_have_swept_names_the_run_to_reconcile_by() {
    let error = OnRun {
        error: CommandError::Refused(CommandRefusal::RequestRecordLostToRetention {
            deleted_below: DateTime::<Utc>::UNIX_EPOCH,
        }),
        run: run(),
    };
    assert_eq!(unknowable_ids(error.failure(&site())), vec![run()]);
}

#[test]
fn every_reason_that_a_run_is_absent_has_its_class() {
    assert_eq!(
        failure_kind(absence_failure(WorkflowAbsenceReason::RunNotFound)),
        RefusalKind::RunNotFound
    );
    assert_eq!(
        failure_kind(absence_failure(
            WorkflowAbsenceReason::RunDroppedByRetention
        )),
        RefusalKind::RunDroppedByRetention
    );
    assert_eq!(
        failure_kind(absence_failure(
            WorkflowAbsenceReason::RunDroppedOutsideRetention
        )),
        RefusalKind::RunDroppedOutsideRetention
    );
    assert_eq!(
        failure_kind(absence_failure(
            WorkflowAbsenceReason::RunNotFoundMayStillCommit
        )),
        RefusalKind::RunNotFoundMayStillCommit
    );
}

#[test]
fn a_lost_commit_reply_of_a_command_says_that_the_same_call_reads_the_state() {
    let lost = StatementFailure::OutcomeUnknown {
        statement: "commit",
        cause: UnknownOutcomeCause::NoReplyWithinBound {
            bound: Duration::from_secs(1),
            grace: Duration::from_secs(1),
            cancel: CancelRequestOutcome::Sent,
        },
    };
    let error = OnRun {
        error: CommandError::OutcomeUnknown {
            statement: "commit",
            source: lost,
        },
        run: run(),
    };
    assert_eq!(
        failure_kind(error.failure(&site())),
        RefusalKind::OutcomeUnknownReadsTheState
    );
}

#[test]
fn every_refusal_of_an_end_request_has_its_class() {
    let ended_at = DateTime::<Utc>::UNIX_EPOCH;
    let cases = vec![
        (
            EndRequestRefusal::RunOfAnotherDefinition {
                found: registered_name("wf.main"),
            },
            run_of_graph("wf.main"),
        ),
        (
            EndRequestRefusal::NotAllowedInState {
                state: WorkflowRunState::Ending,
            },
            RefusalKind::CommandNotAllowedInState {
                state: RunStateCode::Workflow(WorkflowRunStateCode::Ending),
            },
        ),
        (
            EndRequestRefusal::RunAlreadyEnded {
                state: WorkflowRunState::Completed,
                ended_at,
            },
            RefusalKind::RunAlreadyEnded {
                end: RunEndKind::Completed,
                ended_at,
            },
        ),
        (
            EndRequestRefusal::CommandOnOwnRun,
            RefusalKind::CommandOnOwnRun,
        ),
    ];
    for (refusal, expected) in cases {
        let error = OnRun {
            error: EndRequestError::Refused(refusal),
            run: run(),
        };
        assert_eq!(failure_kind(error.failure(&site())), expected);
    }
}

#[test]
fn an_end_request_whose_signal_was_not_written_has_the_class_of_its_cause() {
    let cases = vec![
        (
            EndRequestError::Signal(SignalSendError::NotEncodable(
                ValueCodecError::MalformedHeader { header: None },
            )),
            RefusalKind::Deploy(DeployCode::ValueCodecRefused),
        ),
        (
            EndRequestError::Signal(SignalSendError::ClusterSettingsNotRegistered),
            RefusalKind::Deploy(DeployCode::ClusterSettingsNotRegistered),
        ),
        (
            EndRequestError::Signal(SignalSendError::Broker(BrokerError::ConnectionFailed(
                "down".to_owned(),
            ))),
            RefusalKind::Transient(TransientCode::DatabaseUnreachable),
        ),
        (
            EndRequestError::SignalRefused(SignalRefusal::PayloadOverLimit {
                stored_bytes: 1_100,
                limit_bytes: 1_024,
            }),
            RefusalKind::Deploy(DeployCode::ValueOverRegisteredLimit),
        ),
    ];
    for (error, expected) in cases {
        let error = OnRun { error, run: run() };
        assert_eq!(failure_kind(error.failure(&site())), expected);
    }
}

#[test]
fn a_refusal_that_the_signal_of_an_end_request_cannot_get_is_a_defect() {
    let error = OnRun {
        error: EndRequestError::SignalRefused(SignalRefusal::RunEnding),
        run: run(),
    };
    match error.failure(&site()) {
        Failure::Defect(PerennialDefect { cause, .. }) => assert_eq!(
            cause,
            perennial_core_model::refusal::DefectCause::ContractBroken {
                what: perennial_core_model::refusal::ContractDefect::EndRequestSignalRefused
            }
        ),
        Failure::Refused { kind, .. } => panic!("expected a defect, met {kind:?}"),
    }
}

#[test]
fn an_end_request_answer_says_whether_an_earlier_request_is_kept() {
    let at = DateTime::<Utc>::UNIX_EPOCH;
    let recorded = workflow::recorded_of(EndRequestAnswer::Recorded { window_ends_at: at });
    assert!(!recorded.earlier_request_kept);
    assert_eq!(recorded.effect, CommandEffect::Applied);
    let kept = workflow::recorded_of(EndRequestAnswer::AlreadyRequested { window_ends_at: at });
    assert!(kept.earlier_request_kept);
    assert_eq!(kept.effect, CommandEffect::AlreadyInTargetState);
    let repeated = workflow::recorded_of(EndRequestAnswer::AlreadyApplied { window_ends_at: at });
    assert!(!repeated.earlier_request_kept);
    assert_eq!(repeated.effect, CommandEffect::AlreadyApplied);
}

#[test]
fn every_outcome_of_a_task_run_cancel_is_what_it_did_or_the_refusal_it_is() {
    let task = TaskRunId::new(Uuid::nil());
    let at = DateTime::<Utc>::UNIX_EPOCH;
    let done = |outcome: CancelTaskRunOutcome| cancel_outcome(&outcome, task);
    assert_eq!(
        done(CancelTaskRunOutcome::Cancelled {
            ended_at: at,
            prior_state: AttemptQueueState::Waiting,
        }),
        Ok(CancelDone::Changed { at })
    );
    assert_eq!(
        done(CancelTaskRunOutcome::CancelRequested {
            worker_id: 1,
            claim_generation: 1,
            stop_requested_at: at,
        }),
        Ok(CancelDone::Changed { at })
    );
    let refused = |outcome| failure_kind(done(outcome).expect_err("a refusal"));
    assert_eq!(
        refused(CancelTaskRunOutcome::TaskRunIsStepOfWorkflowRun {
            workflow_run_id: Uuid::nil()
        }),
        RefusalKind::TaskRunIsStepOfWorkflowRun {
            workflow_run: WorkflowRunId::new(Uuid::nil())
        }
    );
    assert_eq!(
        refused(CancelTaskRunOutcome::CommandOnOwnRun),
        RefusalKind::CommandOnOwnRun
    );
    assert_eq!(
        refused(CancelTaskRunOutcome::MissingLeaf {
            leaf_name: "leaf".to_owned()
        }),
        RefusalKind::Transient(TransientCode::IdRangeNotOpen)
    );
    assert_eq!(
        refused(CancelTaskRunOutcome::EndLeafNotCovered {
            leaf_name: "leaf".to_owned()
        }),
        RefusalKind::Deploy(DeployCode::DatabasePartitionMissing)
    );
    assert!(matches!(
        refused(CancelTaskRunOutcome::RequestRecordLostToRetention { deleted_below: at }),
        RefusalKind::OutcomeUnknowable { .. }
    ));
    for (reason, kind) in [
        (TaskAbsenceReason::RunNotFound, RefusalKind::RunNotFound),
        (
            TaskAbsenceReason::RunDroppedByRetention,
            RefusalKind::RunDroppedByRetention,
        ),
        (
            TaskAbsenceReason::RunDroppedOutsideRetention,
            RefusalKind::RunDroppedOutsideRetention,
        ),
        (
            TaskAbsenceReason::RunNotFoundMayStillCommit,
            RefusalKind::RunNotFoundMayStillCommit,
        ),
    ] {
        assert_eq!(refused(CancelTaskRunOutcome::TaskAbsent { reason }), kind);
    }
}

#[test]
fn a_cancel_error_of_a_typed_value_is_a_defect_and_a_broker_error_keeps_its_class() {
    let invalid = OnRun {
        error: CancelTaskRunError::Invalid(
            perennial_core_store::broker::task_run_cancel::TaskRunCancelValidationError::ReasonLength { bytes: 0 },
        ),
        run: run(),
    };
    match invalid.failure(&site()) {
        Failure::Defect(PerennialDefect { cause, .. }) => assert_eq!(
            cause,
            perennial_core_model::refusal::DefectCause::ContractBroken {
                what: perennial_core_model::refusal::ContractDefect::TypedValueRefusedByBroker
            }
        ),
        Failure::Refused { kind, .. } => panic!("expected a defect, met {kind:?}"),
    }
}

// ---- a record that retention may have swept ----

#[tokio::test]
async fn a_repeat_of_a_task_cancel_whose_record_retention_swept_names_the_run_to_reconcile_by() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let run = send_plain(&fx, "swept").await;
    sweep_operator_commands(fx.pool.url()).await;
    let failure = repeat_failure(&on, cancel_task(run, CancelScope::StopIfRunning)).await;
    assert_eq!(
        unknowable_ids(failure),
        vec![RunId::Task(TaskRunId::new(run))]
    );
}

#[tokio::test]
async fn a_repeat_of_a_workflow_command_whose_record_retention_swept_names_the_run() {
    let h = workflow_harness().await;
    let on = app_on(h.db.url()).await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    sweep_operator_commands(h.db.url()).await;
    let failure = repeat_failure(&on, PauseWorkflowRun { facts: facts(run) }).await;
    assert_eq!(
        unknowable_ids(failure),
        vec![RunId::Workflow(WorkflowRunId::new(run))]
    );
}
