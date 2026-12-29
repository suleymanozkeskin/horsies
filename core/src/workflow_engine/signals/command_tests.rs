//! Live PostgreSQL tests of the recorded commands of a durable function to
//! another workflow run, of the definition checks of its recorded calls and
//! steps (the step list, the registry of a sent run, the observed list of a
//! reply member), and of the quarantines of its code: a raised body, an
//! unreadable record, and the change wait that a quarantine answers.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::tests::{at, count, durable, request, send, state_of, turn, until_hour, waits_for_ask};
use super::{SentSignalRef, SignalDedup, SignalMatchKey, SignalSendRequest};
use crate::broker::core_rows::StatementLog;
use crate::broker::registries::WaitTarget;
use crate::broker::task_run_cancel::CancelScope;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{
    EndingTaskPolicy, QuarantineReason, WorkflowRunState, WorkflowStateChangeCause,
};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::enqueue::TaskSendItem;
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::workflow_engine::change_waiters::TaskRunLocation;
use crate::workflow_engine::change_waiters::{
    run_change_waiter_pass, ObservedFact, SeenToken, WatchedFact, WorkflowRunFact,
};
use crate::workflow_engine::durable::database_step::{DatabaseStepConfig, DatabaseStepTarget};
use crate::workflow_engine::durable::inline_step::InlineStepConfig;
use crate::workflow_engine::durable::recorded_calls::{
    RecordedSend, RecordedTaskRunCancel, RecordedWorkflowCommand,
};
use crate::workflow_engine::durable::waits::{
    ChangeAnswer, ChangeOfMember, WaitFirstAnswer, WaitMember,
};
use crate::workflow_engine::durable::{
    DurableBodyError, DurableBodyResult, DurableChildRequest, DurableContext, DurableTaskRequest,
    DurableTurnOutcome, DurableWakeUpReport,
};
use crate::workflow_engine::lifecycle::StoredAnswer;
use crate::workflow_engine::lifecycle::{
    CommandAnswer, CommandRefusal, QuarantineId, WorkflowRunCommandAction,
};
use crate::workflow_engine::port_tests::support::{GraphTestHarness, HarnessConfig};
use crate::workflow_engine::start::WorkflowStartItem;

/// `dur.boss` lists only `t.a` and `dur.peer` in its `step_definitions` and
/// only `dur.peer` in its `observed_definitions`; `dur.peer` and `dur.other`
/// take the signal `ask`; `db.write` is a database step task.
async fn fixture() -> GraphTestHarness {
    let boss = durable("dur.boss")
        .with_signal("ask", 4)
        .with_step_definitions(vec![
            WaitTarget::Task("t.a".to_owned()),
            WaitTarget::Workflow("dur.peer".to_owned()),
        ])
        .with_observed(WaitTarget::Workflow("dur.peer".to_owned()));
    let cfg = HarnessConfig::default()
        .with_database_step_task("db.write")
        .with_workflow(boss)
        .with_workflow(durable("dur.peer").with_signal("ask", 4))
        .with_workflow(durable("dur.other").with_signal("ask", 4));
    GraphTestHarness::new(cfg).await
}

const STEP_ROWS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1";

fn assert_quarantined(report: &DurableWakeUpReport, expected: QuarantineReason) {
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Quarantined { reason, .. } if reason == expected),
        "expected the quarantine {expected:?}, got {:?}",
        report.outcome
    );
}

async fn quarantine_reason_of(h: &GraphTestHarness, run: Uuid) -> Option<QuarantineReason> {
    h.read_run(run, None).await.run.quarantine_reason
}

// ---------------------------------------------------------------------------
// The definition checks
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_step_outside_step_definitions_quarantines_the_run_before_any_step_and_a_listed_step_is_written(
) {
    let h = fixture().await;
    let listed = h.start_graph("dur.boss", 1, b"{}").await;
    let report = turn(&h, |ctx| {
        Box::pin(async move {
            let _step = ctx
                .start_task(DurableTaskRequest::new("t.a", b"1".to_vec()))
                .await?;
            waits_for_ask(ctx).await
        })
    })
    .await;
    assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
    assert_eq!(
        count(&h, STEP_ROWS, listed).await,
        2,
        "the task step and the wait"
    );

    let queued = h.start_graph("dur.boss", 1, b"{}").await;
    let report = turn(&h, |ctx| {
        Box::pin(async move {
            let _step = ctx
                .start_task(DurableTaskRequest::new("t.b", b"1".to_vec()))
                .await?;
            Ok(DurableBodyResult::Yield)
        })
    })
    .await;
    assert_quarantined(&report, QuarantineReason::StepNotInDefinitions);
    assert_eq!(count(&h, STEP_ROWS, queued).await, 0);

    let child = h.start_graph("dur.boss", 1, b"{}").await;
    let report = turn(&h, |ctx| {
        Box::pin(async move {
            let _step = ctx
                .start_child(DurableChildRequest::new("dur.other", b"{}".to_vec()))
                .await?;
            Ok(DurableBodyResult::Yield)
        })
    })
    .await;
    assert_quarantined(&report, QuarantineReason::StepNotInDefinitions);
    assert_eq!(count(&h, STEP_ROWS, child).await, 0);
    h.teardown().await;
}

#[tokio::test]
async fn an_inline_or_database_step_outside_step_definitions_quarantines_the_run_before_its_body() {
    let h = fixture().await;
    let inline = h.start_graph("dur.boss", 1, b"{}").await;
    let report = turn(&h, |ctx| {
        Box::pin(async move {
            let _out = ctx
                .inline_step(
                    "t.b",
                    b"1".to_vec(),
                    InlineStepConfig::default(),
                    &[],
                    |_input| async move { panic!("the body of a step outside the list never runs") },
                )
                .await?;
            Ok(DurableBodyResult::Yield)
        })
    })
    .await;
    assert_quarantined(&report, QuarantineReason::StepNotInDefinitions);
    assert_eq!(count(&h, STEP_ROWS, inline).await, 0);

    let database = h.start_graph("dur.boss", 1, b"{}").await;
    let target = DatabaseStepTarget {
        pool: Arc::clone(&h.pool),
        app_database: AppDatabaseName::parse("main").expect("name"),
        ids: crate::client::IdClock::Wall,
    };
    let report = turn(&h, move |ctx| {
        Box::pin(async move {
            let _out = ctx
                .database_step(
                    &target,
                    "db.write",
                    b"1".to_vec(),
                    DatabaseStepConfig::default(),
                    &[],
                    |_tx| {
                        Box::pin(
                            async move { panic!("the body of a step outside the list never runs") },
                        )
                    },
                )
                .await?;
            Ok(DurableBodyResult::Yield)
        })
    })
    .await;
    assert_quarantined(&report, QuarantineReason::StepNotInDefinitions);
    assert_eq!(count(&h, STEP_ROWS, database).await, 0);
    h.teardown().await;
}

#[tokio::test]
async fn a_recorded_send_or_start_of_a_definition_that_is_not_registered_quarantines_with_the_sent_reason_and_another_deploy_cause_with_its_own(
) {
    let h = fixture().await;
    let starter = h.start_graph("dur.boss", 1, b"{}").await;
    let class = h.workflow_class_id;
    let report = turn(&h, move |ctx| {
        Box::pin(async move {
            let item = WorkflowStartItem::new("wf.not_registered", None, class, b"{}".to_vec());
            let _started = ctx.start(item).await?;
            Ok(DurableBodyResult::Yield)
        })
    })
    .await;
    assert_quarantined(&report, QuarantineReason::SentRunNotInDefinitions);
    assert_eq!(count(&h, STEP_ROWS, starter).await, 0);

    let sender = h.start_graph("dur.boss", 1, b"{}").await;
    let task_class = h.task_class_id;
    let report = turn(&h, move |ctx| {
        Box::pin(async move {
            let item = TaskSendItem::new("db.write", task_class, b"1".to_vec());
            let _sent = ctx.send(item).await?;
            Ok(DurableBodyResult::Yield)
        })
    })
    .await;
    assert_quarantined(&report, QuarantineReason::StepStartDeploymentProblem);
    assert_eq!(count(&h, STEP_ROWS, sender).await, 0);
    h.teardown().await;
}

/// Sends `ask` to `receiver` as a recorded signal and waits for its reply.
async fn asks_and_waits_for_the_reply(
    ctx: &mut DurableContext,
    receiver: WorkflowRunLocation,
    receiver_name: &str,
) -> Result<DurableBodyResult, DurableBodyError> {
    let ask = SignalSendRequest {
        target: receiver,
        expected: crate::workflow_engine::durable::expected_run::ExpectedWorkflowRun::named(
            receiver_name.to_owned(),
        ),
        signal_name: "ask".to_owned(),
        payload: b"\"ping\"".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByKey("ping-1".to_owned()),
        request_id: mint_workflow_id().expect("request id"),
    };
    let recorded = ctx.signal(ask).await?;
    let crate::workflow_engine::durable::recorded_calls::RecordedSignal::Accepted { sent, .. } =
        recorded
    else {
        panic!("expected an accepted signal, got {recorded:?}");
    };
    let reply: SentSignalRef = sent;
    let _answer = ctx
        .wait_first(
            &[WaitMember::Change(ChangeOfMember::Reply(reply))],
            until_hour(),
        )
        .await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

#[tokio::test]
async fn a_reply_wait_on_a_receiver_outside_observed_definitions_quarantines_the_run_and_one_inside_waits(
) {
    let h = fixture().await;
    let other = h.start_graph("dur.other", 1, b"{}").await;
    let _parked = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    let peer = h.start_graph("dur.peer", 1, b"{}").await;
    let _parked = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    let (other_at, peer_at) = (at(&h, other), at(&h, peer));

    let unseen = h.start_graph("dur.boss", 1, b"{}").await;
    let report = turn(&h, move |ctx| {
        Box::pin(asks_and_waits_for_the_reply(ctx, other_at, "dur.other"))
    })
    .await;
    assert_quarantined(&report, QuarantineReason::ObservedRunNotInDefinitions);
    assert_eq!(
        count(&h, STEP_ROWS, unseen).await,
        1,
        "the signal step only"
    );

    let _other_done = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    let seen = h.start_graph("dur.boss", 1, b"{}").await;
    let report = turn(&h, move |ctx| {
        Box::pin(asks_and_waits_for_the_reply(ctx, peer_at, "dur.peer"))
    })
    .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        report.outcome
    );
    assert_eq!(
        count(&h, STEP_ROWS, seen).await,
        2,
        "the signal and the wait"
    );
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The recorded commands
// ---------------------------------------------------------------------------

type Answers = Arc<Mutex<Vec<RecordedWorkflowCommand>>>;

/// Pauses and resumes `target`, keeps both answers, then waits for `ask`.
async fn pauses_and_resumes(
    ctx: &mut DurableContext,
    target: WorkflowRunLocation,
    answers: Answers,
) -> Result<DurableBodyResult, DurableBodyError> {
    let paused = ctx
        .command_workflow_run(target, WorkflowRunCommandAction::Pause, "boss pauses")
        .await?;
    let resumed = ctx
        .command_workflow_run(target, WorkflowRunCommandAction::Resume, "boss resumes")
        .await?;
    answers.lock().expect("answers").extend([paused, resumed]);
    waits_for_ask(ctx).await
}

const COMMAND_ROWS: &str = "SELECT count(*) FROM perennial.perennial_operator_commands \
     WHERE subject_id = $1 AND issued_by_run_id IS NOT NULL AND issued_by_step_seq IS NOT NULL";

async fn state_change_codes(h: &GraphTestHarness, run: Uuid) -> Vec<i16> {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query(
            "SELECT code FROM perennial.perennial_workflow_run_events \
             WHERE workflow_run_id = $1 AND kind = 1 ORDER BY seq",
            &[&run],
        )
        .await
        .expect("events")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

#[tokio::test]
async fn a_recorded_command_pauses_and_resumes_another_run_once_with_the_run_causes_and_its_replay_commands_nothing_again(
) {
    let h = fixture().await;
    let target = h.start_graph("dur.peer", 1, b"{}").await;
    let _parked = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    let boss = h.start_graph("dur.boss", 1, b"{}").await;
    let target_at = at(&h, target);
    let answers: Answers = Arc::new(Mutex::new(Vec::new()));
    let first = Arc::clone(&answers);
    let parked = turn(&h, move |ctx| {
        Box::pin(pauses_and_resumes(ctx, target_at, first))
    })
    .await;
    assert!(matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }));
    assert_eq!(count(&h, COMMAND_ROWS, target).await, 2);
    let codes = [
        WorkflowStateChangeCause::PausedByRun.to_db_code(),
        WorkflowStateChangeCause::ResumedByRun.to_db_code(),
    ];
    assert_eq!(state_change_codes(&h, target).await, codes);
    assert_eq!(state_of(&h, target).await, WorkflowRunState::Active);

    let _target_turn = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    send(&h, request(&h, boss, "dur.boss", "ask", b"1"))
        .await
        .expect("delivered");
    let second = Arc::clone(&answers);
    let done = turn(&h, move |ctx| {
        Box::pin(pauses_and_resumes(ctx, target_at, second))
    })
    .await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    assert_eq!(
        count(&h, COMMAND_ROWS, target).await,
        2,
        "the replay commands nothing"
    );
    let answers = answers.lock().expect("answers").clone();
    assert_eq!(answers.len(), 4);
    assert_eq!(
        answers[..2],
        answers[2..],
        "the replay reads the recorded answers"
    );
    assert!(matches!(
        answers[0],
        RecordedWorkflowCommand::Answered(CommandAnswer::Applied { .. })
    ));
    h.teardown().await;
}

/// Gives three commands that the targets refuse, and keeps the answers.
async fn gives_refused_commands(
    ctx: &mut DurableContext,
    active: WorkflowRunLocation,
    absent: WorkflowRunLocation,
    answers: Answers,
) -> Result<DurableBodyResult, DurableBodyError> {
    let own = WorkflowRunLocation {
        workflow_run_id: ctx.workflow_run_id(),
        retention_class_id: active.retention_class_id,
    };
    let unblock = WorkflowRunCommandAction::Unblock {
        quarantine: QuarantineId::from_event_seq(1),
    };
    let pause = WorkflowRunCommandAction::Pause;
    let not_quarantined = ctx.command_workflow_run(active, unblock, "unblock").await?;
    let itself = ctx.command_workflow_run(own, pause, "pause").await?;
    let nobody = ctx.command_workflow_run(absent, pause, "pause").await?;
    answers
        .lock()
        .expect("answers")
        .extend([not_quarantined, itself, nobody]);
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

#[tokio::test]
async fn a_recorded_command_records_a_refusal_and_an_absent_target_as_a_failed_step_with_its_own_code(
) {
    let h = fixture().await;
    let active = h.start_graph("dur.peer", 1, b"{}").await;
    let _parked = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    let boss = h.start_graph("dur.boss", 1, b"{}").await;
    let (active_at, absent_at) = (at(&h, active), at(&h, mint_workflow_id().expect("id")));
    let answers: Answers = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&answers);
    let done = turn(&h, move |ctx| {
        Box::pin(gives_refused_commands(ctx, active_at, absent_at, kept))
    })
    .await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    let answers = answers.lock().expect("answers").clone();
    assert_eq!(
        answers[..2],
        [
            RecordedWorkflowCommand::Refused(CommandRefusal::NotQuarantined {
                state: WorkflowRunState::Active
            }),
            RecordedWorkflowCommand::Refused(CommandRefusal::CommandOnOwnRun),
        ]
    );
    assert!(
        matches!(answers[2], RecordedWorkflowCommand::Absent(_)),
        "{answers:?}"
    );
    let client = crate::test_support::connect(h.db.url()).await;
    let codes: Vec<String> = client
        .query(
            "SELECT c.code FROM perennial.perennial_workflow_run_step_outcomes o \
             JOIN perennial.perennial_error_codes c ON c.error_code_id = o.error_code_id \
             WHERE o.workflow_run_id = $1 ORDER BY o.step_seq",
            &[&boss],
        )
        .await
        .expect("codes")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        codes,
        [
            "RECORDED_COMMAND_REFUSED",
            "RECORDED_COMMAND_REFUSED",
            "RECORDED_COMMAND_TARGET_ABSENT"
        ]
    );
    assert_eq!(state_of(&h, active).await, WorkflowRunState::Active);
    h.teardown().await;
}

/// The body of a run whose code raised: its context records the time, then
/// the code raises.
async fn records_then_raises(
    ctx: &mut DurableContext,
    seen: Arc<Mutex<Vec<DateTime<Utc>>>>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let now = ctx.now().await?;
    seen.lock().expect("seen").push(now);
    Err(DurableBodyError::Quarantine(
        crate::workflow_engine::quarantine::QuarantineDetail::code_raised(
            crate::workflow_engine::quarantine::CodePlace::DurableFunctionBody,
            "the code raised",
        ),
    ))
}

/// The body of [`waits_for_ask`] up to its wait; then the code raises.
async fn waits_for_ask_then_raises(
    ctx: &mut DurableContext,
) -> Result<DurableBodyResult, DurableBodyError> {
    let ask = WaitMember::Signal(
        crate::workflow_engine::durable::waits::SignalArrival::Declared {
            name: "ask".to_owned(),
            match_key: SignalMatchKey::NoKey,
        },
    );
    let _answer = ctx.wait_first(&[ask], until_hour()).await?;
    Err(DurableBodyError::Quarantine(
        crate::workflow_engine::quarantine::QuarantineDetail::code_raised(
            crate::workflow_engine::quarantine::CodePlace::DurableFunctionBody,
            "the code raised",
        ),
    ))
}

async fn current_quarantine(h: &GraphTestHarness, run: Uuid) -> QuarantineId {
    let client = crate::test_support::connect(h.db.url()).await;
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

/// Unblocks `target` with a stale and with its current quarantine id, then
/// fails it, and keeps the answers.
async fn unblocks_then_fails(
    ctx: &mut DurableContext,
    target: WorkflowRunLocation,
    current: QuarantineId,
    answers: Answers,
) -> Result<DurableBodyResult, DurableBodyError> {
    let stale = QuarantineId::from_event_seq(current.event_seq() - 1);
    let unblock = |quarantine| WorkflowRunCommandAction::Unblock { quarantine };
    let refused = ctx
        .command_workflow_run(target, unblock(stale), "unblock")
        .await?;
    let unblocked = ctx
        .command_workflow_run(target, unblock(current), "unblock")
        .await?;
    let fail = WorkflowRunCommandAction::Fail {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    let failed = ctx.command_workflow_run(target, fail, "boss fails").await?;
    answers
        .lock()
        .expect("answers")
        .extend([refused, unblocked, failed]);
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

#[tokio::test]
async fn a_recorded_unblock_lifts_only_the_current_quarantine_and_a_recorded_fail_ends_the_run_with_the_run_cause(
) {
    let h = fixture().await;
    let target = h.start_graph("dur.peer", 1, b"{}").await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&seen);
    let raised = turn(&h, move |ctx| Box::pin(records_then_raises(ctx, kept))).await;
    assert_quarantined(&raised, QuarantineReason::WorkflowCodeRaised);
    let current = current_quarantine(&h, target).await;

    let _boss = h.start_graph("dur.boss", 1, b"{}").await;
    let target_at = at(&h, target);
    let answers: Answers = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&answers);
    let done = turn(&h, move |ctx| {
        Box::pin(unblocks_then_fails(ctx, target_at, current, kept))
    })
    .await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    let answers = answers.lock().expect("answers").clone();
    assert_eq!(
        answers[0],
        RecordedWorkflowCommand::Refused(CommandRefusal::QuarantineNotCurrent { current })
    );
    assert!(matches!(
        answers[1..],
        [
            RecordedWorkflowCommand::Answered(CommandAnswer::Applied { .. }),
            RecordedWorkflowCommand::Answered(CommandAnswer::Applied { .. })
        ]
    ));
    let codes = state_change_codes(&h, target).await;
    let expected = [
        WorkflowStateChangeCause::UnblockedByRun.to_db_code(),
        WorkflowStateChangeCause::EndingByRunFail.to_db_code(),
    ];
    assert!(codes.ends_with(&expected), "{codes:?}");
    let ended = turn(&h, |_ctx| {
        Box::pin(async move { panic!("an ending run runs no code") })
    })
    .await;
    assert!(matches!(ended.outcome, DurableTurnOutcome::Failed { .. }));
    let failure = h
        .read_run(target, None)
        .await
        .failure
        .expect("the stored error");
    assert_eq!(failure.code, "FAILED_BY_RUN");
    assert_eq!(failure.message.as_deref(), Some("boss fails"));
    h.teardown().await;
}

#[tokio::test]
async fn a_recorded_command_of_a_run_older_than_the_operator_command_sweep_mark_still_applies() {
    let h = fixture().await;
    let target = h.start_graph("dur.peer", 1, b"{}").await;
    let _parked = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    let _boss = h.start_graph("dur.boss", 1, b"{}").await;
    let client = crate::test_support::connect(h.db.url()).await;
    let marked = client
        .execute(
            "UPDATE perennial.perennial_sweep_marks SET deleted_below = now() + interval '1 day' \
             WHERE record_kind = 2",
            &[],
        )
        .await
        .expect("the sweep mark");
    assert_eq!(marked, 1);
    let target_at = at(&h, target);
    let answers: Answers = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&answers);
    let done = turn(&h, move |ctx| {
        Box::pin(async move {
            let paused = ctx
                .command_workflow_run(target_at, WorkflowRunCommandAction::Pause, "pause")
                .await?;
            kept.lock().expect("answers").push(paused);
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    assert!(matches!(
        answers.lock().expect("answers")[..],
        [RecordedWorkflowCommand::Answered(
            CommandAnswer::Applied { .. }
        )]
    ));
    assert_eq!(state_of(&h, target).await, WorkflowRunState::Paused);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The quarantines of the run's code
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_body_that_raises_is_quarantined_with_its_recorded_steps_kept_and_an_unblock_replays_them(
) {
    let h = fixture().await;
    let run = h.start_graph("dur.peer", 1, b"{}").await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&seen);
    let raised = turn(&h, move |ctx| Box::pin(records_then_raises(ctx, kept))).await;
    assert_quarantined(&raised, QuarantineReason::WorkflowCodeRaised);
    assert_eq!(
        count(&h, STEP_ROWS, run).await,
        1,
        "the recorded time is kept"
    );
    let raised_again = turn_after_unblock(&h, run, &seen).await;
    assert_quarantined(&raised_again, QuarantineReason::WorkflowCodeRaised);
    assert_eq!(
        count(&h, STEP_ROWS, run).await,
        1,
        "the replay records nothing new"
    );
    let seen = seen.lock().expect("seen").clone();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0], seen[1], "the replay reads the recorded time");
    h.teardown().await;
}

async fn turn_after_unblock(
    h: &GraphTestHarness,
    run: Uuid,
    seen: &Arc<Mutex<Vec<DateTime<Utc>>>>,
) -> DurableWakeUpReport {
    let quarantine = current_quarantine(h, run).await;
    h.command_applies(run, WorkflowRunCommandAction::Unblock { quarantine })
        .await;
    let kept = Arc::clone(seen);
    turn(h, move |ctx| Box::pin(records_then_raises(ctx, kept))).await
}

#[tokio::test]
async fn a_recorded_value_that_does_not_decode_quarantines_the_run_as_unreadable() {
    let h = fixture().await;
    let run = h.start_graph("dur.peer", 1, b"{}").await;
    let recorded = turn(&h, |ctx| {
        Box::pin(async move {
            let _now = ctx.now().await?;
            Ok(DurableBodyResult::Yield)
        })
    })
    .await;
    assert!(matches!(recorded.outcome, DurableTurnOutcome::Yield { .. }));
    let client = crate::test_support::connect(h.db.url()).await;
    let broken = client
        .execute(
            "UPDATE perennial.perennial_workflow_run_step_outcomes SET envelope = '\\xff'::bytea \
             WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("break the record");
    assert_eq!(broken, 1);
    let report = turn(&h, |ctx| {
        Box::pin(async move {
            let _now = ctx.now().await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert_quarantined(&report, QuarantineReason::RecordUnreadable);
    assert_eq!(
        quarantine_reason_of(&h, run).await,
        Some(QuarantineReason::RecordUnreadable)
    );
    h.teardown().await;
}

/// Waits for a change of the state of `watched` after `seen`, and keeps the
/// answer.
async fn waits_for_a_state_change(
    ctx: &mut DurableContext,
    watched: WorkflowRunLocation,
    answers: Arc<Mutex<Vec<WaitFirstAnswer>>>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let member = WaitMember::Change(ChangeOfMember::Observe {
        watched: WatchedFact::WorkflowRun {
            run: watched,
            fact: WorkflowRunFact::State,
        },
        after: SeenToken::StateChangeSeq(1),
    });
    let answer = ctx.wait_first(&[member], until_hour()).await?;
    answers.lock().expect("answers").push(answer);
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

#[tokio::test]
async fn a_change_wait_on_the_state_of_another_run_is_answered_by_its_quarantine() {
    let h = fixture().await;
    let target = h.start_graph("dur.peer", 1, b"{}").await;
    let _parked = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    let _boss = h.start_graph("dur.boss", 1, b"{}").await;
    let target_at = at(&h, target);
    let answers = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&answers);
    let waiting = turn(&h, move |ctx| {
        Box::pin(waits_for_a_state_change(ctx, target_at, kept))
    })
    .await;
    assert!(matches!(
        waiting.outcome,
        DurableTurnOutcome::Suspend { .. }
    ));
    send(&h, request(&h, target, "dur.peer", "ask", b"1"))
        .await
        .expect("delivered");
    let raised = turn(&h, |ctx| Box::pin(waits_for_ask_then_raises(ctx))).await;
    assert_quarantined(&raised, QuarantineReason::WorkflowCodeRaised);
    let _pass = run_change_waiter_pass(&h.pool, StatementLog::Off)
        .await
        .expect("pass");
    let kept = Arc::clone(&answers);
    let done = turn(&h, move |ctx| {
        Box::pin(waits_for_a_state_change(ctx, target_at, kept))
    })
    .await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    let answers = answers.lock().expect("answers").clone();
    assert!(
        matches!(
            &answers[..],
            [WaitFirstAnswer::Changed {
                answer: ChangeAnswer::Observed(ObservedFact::WorkflowState { state, .. }),
                ..
            }] if state.run.state == WorkflowRunState::Quarantined
                && state.run.workflow_run_id == target
        ),
        "{answers:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_recorded_cancel_ends_another_run_cancelled_with_the_run_cause() {
    let h = fixture().await;
    let target = h.start_graph("dur.peer", 1, b"{}").await;
    let _parked = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    let _boss = h.start_graph("dur.boss", 1, b"{}").await;
    let target_at = at(&h, target);
    let answers: Answers = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&answers);
    let done = turn(&h, move |ctx| {
        Box::pin(async move {
            let cancel = WorkflowRunCommandAction::Cancel {
                running_steps: EndingTaskPolicy::IncludeRunning,
            };
            let cancelled = ctx
                .command_workflow_run(target_at, cancel, "boss cancels")
                .await?;
            kept.lock().expect("answers").push(cancelled);
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    assert!(matches!(
        answers.lock().expect("answers")[..],
        [RecordedWorkflowCommand::Answered(
            CommandAnswer::Applied { .. }
        )]
    ));
    let codes = state_change_codes(&h, target).await;
    assert_eq!(
        codes.last(),
        Some(&WorkflowStateChangeCause::EndingByRunCancel.to_db_code())
    );
    let ended = turn(&h, |_ctx| {
        Box::pin(async move { panic!("an ending run runs no code") })
    })
    .await;
    assert!(matches!(
        ended.outcome,
        DurableTurnOutcome::Cancelled { .. }
    ));
    assert_eq!(state_of(&h, target).await, WorkflowRunState::Cancelled);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The recorded cancel of a task run
// ---------------------------------------------------------------------------

type CancelAnswers = Arc<Mutex<Vec<RecordedTaskRunCancel>>>;

/// Sends a task run, cancels it twice, cancels a task run that does not
/// exist, keeps the three answers, then waits for `ask`.
async fn sends_and_cancels(
    ctx: &mut DurableContext,
    class: i16,
    absent: Uuid,
    answers: CancelAnswers,
) -> Result<DurableBodyResult, DurableBodyError> {
    let item = TaskSendItem::new("t.a", class, b"\"to cancel\"".to_vec());
    let RecordedSend::Sent { task_run_id, .. } = ctx.send(item).await? else {
        panic!("expected a sent task run");
    };
    let sent = TaskRunLocation {
        task_run_id,
        retention_class_id: class,
    };
    let missing = TaskRunLocation {
        task_run_id: absent,
        retention_class_id: class,
    };
    let first = ctx
        .cancel_task_run(sent, CancelScope::OnlyIfNotRunning, "boss cancels")
        .await?;
    let second = ctx
        .cancel_task_run(sent, CancelScope::StopIfRunning, "boss cancels again")
        .await?;
    let gone = ctx
        .cancel_task_run(missing, CancelScope::StopIfRunning, "boss cancels nothing")
        .await?;
    answers
        .lock()
        .expect("answers")
        .extend([first, second, gone]);
    waits_for_ask(ctx).await
}

const TASK_CANCEL_ROWS: &str = "SELECT count(*) FROM perennial.perennial_operator_commands \
     WHERE issued_by_run_id = $1 AND kind = 9 AND answer = 1 AND issued_by_step_seq IS NOT NULL";

const CANCELLED_BY_RUN_ENDS: &str = "SELECT count(*) FROM perennial.perennial_task_run_ends e \
     JOIN perennial.perennial_task_runs t ON t.id = e.task_run_id \
     WHERE t.sent_by_workflow_run_id = $1 AND e.ended_by = 7";

#[tokio::test]
async fn a_recorded_task_run_cancel_ends_the_task_run_once_with_the_run_cause_and_its_replay_cancels_nothing_again(
) {
    let h = fixture().await;
    let boss = h.start_graph("dur.boss", 1, b"{}").await;
    let class = h.task_class_id;
    let absent = mint_workflow_id().expect("an id");
    let answers: CancelAnswers = Arc::new(Mutex::new(Vec::new()));
    let first = Arc::clone(&answers);
    let parked = turn(&h, move |ctx| {
        Box::pin(sends_and_cancels(ctx, class, absent, first))
    })
    .await;
    assert!(matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }));
    assert_eq!(count(&h, TASK_CANCEL_ROWS, boss).await, 1);
    assert_eq!(count(&h, CANCELLED_BY_RUN_ENDS, boss).await, 1);
    {
        let seen = answers.lock().expect("answers");
        assert!(matches!(
            seen[0],
            RecordedTaskRunCancel::Applied {
                answer: StoredAnswer::Applied,
                ..
            }
        ));
        assert!(matches!(
            seen[1],
            RecordedTaskRunCancel::AlreadyEnded { .. }
        ));
        assert!(
            matches!(seen[2], RecordedTaskRunCancel::Absent(_)),
            "{:?}",
            seen[2]
        );
    }

    send(&h, request(&h, boss, "dur.boss", "ask", b"1"))
        .await
        .expect("delivered");
    let second = Arc::clone(&answers);
    let done = turn(&h, move |ctx| {
        Box::pin(sends_and_cancels(ctx, class, absent, second))
    })
    .await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    assert_eq!(
        count(&h, TASK_CANCEL_ROWS, boss).await,
        1,
        "the replay cancels nothing"
    );
    let answers = answers.lock().expect("answers").clone();
    assert_eq!(
        answers[..3],
        answers[3..],
        "the replay reads the recorded answers"
    );
    h.teardown().await;
}
