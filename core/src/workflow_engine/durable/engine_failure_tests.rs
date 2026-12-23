//! Each write of a durable wake-up that the server refuses for a cause that
//! stays stops the one run that meets it. The engine gives the refusal as an
//! error, never as a panic; the run is due again below the crash limit; at the
//! limit it is quarantined with the statement, the SQLSTATE and the text of the
//! server. A trigger refuses one kind of write of one table, so each case names
//! the write that fails.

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

use super::claim_fence_tests::database_target;
use super::started_step_tests::cancel;
use super::step_attempt_tests::turn_of;
use super::tests::DurableFixture;
use super::waits::{WaitMember, WaitUntil};
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::broker::workflow_start::WorkflowStartItem;
use crate::catalog::{QuarantineReason, SeatEndCode, WorkflowRunState};
use crate::core::history::enqueue::TaskSendItem;
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::worker::executor::wake_up_host::{
    PostgresWakeUpCommitter, WakeUpCommitOutcome, WakeUpCommitRequest, WakeUpCommitter,
};
use crate::workflow_engine::engine_failure::{end_failed_wake_up, FailedWakeUp, FailedWakeUpEnd};
use crate::workflow_engine::graph_runtime::GraphTimerTarget;
use crate::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use crate::workflow_engine::quarantine::QuarantineId;
use crate::workflow_engine::wake_up::{BegunWakeUp, WakeUpReleaseOutcome};

/// The primary message of the refused writes.
const SERVER_TEXT: &str = "the test refuses this write";
const HOUR: Duration = Duration::from_secs(3_600);
/// Longer than the largest delay after a failed wake-up (30 s).
const PAST_THE_DELAY: &str = "31 seconds";

/// One kind of write that the trigger of a test refuses with 23514.
#[derive(Debug, Clone, Copy)]
struct RefusedWrite {
    table: &'static str,
    /// `INSERT` or `UPDATE`.
    event: &'static str,
    /// The condition on the new row.
    when: &'static str,
}

impl RefusedWrite {
    const fn step(event: &'static str, when: &'static str) -> Self {
        Self {
            table: "horsies_workflow_run_steps",
            event,
            when,
        }
    }

    /// The record of a wake-up that ends with this seat end.
    const fn wake_up_end(when: &'static str) -> Self {
        Self {
            table: "horsies_workflow_run_wake_ups",
            event: "INSERT",
            when,
        }
    }

    async fn refuse(&self, fx: &DurableFixture) {
        let Self { table, event, when } = self;
        fx.db
            .client()
            .batch_execute(&format!(
                "CREATE OR REPLACE FUNCTION public.test_refuse_write() RETURNS trigger \
                 LANGUAGE plpgsql AS $$ BEGIN \
                     RAISE EXCEPTION '{SERVER_TEXT}' USING ERRCODE = '23514'; \
                 END $$; \
                 CREATE TRIGGER test_refuse_write BEFORE {event} ON horsies.{table} \
                     FOR EACH ROW WHEN ({when}) EXECUTE FUNCTION public.test_refuse_write()"
            ))
            .await
            .expect("install the trigger that refuses the write");
    }

    async fn allow(&self, fx: &DurableFixture) {
        fx.db
            .client()
            .batch_execute(&format!(
                "DROP TRIGGER test_refuse_write ON horsies.{}",
                self.table
            ))
            .await
            .expect("remove the trigger");
    }
}

/// A call of a durable function, or an end of its body, whose write is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefusedCall {
    QueuedStep,
    ChildRun,
    Sleep,
    RecordedTime,
    PublishedValue,
    InlineStepBegin,
    InlineStepEnd,
    DatabaseStep,
    RecordedSend,
    RecordedStart,
    StopSteps,
    Wait,
    Suspend,
    Return,
    DeclaredError,
    NewSegment,
}

impl RefusedCall {
    const ALL: [Self; 16] = [
        Self::QueuedStep,
        Self::ChildRun,
        Self::Sleep,
        Self::RecordedTime,
        Self::PublishedValue,
        Self::InlineStepBegin,
        Self::InlineStepEnd,
        Self::DatabaseStep,
        Self::RecordedSend,
        Self::RecordedStart,
        Self::StopSteps,
        Self::Wait,
        Self::Suspend,
        Self::Return,
        Self::DeclaredError,
        Self::NewSegment,
    ];

    const fn write(self) -> RefusedWrite {
        match self {
            Self::QueuedStep
            | Self::ChildRun
            | Self::Sleep
            | Self::RecordedTime
            | Self::PublishedValue
            | Self::InlineStepBegin
            | Self::DatabaseStep
            | Self::RecordedSend
            | Self::RecordedStart => RefusedWrite::step("INSERT", "NEW.step_seq = 1"),
            Self::InlineStepEnd => {
                RefusedWrite::step("UPDATE", "NEW.step_seq = 1 AND NEW.state = 4")
            }
            Self::StopSteps | Self::Wait => RefusedWrite::step("INSERT", "NEW.step_seq = 2"),
            // The run waits for a time, so its wake-up ends re-armed.
            Self::Suspend => RefusedWrite::wake_up_end("NEW.ended_how = 2"),
            Self::Return | Self::DeclaredError => RefusedWrite::wake_up_end("NEW.ended_how = 4"),
            Self::NewSegment => RefusedWrite::wake_up_end("NEW.ended_how = 6"),
        }
    }
}

/// The body that makes `call` first and then returns.
async fn body_of(
    ctx: &mut DurableContext,
    call: RefusedCall,
    (task_class, workflow_class): (i16, i16),
    target: &DatabaseStepTarget,
) -> Result<DurableBodyResult, DurableBodyError> {
    let echo = || DurableTaskRequest::new("work.echo", b"1".to_vec());
    let one = || b"1".to_vec();
    match call {
        RefusedCall::QueuedStep => {
            let _step = ctx.start_task(echo()).await?;
        }
        RefusedCall::ChildRun => {
            let request = DurableChildRequest::new("dur.child", one());
            let _step = ctx.start_child(request).await?;
        }
        RefusedCall::Sleep | RefusedCall::Suspend => {
            ctx.sleep(DurableSleepRequest::after(HOUR)).await?;
        }
        RefusedCall::RecordedTime => {
            let _now = ctx.now().await?;
        }
        RefusedCall::PublishedValue => {
            let _published = ctx.publish("status", b"1").await?;
        }
        RefusedCall::InlineStepBegin | RefusedCall::InlineStepEnd => {
            let config = InlineStepConfig::default();
            let _outcome = ctx
                .inline_step("work.inline", one(), config, &[], |_input| async {
                    Ok(b"1".to_vec())
                })
                .await?;
        }
        RefusedCall::DatabaseStep => {
            let config = DatabaseStepConfig::default();
            let _outcome = ctx
                .database_step(target, "work.db", one(), config, &[], |_step| {
                    Box::pin(async { Ok(b"1".to_vec()) })
                })
                .await?;
        }
        RefusedCall::RecordedSend => {
            let _sent = ctx
                .send(TaskSendItem::new("work.echo", task_class, one()))
                .await?;
        }
        RefusedCall::RecordedStart => {
            let item = WorkflowStartItem::new("dur.child", Some(1), workflow_class, one());
            let _started = ctx.start(item).await?;
        }
        RefusedCall::StopSteps => {
            let step = ctx.start_task(echo()).await?;
            ctx.stop_steps(&[step]).await?;
        }
        RefusedCall::Wait => {
            let step = ctx.start_task(echo()).await?;
            let until = WaitUntil::Bound(GraphTimerTarget::after_duration(HOUR));
            let _answer = ctx.wait_first(&[WaitMember::Step(step)], until).await?;
        }
        RefusedCall::DeclaredError => {
            return Err(DurableBodyError::WorkflowFailed {
                error_code: "DECLINED".to_owned(),
                error_message: None,
                error_data: None,
            })
        }
        RefusedCall::NewSegment => return ctx.new_segment(one(), None),
        RefusedCall::Return => {}
    }
    Ok(DurableBodyResult::Completed(one()))
}

/// Runs the wake-up `begun` with the body of `call`.
async fn run_turn(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    call: RefusedCall,
) -> Result<DurableTurnOutcome, BrokerError> {
    let classes = (fx.task_rc_id, fx.wf_rc_id);
    let target = database_target(fx);
    let options = DurableRunOptions::for_test_url(fx.db.url());
    turn_of(fx, begun, &options, move |ctx| {
        Box::pin(async move { body_of(ctx, call, classes, &target).await })
    })
    .await
}

/// Ends the wake-up `begun`, which stopped with `error`, at `crash_limit`.
async fn end_at(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    crash_limit: i16,
    error: &BrokerError,
) -> FailedWakeUpEnd {
    let failed = FailedWakeUp {
        pool: &fx.pool,
        log: StatementLog::Off,
        begun,
        crash_limit,
        notice_pump: &DurableRunOptions::for_test_url(fx.db.url()).notice_pump,
    };
    end_failed_wake_up(&failed, error).await
}

/// Asserts that `run` is in the quarantined state `state` with the detail of the
/// refused write.
async fn assert_quarantined_by_the_refusal(
    fx: &DurableFixture,
    run: Uuid,
    state: WorkflowRunState,
    case: &str,
) {
    let detail = fx.quarantine_text(run).await;
    assert_eq!(
        fx.read_run_state_and_quarantine(run).await,
        (
            state.to_db_code(),
            Some(QuarantineReason::DatabaseStatementRefused.to_db_code())
        ),
        "{case}: {detail}"
    );
    let stored: serde_json::Value = serde_json::from_str(&detail).expect("the detail is JSON");
    assert_eq!(stored["sqlstate"], "23514", "{case}: {detail}");
    assert_eq!(stored["message"], SERVER_TEXT, "{case}: {detail}");
    assert!(
        stored["statement"]
            .as_str()
            .is_some_and(|name| !name.is_empty()),
        "{case}: {detail}"
    );
}

async fn move_the_clock(fx: &DurableFixture) {
    let _now = fx
        .db
        .client()
        .query_one(
            &format!("SELECT horsies.horsies_test_clock_advance(interval '{PAST_THE_DELAY}')"),
            &[],
        )
        .await
        .expect("advance the clock");
}

/// The refused write of each call, and of each end of a body, stops the engine
/// with an error, and the run is quarantined with the refused statement.
#[tokio::test]
async fn a_refused_write_of_any_call_quarantines_its_run_with_the_refused_statement() {
    let fx = DurableFixture::new().await;
    for call in RefusedCall::ALL {
        let write = call.write();
        write.refuse(&fx).await;
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let error = run_turn(&fx, &begun, call)
            .await
            .expect_err("the refused write stops the engine");

        let end = end_at(&fx, &begun, 1, &error).await;

        assert_eq!(end, FailedWakeUpEnd::Settled, "{call:?}: {error}");
        let case = format!("{call:?}");
        assert_quarantined_by_the_refusal(&fx, run, WorkflowRunState::Quarantined, &case).await;
        write.allow(&fx).await;
    }
    let _events = crate::feed::support::assert_pending_events_known(fx.db.url()).await;
}

/// What the next wake-up of a run does with no code of the run.
#[derive(Debug, Clone, Copy)]
enum NextTurn {
    /// The task of its step ended: the first phase records the end.
    RecordsTheEndOfAStep,
    /// An operator cancelled it: the drain ends its open step.
    DrainsTheEnding,
    /// An operator paused it before its first wake-up, which only suspends.
    SuspendsThePausedRun,
}

/// A run whose next wake-up is `next`.
async fn run_before(fx: &DurableFixture, next: NextTurn) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    match next {
        NextTurn::RecordsTheEndOfAStep => {
            wait_for_a_task(fx).await;
            let _ended = fx.complete_one_queued_task(b"1").await;
        }
        NextTurn::DrainsTheEnding => {
            wait_for_a_task(fx).await;
            cancel(fx, run).await;
        }
        NextTurn::SuspendsThePausedRun => command(fx, run, WorkflowRunCommandAction::Pause).await,
    }
    run
}

/// Runs the first wake-up of the run: its function starts a task and waits for
/// it.
async fn wait_for_a_task(fx: &DurableFixture) {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let waits = turn_of(fx, &begun, &options, |ctx| {
        Box::pin(async move {
            let request = DurableTaskRequest::new("work.echo", b"1".to_vec());
            let _outcome = ctx.run_task(request).await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(waits, Ok(DurableTurnOutcome::Suspend { .. })),
        "{waits:?}"
    );
}

async fn command(fx: &DurableFixture, run: Uuid, action: WorkflowRunCommandAction) {
    let command = WorkflowRunCommand {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: fx.wf_rc_id,
        },
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a test".to_owned(),
        issuer: CommandIssuer::Operator,
        action,
    };
    let answer = Box::pin(run_workflow_run_command(
        &fx.pool,
        StatementLog::Off,
        None,
        &command,
    ))
    .await;
    assert!(
        matches!(answer, Ok(CommandAnswer::Applied { .. })),
        "{answer:?}"
    );
}

/// The writes that the engine makes with no code of the run: the end of a step
/// in the first phase, the end of the open steps of an ending run, and the
/// release of a paused run. The quarantine keeps the state of the run.
#[tokio::test]
async fn a_refused_write_outside_the_body_quarantines_the_run_in_the_state_that_it_has() {
    let ends_a_step = RefusedWrite::step("UPDATE", "NEW.state >= 4");
    let suspends = RefusedWrite::wake_up_end("NEW.ended_how = 1");
    for (next, write, state) in [
        (
            NextTurn::RecordsTheEndOfAStep,
            ends_a_step,
            WorkflowRunState::Quarantined,
        ),
        (
            NextTurn::DrainsTheEnding,
            ends_a_step,
            WorkflowRunState::QuarantinedWhileEnding,
        ),
        (
            NextTurn::SuspendsThePausedRun,
            suspends,
            WorkflowRunState::QuarantinedWhilePaused,
        ),
    ] {
        let fx = DurableFixture::new().await;
        let run = run_before(&fx, next).await;
        write.refuse(&fx).await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let error = run_turn(&fx, &begun, RefusedCall::Return)
            .await
            .expect_err("the refused write stops the engine");

        let end = end_at(&fx, &begun, 1, &error).await;

        assert_eq!(end, FailedWakeUpEnd::Settled, "{next:?}: {error}");
        assert_quarantined_by_the_refusal(&fx, run, state, &format!("{next:?}")).await;
    }
}

/// Writes the end of `begun` as the host does for a wake-up that is due again.
async fn release_as_failed(fx: &DurableFixture, begun: &BegunWakeUp) {
    let request = WakeUpCommitRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        ended_how: SeatEndCode::DatabaseCallFailed,
        steps_recorded: 0,
        next_due_at: None,
        next_route_id: None,
        crash_limit: 3,
        is_transient_db_error: true,
    };
    let released = PostgresWakeUpCommitter::new(Arc::clone(&fx.pool), StatementLog::Off)
        .commit(&request)
        .await
        .expect("the failed wake-up is released");
    assert_eq!(
        released,
        WakeUpCommitOutcome::Committed(WakeUpReleaseOutcome::Released)
    );
}

/// The id of the current quarantine of `run`.
async fn current_quarantine(fx: &DurableFixture, run: Uuid) -> QuarantineId {
    let seq: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT quarantine_event_seq FROM horsies.horsies_workflow_run_quarantines \
             WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the run has a current quarantine")
        .get(0);
    QuarantineId::from_event_seq(seq)
}

/// With a crash limit of 3 the first two refusals leave the run due again, and
/// the third one quarantines it. When the cause is gone, an unblock lets the
/// run go on from where it stood.
#[tokio::test]
async fn the_run_is_due_again_below_the_crash_limit_and_goes_on_after_the_repair_and_an_unblock() {
    let fx = DurableFixture::new().await;
    let call = RefusedCall::RecordedTime;
    call.write().refuse(&fx).await;
    let run = fx.start_parent(b"{}").await;
    for failure in 1..=2 {
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let error = run_turn(&fx, &begun, call).await.expect_err("refused");
        let end = end_at(&fx, &begun, 3, &error).await;
        assert_eq!(end, FailedWakeUpEnd::DueAgain, "failure {failure}");
        release_as_failed(&fx, &begun).await;
        assert_eq!(
            fx.read_run_state_and_quarantine(run).await,
            (WorkflowRunState::Active.to_db_code(), None)
        );
        move_the_clock(&fx).await;
    }
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let error = run_turn(&fx, &begun, call).await.expect_err("refused");
    assert_eq!(
        end_at(&fx, &begun, 3, &error).await,
        FailedWakeUpEnd::Settled
    );
    assert_quarantined_by_the_refusal(&fx, run, WorkflowRunState::Quarantined, "third").await;

    call.write().allow(&fx).await;
    let quarantine = current_quarantine(&fx, run).await;
    command(&fx, run, WorkflowRunCommandAction::Unblock { quarantine }).await;

    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let ended = run_turn(&fx, &begun, call).await;
    assert!(
        matches!(ended, Ok(DurableTurnOutcome::Completed { .. })),
        "{ended:?}"
    );
}

/// When the quarantine itself is refused, the run is due again: no write is
/// owed, and nothing panics.
#[tokio::test]
async fn a_refused_quarantine_leaves_the_run_due_again() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let first = RefusedCall::RecordedTime.write();
    first.refuse(&fx).await;
    let error = run_turn(&fx, &begun, RefusedCall::RecordedTime)
        .await
        .expect_err("refused");
    first.allow(&fx).await;
    let quarantine_record = RefusedWrite::wake_up_end("NEW.ended_how = 5");
    quarantine_record.refuse(&fx).await;

    let end = end_at(&fx, &begun, 1, &error).await;

    assert_eq!(end, FailedWakeUpEnd::DueAgain);
    release_as_failed(&fx, &begun).await;
    assert_eq!(
        fx.read_run_state_and_quarantine(run).await,
        (WorkflowRunState::Active.to_db_code(), None)
    );
}
