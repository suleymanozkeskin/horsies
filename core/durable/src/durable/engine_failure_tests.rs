//! Each write of a durable wake-up that the server refuses for a cause that
//! stays stops the one run that meets it. The engine gives the refusal as an
//! error, never as a panic; the run is due again below the crash limit; at the
//! limit it is quarantined with the statement, the SQLSTATE and the text of the
//! server. A trigger refuses one kind of write of one table, so each case names
//! the write that fails.
//!
//! The crash count of the run decides at the limit: a refused statement, an
//! unreadable record, a value codec that failed on the end of the run and a
//! blamed crash count, a deadlock does not, and an end
//! that ran well starts the count again.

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
use super::tests::DurableFixture;
use super::waits::{WaitMember, WaitUntil};
use super::*;
use crate::durable::engine_failure::{end_failed_wake_up, FailedWakeUp, FailedWakeUpEnd};
use crate::durable::wake_up::EngineStopCause;
use crate::durable_test_support::step_attempts::{runs_no_code, turn_of};
use crate::host::running_body::wake_up_host::{
    PostgresWakeUpCommitter, WakeUpCommitOutcome, WakeUpCommitRequest, WakeUpCommitter,
};
use perennial_core_model::catalog::{QuarantineReason, SeatEndCode, WorkflowRunState};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::value_codec::{CodecContext, CodecRaised, CodecRole, ValueCodec};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::start::WorkflowStartItem;
use perennial_core_store::workflow_engine::unbegun_wake_up::{BegunWakeUp, WakeUpReleaseOutcome};

/// The primary message of the refused writes.
const SERVER_TEXT: &str = "the test refuses this write";
/// The SQLSTATE of a refusal for a cause that stays.
const CHECK_VIOLATION: &str = "23514";
/// The SQLSTATE of a refusal for a cause that can clear.
const DEADLOCK: &str = "40P01";
const HOUR: Duration = Duration::from_secs(3_600);
/// Longer than the largest delay after a failed wake-up (30 s).
const PAST_THE_DELAY: &str = "31 seconds";
/// The crash limit of the tests that count.
const CRASH_LIMIT: i16 = 3;
/// `wake_up_placement` of a run on the route of its version, and of a run whose
/// wake-ups run alone.
const DECLARED: i16 = 1;
const ISOLATED: i16 = 2;

/// One kind of write that the trigger of a test refuses.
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
            table: "perennial_workflow_run_steps",
            event,
            when,
        }
    }

    /// The record of a wake-up that ends with this seat end.
    const fn wake_up_end(when: &'static str) -> Self {
        Self {
            table: "perennial_workflow_run_wake_ups",
            event: "INSERT",
            when,
        }
    }

    /// The server refuses the write for a cause that stays.
    async fn refuse(&self, fx: &DurableFixture) {
        self.refuse_with(fx, CHECK_VIOLATION).await;
    }

    async fn refuse_with(&self, fx: &DurableFixture, sqlstate: &str) {
        let Self { table, event, when } = self;
        fx.db
            .client()
            .batch_execute(&format!(
                "CREATE OR REPLACE FUNCTION public.test_refuse_write() RETURNS trigger \
                 LANGUAGE plpgsql AS $$ BEGIN \
                     RAISE EXCEPTION '{SERVER_TEXT}' USING ERRCODE = '{sqlstate}'; \
                 END $$; \
                 CREATE TRIGGER test_refuse_write BEFORE {event} ON perennial.{table} \
                     FOR EACH ROW WHEN ({when}) EXECUTE FUNCTION public.test_refuse_write()"
            ))
            .await
            .expect("install the trigger that refuses the write");
    }

    async fn allow(&self, fx: &DurableFixture) {
        fx.db
            .client()
            .batch_execute(&format!(
                "DROP TRIGGER test_refuse_write ON perennial.{}",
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
            ctx.publish("status", b"1").await?;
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
    assert_eq!(stored["sqlstate"], CHECK_VIOLATION, "{case}: {detail}");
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
            &format!("SELECT perennial.perennial_test_clock_advance(interval '{PAST_THE_DELAY}')"),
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
    let _events =
        perennial_core_store::feed::support::assert_pending_events_known(fx.db.url()).await;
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

/// Writes the end `ended_how` of `begun` as its host does, with [`CRASH_LIMIT`].
/// Gives the answer of the release.
pub(super) async fn release_as(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    ended_how: SeatEndCode,
) -> WakeUpReleaseOutcome {
    let request = WakeUpCommitRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        ended_how,
        steps_recorded: 0,
        next_due_at: None,
        next_route_id: None,
        crash_limit: CRASH_LIMIT,
    };
    let released = PostgresWakeUpCommitter::new(Arc::clone(&fx.pool), StatementLog::Off)
        .commit(&request)
        .await
        .expect("the wake-up is released");
    match released {
        WakeUpCommitOutcome::Committed(outcome) => outcome,
        WakeUpCommitOutcome::AlreadyCommittedByBody => {
            panic!("the release of the end {ended_how:?} writes nothing")
        }
    }
}

/// What the ended wake-ups of a run left.
#[derive(Debug, PartialEq, Eq)]
struct Left {
    crash_count: i16,
    placement: i16,
    /// How the wake-ups ended, the first one first.
    ends: Vec<SeatEndCode>,
}

impl Left {
    async fn by_the_wake_ups_of(fx: &DurableFixture, run: Uuid) -> Self {
        let row = fx
            .db
            .client()
            .query_one(
                "SELECT r.wake_up_crash_count, r.wake_up_placement, \
                        ARRAY(SELECT w.ended_how FROM perennial.perennial_workflow_run_wake_ups w \
                              WHERE w.workflow_run_id = r.id ORDER BY w.wake_up_generation) \
                 FROM perennial.perennial_workflow_runs r WHERE r.id = $1",
                &[&run],
            )
            .await
            .expect("read the run and the records of its wake-ups");
        let ends: Vec<i16> = row.get(2);
        Self {
            crash_count: row.get(0),
            placement: row.get(1),
            ends: ends
                .into_iter()
                .map(|code| SeatEndCode::from_db_code(code).expect("a known seat end"))
                .collect(),
        }
    }
}

/// What stops the engine of a wake-up in a test.
#[derive(Debug, Clone, Copy)]
enum Stop {
    /// The server refuses a write with 40P01.
    Deadlock,
    /// The server refuses a write with 23514.
    RefusedStatement,
    /// A row breaks the contract of its reader. The test gives this error itself.
    UnreadableRecord,
    /// The value codec of the app raises for the output of the run.
    RefusedEnd,
}

/// The type of the exception of [`KeyServiceIsAway`].
const CODEC_EXCEPTION: &str = "KeyServiceDown";

/// A codec of a host language whose key service is away: it raises for each output.
struct KeyServiceIsAway;

impl ValueCodec for KeyServiceIsAway {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        match context.role == CodecRole::Output {
            true => std::panic::resume_unwind(Box::new(CodecRaised {
                error_type: CODEC_EXCEPTION.to_owned(),
            })),
            false => data.to_vec(),
        }
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(data.to_vec())
    }
}

/// The error of the engine of `begun`, whose body returns while the key service is away.
async fn error_of_a_refused_end(fx: &DurableFixture, begun: &BegunWakeUp) -> BrokerError {
    let options = DurableRunOptions {
        codec: Arc::new(KeyServiceIsAway),
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    turn_of(fx, begun, &options, |_ctx| {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"1".to_vec())) })
    })
    .await
    .expect_err("the codec stops the engine")
}

impl Stop {
    /// The causes that count toward the crash limit.
    const THAT_COUNT: [Self; 3] = [
        Self::RefusedStatement,
        Self::UnreadableRecord,
        Self::RefusedEnd,
    ];

    const fn cause(self) -> EngineStopCause {
        match self {
            Self::Deadlock => EngineStopCause::DatabaseCallFailed,
            Self::RefusedStatement => EngineStopCause::DatabaseStatementRefused,
            Self::UnreadableRecord => EngineStopCause::RecordUnreadable,
            Self::RefusedEnd => EngineStopCause::ResultRefusedByValueCodec,
        }
    }

    /// The error of the engine of `begun`, which meets this stop.
    async fn error_of(self, fx: &DurableFixture, begun: &BegunWakeUp) -> BrokerError {
        let sqlstate = match self {
            Self::Deadlock => DEADLOCK,
            Self::RefusedStatement => CHECK_VIOLATION,
            Self::UnreadableRecord => return a_broken_row(),
            Self::RefusedEnd => return error_of_a_refused_end(fx, begun).await,
        };
        let call = RefusedCall::RecordedTime;
        call.write().refuse_with(fx, sqlstate).await;
        let error = run_turn(fx, begun, call)
            .await
            .expect_err("the refused write stops the engine");
        call.write().allow(fx).await;
        error
    }
}

/// The error of a reader that met a row which breaks its contract.
fn a_broken_row() -> BrokerError {
    ContractBreach::impossible("a row of the run", "the test breaks it").into()
}

/// Runs the due wake-up into `stop` and ends it at [`CRASH_LIMIT`] as its host
/// does. When the run is due again, the delay of its next wake-up passes.
async fn wake_up_that_meets(fx: &DurableFixture, stop: Stop) -> FailedWakeUpEnd {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let error = stop.error_of(fx, &begun).await;
    let end = end_at(fx, &begun, CRASH_LIMIT, &error).await;
    match end {
        FailedWakeUpEnd::DueAgain(cause) => {
            assert_eq!(
                release_as(fx, &begun, cause.seat_end()).await,
                WakeUpReleaseOutcome::Released,
                "{stop:?}"
            );
            move_the_clock(fx).await;
        }
        FailedWakeUpEnd::Settled => {}
    }
    end
}

/// The id of the current quarantine of `run`.
async fn current_quarantine(fx: &DurableFixture, run: Uuid) -> QuarantineId {
    let seq: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT quarantine_event_seq FROM perennial.perennial_workflow_run_quarantines \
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
        let end = end_at(&fx, &begun, CRASH_LIMIT, &error).await;
        let refused = EngineStopCause::DatabaseStatementRefused;
        assert_eq!(end, FailedWakeUpEnd::DueAgain(refused), "failure {failure}");
        assert_eq!(
            release_as(&fx, &begun, refused.seat_end()).await,
            WakeUpReleaseOutcome::Released
        );
        assert_eq!(
            fx.read_run_state_and_quarantine(run).await,
            (WorkflowRunState::Active.to_db_code(), None)
        );
        move_the_clock(&fx).await;
    }
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let error = run_turn(&fx, &begun, call).await.expect_err("refused");
    assert_eq!(
        end_at(&fx, &begun, CRASH_LIMIT, &error).await,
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

/// A codec that fails twice and then works ends the run with its value, and one that fails
/// up to the limit quarantines it. An unblock after the repair completes the run then.
#[tokio::test]
async fn a_run_whose_end_the_codec_refused_completes_after_the_repair_of_the_codec() {
    for failures in [CRASH_LIMIT - 1, CRASH_LIMIT] {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        for _failure in 0..failures {
            let _end = wake_up_that_meets(&fx, Stop::RefusedEnd).await;
        }
        if failures == CRASH_LIMIT {
            let quarantine = current_quarantine(&fx, run).await;
            command(&fx, run, WorkflowRunCommandAction::Unblock { quarantine }).await;
        }

        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let ended = run_turn(&fx, &begun, RefusedCall::RecordedTime).await;

        assert!(
            matches!(ended, Ok(DurableTurnOutcome::Completed { .. })),
            "after {failures} failures: {ended:?}"
        );
    }
}

/// When the quarantine itself is refused, the wake-up ends as a failed database
/// call: the run is due again and its crash count stays. So the next wake-up that
/// meets the cause writes the quarantine.
#[tokio::test]
async fn a_refused_quarantine_leaves_the_run_due_again_and_the_next_wake_up_writes_it() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let stop = Stop::RefusedStatement;
    for _below_the_limit in 1..CRASH_LIMIT {
        assert_eq!(
            wake_up_that_meets(&fx, stop).await,
            FailedWakeUpEnd::DueAgain(stop.cause())
        );
    }
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let error = stop.error_of(&fx, &begun).await;
    let quarantine_record = RefusedWrite::wake_up_end("NEW.ended_how = 5");
    quarantine_record.refuse(&fx).await;

    let end = end_at(&fx, &begun, CRASH_LIMIT, &error).await;

    let unwritten = EngineStopCause::DatabaseCallFailed;
    assert_eq!(end, FailedWakeUpEnd::DueAgain(unwritten));
    assert_eq!(
        release_as(&fx, &begun, unwritten.seat_end()).await,
        WakeUpReleaseOutcome::Released
    );
    assert_eq!(
        fx.read_run_state_and_quarantine(run).await,
        (WorkflowRunState::Active.to_db_code(), None)
    );
    assert_eq!(
        Left::by_the_wake_ups_of(&fx, run).await,
        Left {
            crash_count: 2,
            placement: DECLARED,
            ends: vec![
                SeatEndCode::DatabaseStatementRefused,
                SeatEndCode::DatabaseStatementRefused,
                SeatEndCode::DatabaseCallFailed,
            ],
        }
    );
    quarantine_record.allow(&fx).await;
    move_the_clock(&fx).await;
    assert_eq!(
        wake_up_that_meets(&fx, stop).await,
        FailedWakeUpEnd::Settled
    );
    assert_quarantined_by_the_refusal(&fx, run, WorkflowRunState::Quarantined, "repeat").await;
}

/// Two deadlocks say nothing about the run. The first failure that stays is the
/// first one that counts, so a crash limit of 3 does not stop the run.
#[tokio::test]
async fn deadlocks_before_a_failure_that_stays_do_not_quarantine_the_run() {
    for stop in Stop::THAT_COUNT {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        for met in [Stop::Deadlock, Stop::Deadlock, stop] {
            assert_eq!(
                wake_up_that_meets(&fx, met).await,
                FailedWakeUpEnd::DueAgain(met.cause()),
                "{met:?}"
            );
        }
        assert_eq!(
            fx.read_run_state_and_quarantine(run).await,
            (WorkflowRunState::Active.to_db_code(), None),
            "{stop:?}"
        );
        assert_eq!(
            Left::by_the_wake_ups_of(&fx, run).await,
            Left {
                crash_count: 1,
                placement: DECLARED,
                ends: vec![
                    SeatEndCode::DatabaseCallFailed,
                    SeatEndCode::DatabaseCallFailed,
                    stop.cause().seat_end(),
                ],
            },
            "{stop:?}"
        );
    }
}

/// The third failure in a row quarantines the run with its own cause. The
/// records before it name the cause, and each of them added one to the count.
#[tokio::test]
async fn the_third_failure_that_stays_quarantines_the_run_with_its_cause() {
    for (stop, reason, named) in [
        (
            Stop::RefusedStatement,
            QuarantineReason::DatabaseStatementRefused,
            SERVER_TEXT,
        ),
        (
            Stop::UnreadableRecord,
            QuarantineReason::RecordUnreadable,
            "the test breaks it",
        ),
        (
            Stop::RefusedEnd,
            QuarantineReason::ResultRefusedByValueCodec,
            "value codec raised KeyServiceDown during encode for role OUTPUT",
        ),
    ] {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let mut ends = Vec::new();
        for crash_count in 1..CRASH_LIMIT {
            assert_eq!(
                wake_up_that_meets(&fx, stop).await,
                FailedWakeUpEnd::DueAgain(stop.cause()),
                "{stop:?}"
            );
            ends.push(stop.cause().seat_end());
            let left = Left::by_the_wake_ups_of(&fx, run).await;
            assert_eq!((left.crash_count, &left.ends), (crash_count, &ends));
        }

        let third = wake_up_that_meets(&fx, stop).await;

        assert_eq!(third, FailedWakeUpEnd::Settled, "{stop:?}");
        let detail = fx.quarantine_text(run).await;
        assert_eq!(
            fx.read_run_state_and_quarantine(run).await,
            (
                WorkflowRunState::Quarantined.to_db_code(),
                Some(reason.to_db_code())
            ),
            "{detail}"
        );
        assert!(detail.contains(named), "{detail}");
        ends.push(SeatEndCode::QuarantinedWorkflowRun);
        assert_eq!(Left::by_the_wake_ups_of(&fx, run).await.ends, ends);
    }
}

/// The count is of failures in a row: a wake-up that ran well between them starts
/// it again.
#[tokio::test]
async fn a_wake_up_that_ran_well_sets_the_crash_count_to_0() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let stop = Stop::RefusedStatement;
    for _before in 1..CRASH_LIMIT {
        let _due_again = wake_up_that_meets(&fx, stop).await;
    }
    assert_eq!(Left::by_the_wake_ups_of(&fx, run).await.crash_count, 2);

    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert_eq!(
        release_as(&fx, &begun, SeatEndCode::Yielded).await,
        WakeUpReleaseOutcome::Released
    );

    assert_eq!(Left::by_the_wake_ups_of(&fx, run).await.crash_count, 0);
    for _after in 1..CRASH_LIMIT {
        assert_eq!(
            wake_up_that_meets(&fx, stop).await,
            FailedWakeUpEnd::DueAgain(stop.cause())
        );
    }
    assert_eq!(Left::by_the_wake_ups_of(&fx, run).await.crash_count, 2);
}

/// Ends the due wake-up at its time limit in the code of the run, which is a
/// blamed end.
async fn wake_up_over_its_time_limit(fx: &DurableFixture) -> WakeUpReleaseOutcome {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    release_as(fx, &begun, SeatEndCode::TimeLimitAloneInOwnCode).await
}

/// A blamed crash and a refused statement count in one row. The one that reaches
/// the limit gives the reason. Only the crash moves the run to the ISOLATED
/// placement.
#[tokio::test]
async fn a_blamed_crash_and_refused_statements_share_one_count() {
    let stop = Stop::RefusedStatement;
    let crash_first = DurableFixture::new().await;
    let run = crash_first.start_parent(b"{}").await;
    assert_eq!(
        wake_up_over_its_time_limit(&crash_first).await,
        WakeUpReleaseOutcome::Released
    );
    assert_eq!(
        wake_up_that_meets(&crash_first, stop).await,
        FailedWakeUpEnd::DueAgain(stop.cause())
    );
    let left = Left::by_the_wake_ups_of(&crash_first, run).await;
    assert_eq!((left.crash_count, left.placement), (2, ISOLATED));
    assert_eq!(
        wake_up_that_meets(&crash_first, stop).await,
        FailedWakeUpEnd::Settled
    );
    let quarantined = WorkflowRunState::Quarantined;
    assert_quarantined_by_the_refusal(&crash_first, run, quarantined, "crash first").await;

    let crash_last = DurableFixture::new().await;
    let run = crash_last.start_parent(b"{}").await;
    for _refused in 1..CRASH_LIMIT {
        let _due_again = wake_up_that_meets(&crash_last, stop).await;
    }
    let left = Left::by_the_wake_ups_of(&crash_last, run).await;
    assert_eq!((left.crash_count, left.placement), (2, DECLARED));
    assert_eq!(
        wake_up_over_its_time_limit(&crash_last).await,
        WakeUpReleaseOutcome::Quarantined
    );
    assert_eq!(
        crash_last.read_run_state_and_quarantine(run).await,
        (
            quarantined.to_db_code(),
            Some(QuarantineReason::WakeUpCrashLimitReached.to_db_code())
        )
    );
}

/// The begin gave the count, so the decision below the limit asks the database
/// nothing. The same wake-up at the limit sends the quarantine, which shows that
/// the pool counts the statements of the decision.
#[tokio::test]
async fn the_decision_below_the_crash_limit_sends_no_statement() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let before = fx.pool.sent_by_name().so_far();

    let below = end_at(&fx, &begun, CRASH_LIMIT, &a_broken_row()).await;

    let sent = fx.pool.sent_by_name().since(&before);
    assert_eq!(
        below,
        FailedWakeUpEnd::DueAgain(EngineStopCause::RecordUnreadable)
    );
    assert!(sent.is_empty(), "{sent:?}");
    let at_the_limit = end_at(&fx, &begun, 1, &a_broken_row()).await;
    assert_eq!(at_the_limit, FailedWakeUpEnd::Settled);
    let sent = fx.pool.sent_by_name().since(&before);
    assert!(sent.contains_key("quarantine_workflow_run"), "{sent:?}");
}

/// Starts a run and refuses a statement in `failures_before` of its wake-ups and
/// in the next one, which stays begun. The begin of that wake-up gives the count
/// `failures_before`.
async fn run_that_fails_again(
    fx: &DurableFixture,
    failures_before: i16,
) -> (Uuid, BegunWakeUp, BrokerError) {
    let stop = Stop::RefusedStatement;
    let run = fx.start_parent(b"{}").await;
    for _failure in 0..failures_before {
        assert_eq!(
            wake_up_that_meets(fx, stop).await,
            FailedWakeUpEnd::DueAgain(stop.cause())
        );
    }
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert_eq!(begun.wake_up_crash_count, failures_before);
    let error = stop.error_of(fx, &begun).await;
    (run, begun, error)
}

/// Ends `begun`, which is at `crash_limit` by the count of its begin, and asserts
/// that the database was asked, and that it left the run due again. Then the
/// wake-up is released with the refused statement.
async fn the_database_finds_it_below(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    crash_limit: i16,
    error: &BrokerError,
) {
    let refused = EngineStopCause::DatabaseStatementRefused;
    let before = fx.pool.sent_by_name().so_far();
    let end = end_at(fx, begun, crash_limit, error).await;
    let sent = fx.pool.sent_by_name().since(&before);
    assert!(sent.contains_key("quarantine_workflow_run"), "{sent:?}");
    assert_eq!(end, FailedWakeUpEnd::DueAgain(refused));
    assert_eq!(
        release_as(fx, begun, refused.seat_end()).await,
        WakeUpReleaseOutcome::Released
    );
    move_the_clock(fx).await;
}

/// An ending that comes while the wake-up runs wins over the crash limit: the
/// wake-up ran the code of the run, which the ending does not run, so its failure
/// does not count. A failure of a wake-up of the ending counts. The run ends as
/// cancelled.
#[tokio::test]
async fn an_ending_that_came_during_a_wake_up_wins_over_its_crash_limit() {
    for (failures_before, crash_limit) in [(2, CRASH_LIMIT), (0, 1)] {
        let fx = DurableFixture::new().await;
        let (run, begun, error) = run_that_fails_again(&fx, failures_before).await;
        cancel(&fx, run).await;

        the_database_finds_it_below(&fx, &begun, crash_limit, &error).await;

        let left = Left::by_the_wake_ups_of(&fx, run).await;
        assert_eq!(left.crash_count, 0, "{failures_before}");
        assert_eq!(
            left.ends.last(),
            Some(&SeatEndCode::DatabaseStatementRefused),
            "{failures_before}"
        );
        assert_eq!(
            fx.read_run_state_and_quarantine(run).await,
            (WorkflowRunState::Ending.to_db_code(), None)
        );
        let stop = Stop::UnreadableRecord;
        assert_eq!(
            wake_up_that_meets(&fx, stop).await,
            FailedWakeUpEnd::DueAgain(stop.cause())
        );
        assert_eq!(Left::by_the_wake_ups_of(&fx, run).await.crash_count, 1);

        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let options = DurableRunOptions::for_test_url(fx.db.url());
        let ended = turn_of(&fx, &begun, &options, runs_no_code).await;
        assert!(
            matches!(ended, Ok(DurableTurnOutcome::Cancelled { .. })),
            "{ended:?}"
        );
        assert_eq!(
            fx.read_run_state_and_quarantine(run).await,
            (WorkflowRunState::Cancelled.to_db_code(), None)
        );
    }
}

/// A resume sets the crash count to 0 while a wake-up runs. The count that the
/// begin gave is old then, so the failure of the wake-up is the first one that
/// counts.
#[tokio::test]
async fn a_resume_during_a_wake_up_starts_the_crash_count_again() {
    let fx = DurableFixture::new().await;
    let (run, begun, error) = run_that_fails_again(&fx, 2).await;
    command(&fx, run, WorkflowRunCommandAction::Pause).await;
    command(&fx, run, WorkflowRunCommandAction::Resume).await;

    the_database_finds_it_below(&fx, &begun, CRASH_LIMIT, &error).await;

    assert_eq!(
        fx.read_run_state_and_quarantine(run).await,
        (WorkflowRunState::Active.to_db_code(), None)
    );
    assert_eq!(
        Left::by_the_wake_ups_of(&fx, run).await,
        Left {
            crash_count: 1,
            placement: DECLARED,
            ends: vec![SeatEndCode::DatabaseStatementRefused; 3],
        }
    );
}
