//! Tests of the work that a durable body leaves on its host. The wake-up is
//! over when that work ended. An end after which the same work can start again
//! is written then, and so is the end of a run that a command stopped. The end
//! that a body gives its run is written at once. Code that the body left behind
//! does not use its context any more. Each test runs the engine's production path
//! (`run_hosted_wake_up`) on PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use super::host_contract_tests::{
    begin, echo_request, hosted_without_steps, journal, or_pend, quarantine_of,
};
use super::linger::{LingerWait, LingerWindow};
use super::return_settle_tests::{operator_command, CANCEL};
use super::tests::DurableFixture;
use super::{
    run_hosted_wake_up, DurableBodyError, DurableBodyResult, DurableRunOptions,
    DurableSuspendReason, DurableTurnEnd, DurableTurnOutcome,
};
use crate::durable::wake_up::{
    record_wake_up_crash_or_quarantine, WakeUpCrashRecordRequest, WakeUpFailureKind, WakeUpPolicy,
};
use crate::durable_test_support::hooks_run_by_id::hooked_harness;
use crate::host::running_body::run_work::{current_run, run_task_attempt, HostWork};
use crate::host::running_body::wake_up_host::{
    BodyHosting, HostedWakeUp, PostgresWakeUpCommitter, WakeUpBodyDecision, WakeUpBodyPlace,
    WakeUpHost, WakeUpSeatKind, WakeUpTurnContext, WakeUpTurnOutcome,
};
use crate::host::running_body::wake_up_report::WakeUpPhase;
use crate::host::{
    DurableBody, DurableBodyFuture, DurableContextHandle, DurableSuspendToken, HostBodyEnd,
};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{
    ChildProcessExitKind, QuarantineReason, SeatEndCode, WorkflowRunState,
};
use perennial_core_model::core::task::TaskAttemptRefused;
use perennial_core_model::refusal::BoundedText;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::stored_run::DurableStepKind;
use perennial_core_store::workflow_engine::unbegun_wake_up::{
    BegunWakeUp, StepsRecorded, WakeUpExitFacts, WakeUpReleaseOutcome,
};

/// The cancel grace of the wake-ups whose left code ends by itself: longer than
/// that code runs, also on a loaded host.
const LONG_GRACE: Duration = Duration::from_secs(30);

/// How long left code runs after its body ended.
const LEFT_CODE_RUNS: Duration = Duration::from_millis(500);

/// When a test stops a wake-up that waits for left code: long after its body
/// ended, also on a loaded host.
const STOPPED_AFTER: Duration = Duration::from_secs(3);

/// The bound of a wake-up that must end: a defect shows as a failed test, not
/// as a test that never ends.
const WAKE_UP_ENDS_WITHIN: Duration = Duration::from_secs(60);

/// The time limit of a wake-up whose left code never ends.
const TIME_LIMIT: Duration = Duration::from_secs(2);

/// The cancel grace of such a wake-up. The grace and the cancel rounds are over
/// long before its time limit.
const SHORT_GRACE: Duration = Duration::from_millis(200);

/// How long a stopped body goes on: [`SHORT_GRACE`] and the cancel rounds are over
/// long before.
const GOES_ON_FOR: Duration = Duration::from_secs(2);

/// When a body raises late in a wake-up with [`TIME_LIMIT`] and [`LATE_GRACE`]: the
/// grace of the code that it left would end after that limit.
const RAISES_LATE_AFTER: Duration = Duration::from_millis(500);

/// See [`RAISES_LATE_AFTER`].
const LATE_GRACE: Duration = Duration::from_secs(3);

/// The time slice of a wake-up that waits for left code for longer.
const TIME_SLICE: Duration = Duration::from_millis(200);

/// How the body of a wake-up ends.
#[derive(Debug, Clone, Copy)]
enum BodyEnds {
    Returns,
    ReturnsAFailure,
    ReturnsANewSegment,
    Yields,
    /// The host of the body tells the error that the body raised.
    Raises,
    /// As [`Self::Raises`], [`RAISES_LATE_AFTER`] after its start.
    RaisesLate,
    Panics,
    /// The blocking body of a Rust program unwinds with the token.
    SuspendsWithTheToken,
    /// The host of the body tells the suspend when its body unwound.
    SuspendsAndTheHostTellsIt,
    /// The async body of a Rust program stays pending.
    SuspendsAndStaysPending,
}

impl BodyEnds {
    async fn of(self, ctx: DurableContextHandle) -> Result<DurableBodyResult, DurableBodyError> {
        match self {
            Self::Returns => Ok(completed()),
            Self::ReturnsAFailure => Ok(DurableBodyResult::Failed {
                error_code: "APP_DECLARED_ERR".to_owned(),
                error_message: None,
                error_data: None,
            }),
            Self::ReturnsANewSegment => ctx.new_segment(b"{}".to_vec(), None),
            Self::Yields => Ok(DurableBodyResult::Yield),
            Self::Raises => raises(ctx).await,
            Self::RaisesLate => {
                tokio::time::sleep(RAISES_LATE_AFTER).await;
                raises(ctx).await
            }
            Self::Panics => std::panic::resume_unwind(Box::new("the body broke")),
            Self::SuspendsWithTheToken => {
                let _suspended = ctx.run_step(echo_request()).await;
                std::panic::resume_unwind(Box::new(DurableSuspendToken))
            }
            Self::SuspendsAndTheHostTellsIt => {
                let _suspended = ctx.run_step(echo_request()).await;
                ctx.settle_body_end(HostBodyEnd::Suspended).await
            }
            Self::SuspendsAndStaysPending => {
                let _outcome = or_pend(ctx.run_step(echo_request()).await).await?;
                Ok(completed())
            }
        }
    }

    /// Whether `outcome` is the end of a wake-up whose body ended so.
    fn gives(self, outcome: &DurableTurnOutcome) -> bool {
        match self {
            Self::Returns => matches!(outcome, DurableTurnOutcome::Completed { .. }),
            Self::ReturnsAFailure => matches!(outcome, DurableTurnOutcome::Failed { .. }),
            Self::ReturnsANewSegment => matches!(outcome, DurableTurnOutcome::NewSegment { .. }),
            Self::Yields => matches!(outcome, DurableTurnOutcome::Yield { .. }),
            Self::Raises | Self::RaisesLate | Self::Panics => matches!(
                outcome,
                DurableTurnOutcome::Quarantined {
                    reason: QuarantineReason::WorkflowCodeRaised,
                    ..
                }
            ),
            Self::SuspendsWithTheToken
            | Self::SuspendsAndTheHostTellsIt
            | Self::SuspendsAndStaysPending => {
                matches!(outcome, DurableTurnOutcome::Suspend { .. })
            }
        }
    }
}

fn completed() -> DurableBodyResult {
    DurableBodyResult::Completed(b"\"ok\"".to_vec())
}

/// The end of a body whose host tells the error that the body raised.
async fn raises(ctx: DurableContextHandle) -> Result<DurableBodyResult, DurableBodyError> {
    ctx.settle_body_end(HostBodyEnd::Raised {
        error_type: BoundedText::new("ValueError"),
        message: BoundedText::new("the order is gone"),
    })
    .await
}

/// What the database says of a run and of the claim of its wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RunNow {
    state: i16,
    is_claimed: bool,
    /// The records of ended wake-ups.
    ended_wake_ups: i64,
    /// The task runs of its run end hooks: the end of the run starts them.
    hook_runs: i64,
}

impl RunNow {
    /// A run in the state `state` whose wake-up wrote its end.
    fn after_the_end(state: WorkflowRunState) -> Self {
        Self {
            state: state.to_db_code(),
            is_claimed: false,
            ended_wake_ups: 1,
            hook_runs: 0,
        }
    }

    /// A run whose wake-up holds its claim and wrote no end.
    fn before_the_end() -> Self {
        Self {
            state: WorkflowRunState::Active.to_db_code(),
            is_claimed: true,
            ended_wake_ups: 0,
            hook_runs: 0,
        }
    }

    async fn read(url: &str, run: Uuid) -> Self {
        let client = perennial_core_store::test_support::connect(url).await;
        let row = client
            .query_one(
                "SELECT r.state, \
                     EXISTS (SELECT 1 FROM perennial.perennial_wake_up_queue q \
                             WHERE q.workflow_run_id = r.id AND q.state = 2), \
                     (SELECT count(*) FROM perennial.perennial_workflow_run_wake_ups w \
                      WHERE w.workflow_run_id = r.id), \
                     (SELECT count(*) FROM perennial.perennial_task_runs t \
                      WHERE t.workflow_run_id = r.id AND t.origin = 6) \
                 FROM perennial.perennial_workflow_runs r WHERE r.id = $1",
                &[&run],
            )
            .await
            .expect("read the run");
        Self {
            state: row.get(0),
            is_claimed: row.get(1),
            ended_wake_ups: row.get(2),
            hook_runs: row.get(3),
        }
    }
}

/// A piece of code of the host that belongs to the current wake-up.
fn host_code() -> HostWork {
    current_run()
        .expect("a durable body is code of its wake-up")
        .register_host_work("host code")
        .expect("the wake-up takes work")
}

/// Code that a body leaves behind. It runs for `runs_for`, also after a cancel,
/// notes what the database says of the run, and ends.
#[derive(Clone)]
struct LeftCode {
    url: String,
    run: Uuid,
    runs_for: Duration,
    at_its_end: Arc<Mutex<Option<RunNow>>>,
}

impl LeftCode {
    /// Code of the run `run` of the database `url` that runs for
    /// [`LEFT_CODE_RUNS`].
    fn of(url: &str, run: Uuid) -> Self {
        Self {
            url: url.to_owned(),
            run,
            runs_for: LEFT_CODE_RUNS,
            at_its_end: Arc::new(Mutex::new(None)),
        }
    }

    /// Starts the code. The body of a wake-up calls it.
    fn start(&self) {
        let piece = host_code();
        let code = self.clone();
        let _runs_on = tokio::spawn(async move {
            tokio::time::sleep(code.runs_for).await;
            let now = RunNow::read(&code.url, code.run).await;
            *code.at_its_end.lock().expect("the note") = Some(now);
            piece.end();
        });
    }

    /// What the database said when the code ended; `None` while it runs.
    fn at_its_end(&self) -> Option<RunNow> {
        *self.at_its_end.lock().expect("the note")
    }
}

/// A body that starts `left` and then ends by `ends`.
fn body_that_leaves(left: &LeftCode, ends: BodyEnds) -> impl DurableBody {
    let left = left.clone();
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let left = left.clone();
        Box::pin(async move {
            left.start();
            ends.of(ctx).await
        })
    }
}

fn options(fx: &DurableFixture) -> DurableRunOptions {
    DurableRunOptions {
        cancel_grace: LONG_GRACE,
        ..DurableRunOptions::for_test_url(fx.db.url())
    }
}

async fn outcome_of(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    options: &DurableRunOptions,
    body: &dyn DurableBody,
) -> DurableTurnOutcome {
    let run = run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        begun,
        options,
        hosted_without_steps(),
        body,
    );
    tokio::time::timeout(WAKE_UP_ENDS_WITHIN, run)
        .await
        .expect("the wake-up ends")
        .expect("the wake-up runs")
        .outcome
}

/// Runs a wake-up whose body leaves code and ends by `ends`. Gives what the
/// database said when that code ended: the wake-up is over after it.
async fn run_when_the_left_code_ended(ends: BodyEnds) -> RunNow {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let left = LeftCode::of(fx.db.url(), run);
    let body = body_that_leaves(&left, ends);
    let outcome = outcome_of(&fx, &begin(&fx).await, &options(&fx), &body).await;
    assert!(ends.gives(&outcome), "{ends:?}: {outcome:?}");
    left.at_its_end()
        .unwrap_or_else(|| panic!("{ends:?}: the wake-up is over while the left code runs"))
}

/// The end that a body gives its run does not wait for the code that the body
/// left: that code finds the run ended. The wake-up is over after it.
#[tokio::test]
async fn the_end_of_a_run_is_written_beside_the_code_that_its_body_left() {
    for (ends, state) in [
        (BodyEnds::Returns, WorkflowRunState::Completed),
        (BodyEnds::ReturnsAFailure, WorkflowRunState::Failed),
    ] {
        assert_eq!(
            run_when_the_left_code_ended(ends).await,
            RunNow::after_the_end(state),
            "{ends:?}"
        );
    }
}

/// After these ends the next wake-up of the run can start at once, on each
/// worker: the wake-up holds its claim until the left code ended.
#[tokio::test]
async fn an_end_before_the_next_wake_up_is_written_after_the_code_that_the_body_left() {
    for ends in [
        BodyEnds::ReturnsANewSegment,
        BodyEnds::Yields,
        BodyEnds::SuspendsWithTheToken,
        BodyEnds::SuspendsAndTheHostTellsIt,
        BodyEnds::SuspendsAndStaysPending,
    ] {
        assert_eq!(
            run_when_the_left_code_ended(ends).await,
            RunNow::before_the_end(),
            "{ends:?}"
        );
    }
}

/// An operator can let a quarantined run go on: its quarantine is written after
/// the left code ended.
#[tokio::test]
async fn a_quarantine_is_written_after_the_code_that_the_body_left() {
    for ends in [BodyEnds::Raises, BodyEnds::Panics] {
        assert_eq!(
            run_when_the_left_code_ended(ends).await,
            RunNow::before_the_end(),
            "{ends:?}"
        );
    }
}

/// A lingering wake-up runs its body again in the same process: the second run
/// starts after the code that the first one left, and holds work of its own.
#[tokio::test]
async fn a_lingering_wake_up_runs_its_body_again_after_the_code_that_the_first_run_left() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = begin(&fx).await;
    let left = LeftCode::of(fx.db.url(), run);
    let open = DurableRunOptions {
        linger: LingerWindow::open_for(WAKE_UP_ENDS_WITHIN),
        ..options(&fx)
    };
    let body = body_that_leaves(&left, BodyEnds::SuspendsAndStaysPending);
    let first = outcome_of(&fx, &begun, &open, &body).await;
    assert!(
        matches!(
            first,
            DurableTurnOutcome::Lingering {
                wait: LingerWait::AwaitedInFlight { .. },
                ..
            }
        ),
        "{first:?}"
    );
    assert_eq!(left.at_its_end(), Some(RunNow::before_the_end()));

    let again = LeftCode::of(fx.db.url(), run);
    let body = body_that_leaves(&again, BodyEnds::SuspendsAndStaysPending);
    let second = outcome_of(&fx, &begun, &options(&fx), &body).await;
    assert!(
        matches!(second, DurableTurnOutcome::Suspend { .. }),
        "{second:?}"
    );
    assert_eq!(again.at_its_end(), Some(RunNow::before_the_end()));
}

/// A body that leaves nothing: the wake-up waits for nothing. The body is code
/// of its wake-up, and no attempt.
#[tokio::test]
async fn a_wake_up_whose_body_left_nothing_waits_for_nothing() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let body = |_ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            host_code().end();
            assert_eq!(run_task_attempt(), Err(TaskAttemptRefused::NotInARun));
            Ok(completed())
        })
    };
    let begun = begin(&fx).await;
    let started = Instant::now();
    let outcome = outcome_of(&fx, &begun, &options(&fx), &body).await;
    assert!(matches!(outcome, DurableTurnOutcome::Completed { .. }));
    assert!(started.elapsed() < LONG_GRACE / 2);
}

/// The time limit of the wake-up, and a stop of its worker, end the grace of the
/// left code: it is asked to stop at once. The wait is code of the run.
#[tokio::test]
async fn a_stop_of_the_wake_up_ends_the_grace_of_the_left_code() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let options = options(&fx);
    let (stop, phase) = (options.cancel.clone(), options.phase.clone());
    let phase_at_the_stop = Arc::new(Mutex::new(None));
    let note = Arc::clone(&phase_at_the_stop);
    let body = move |_ctx: DurableContextHandle| -> DurableBodyFuture {
        let (stop, phase, note) = (stop.clone(), phase.clone(), Arc::clone(&note));
        Box::pin(async move {
            let piece = host_code();
            let _code = tokio::spawn(async move {
                let _rounds = piece.stop_round_after(0).await;
                piece.end();
            });
            let _stops = tokio::spawn(async move {
                tokio::time::sleep(STOPPED_AFTER).await;
                *note.lock().expect("the note") = Some(phase.current());
                stop.cancel();
            });
            Ok(completed())
        })
    };
    let begun = begin(&fx).await;
    let started = Instant::now();
    let outcome = outcome_of(&fx, &begun, &options, &body).await;
    assert!(matches!(outcome, DurableTurnOutcome::Completed { .. }));
    let took = started.elapsed();
    assert!(
        (STOPPED_AFTER..LONG_GRACE / 2).contains(&took),
        "the left code was asked after {took:?}"
    );
    assert_eq!(
        *phase_at_the_stop.lock().expect("the note"),
        Some(WakeUpPhase::ReplayOrUserCode)
    );
}

// ---------------------------------------------------------------------------
// Left code that uses the context
// ---------------------------------------------------------------------------

/// The answer that left code got from its call.
type LateAnswer = Arc<Mutex<Option<DurableBodyError>>>;

/// Leaves code that calls `ctx` when its body ended, and notes the error.
fn leave_a_late_call(ctx: &DurableContextHandle, answer: &LateAnswer) {
    let piece = host_code();
    let (ctx, answer) = (ctx.clone(), Arc::clone(answer));
    let _code = tokio::spawn(async move {
        tokio::time::sleep(LEFT_CODE_RUNS).await;
        let error = ctx.new_id().await.err();
        *answer.lock().expect("the note") = error;
        piece.end();
    });
}

/// A body returns, and code that it left calls its context. The call gets an
/// error and records nothing, and the run goes on as the body ended.
#[tokio::test]
async fn a_call_of_code_that_a_returned_body_left_records_nothing() {
    for ends in [BodyEnds::ReturnsANewSegment, BodyEnds::Returns] {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let answer = LateAnswer::default();
        let late = Arc::clone(&answer);
        let body = move |ctx: DurableContextHandle| -> DurableBodyFuture {
            leave_a_late_call(&ctx, &late);
            Box::pin(ends.of(ctx))
        };
        let outcome = outcome_of(&fx, &begin(&fx).await, &options(&fx), &body).await;
        assert!(ends.gives(&outcome), "{ends:?}: {outcome:?}");
        let answer = answer.lock().expect("the note").take();
        assert!(
            matches!(answer, Some(DurableBodyError::LostClaim)),
            "{ends:?}: {answer:?}"
        );
        assert!(journal(&fx, run).await.is_empty(), "{ends:?}");
    }
}

/// Starts a call of `ctx` that runs for longer than [`LEFT_CODE_RUNS`], and
/// drops its awaitable.
async fn drop_a_call_that_runs(ctx: &DurableContextHandle) {
    let (locked, is_locked) = oneshot::channel();
    let holder = ctx.clone();
    let _holds = tokio::spawn(async move {
        let _context = holder.context().lock().await;
        let _told = locked.send(());
        tokio::time::sleep(LEFT_CODE_RUNS * 2).await;
    });
    is_locked.await.expect("the context is locked");
    let mut call = Box::pin(ctx.now());
    assert!(futures::poll!(call.as_mut()).is_pending(), "the call runs");
}

/// A body returns while a call runs whose awaitable it dropped, and code that it
/// left calls the context beside that call. It is no second call of the body:
/// the run completes, with the step of the call that ran.
#[tokio::test]
async fn a_late_call_beside_the_last_call_of_the_body_does_not_quarantine_the_run() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let answer = LateAnswer::default();
    let late = Arc::clone(&answer);
    let body = move |ctx: DurableContextHandle| -> DurableBodyFuture {
        leave_a_late_call(&ctx, &late);
        Box::pin(async move {
            drop_a_call_that_runs(&ctx).await;
            Ok(completed())
        })
    };
    let outcome = outcome_of(&fx, &begin(&fx).await, &options(&fx), &body).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Completed { .. }),
        "{outcome:?}"
    );
    let answer = answer.lock().expect("the note").take();
    assert!(
        matches!(answer, Some(DurableBodyError::LostClaim)),
        "{answer:?}"
    );
    let kinds: Vec<i16> = journal(&fx, run).await.iter().map(|step| step.1).collect();
    assert_eq!(kinds, [DurableStepKind::RecordedValue.to_db_code()]);
}

/// A value of the body that panics when the engine drops the body.
struct FileThatDoesNotClose;

impl Drop for FileThatDoesNotClose {
    fn drop(&mut self) {
        std::panic::resume_unwind(Box::new("the file did not close"));
    }
}

/// A destructor of a suspended body panics when the engine drops the body: the
/// body raised, and the run is quarantined.
#[tokio::test]
async fn a_panic_in_the_drop_of_a_suspended_body_quarantines_the_run() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let _file = FileThatDoesNotClose;
            BodyEnds::SuspendsAndStaysPending.of(ctx).await
        })
    };
    let outcome = outcome_of(&fx, &begin(&fx).await, &options(&fx), &body).await;
    assert!(BodyEnds::Panics.gives(&outcome), "{outcome:?}");
    let raised = QuarantineReason::WorkflowCodeRaised.to_db_code();
    assert_eq!(quarantine_of(&fx, run).await, (3, Some(raised)));
}

// ---------------------------------------------------------------------------
// Left code that never ends
// ---------------------------------------------------------------------------

/// The policy of a wake-up that does not linger, with the time limit `time_limit`
/// and the cancel grace `cancel_grace`.
fn policy_of(time_limit: Duration, cancel_grace: Duration) -> WakeUpPolicy {
    let (time_slice, linger) = (time_limit / 10, Duration::ZERO);
    WakeUpPolicy::new(time_limit, time_slice, linger, cancel_grace, 3).expect("a valid policy")
}

/// The wake-up `begun` on an isolated seat, with the policy `policy`.
fn hosted(begun: &BegunWakeUp, policy: WakeUpPolicy) -> HostedWakeUp {
    HostedWakeUp {
        dispatch: None,
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        seat_kind: WakeUpSeatKind::Alone,
        body_place: WakeUpBodyPlace::RuntimeTask,
        body_hosting: BodyHosting::RuntimeTasks,
        policy,
    }
}

/// The options of the engine in the turn `context` of the host of `hosted`.
fn options_in(context: &WakeUpTurnContext, hosted: &HostedWakeUp, url: &str) -> DurableRunOptions {
    DurableRunOptions {
        wake_up_time_limit: context.remaining_wake_up_time(),
        phase: context.phase.clone(),
        cancel: context.cancel.clone(),
        work_came: context.work_came.clone(),
        cancel_grace: hosted.policy.cancel_grace,
        linger: context.linger,
        steps_recorded_before: context.steps_recorded_before,
        ..DurableRunOptions::for_test_url(url)
    }
}

/// Runs the engine of `begun` with a body that leaves the endless code of
/// `kept` and ends by `ends`.
async fn engine_with_endless_code(
    pool: Arc<CorePool>,
    begun: BegunWakeUp,
    options: DurableRunOptions,
    kept: Arc<Mutex<Vec<HostWork>>>,
    ends: BodyEnds,
) -> WakeUpBodyDecision {
    let body = move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let kept = Arc::clone(&kept);
        Box::pin(async move {
            kept.lock().expect("the endless code").push(host_code());
            ends.of(ctx).await
        })
    };
    let code = hosted_without_steps();
    let log = StatementLog::Off;
    let report = run_hosted_wake_up(pool, log, &begun, &options, code, &body).await;
    panic!("the wake-up is over beside code that never ends: {report:?}")
}

/// Runs `begun` in its host with the policy `policy` and a body that leaves code
/// that never ends.
async fn turn_with_endless_code(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    policy: WakeUpPolicy,
    ends: BodyEnds,
) -> WakeUpTurnOutcome {
    let kept: Arc<Mutex<Vec<HostWork>>> = Arc::new(Mutex::new(Vec::new()));
    let committer = PostgresWakeUpCommitter::new(Arc::clone(&fx.pool), StatementLog::Off);
    let (_worker, mut control) = mpsc::channel(1);
    let hosted = hosted(begun, policy);
    WakeUpHost::run_turn(&hosted, &committer, &mut control, |context| {
        let options = options_in(&context, &hosted, fx.db.url());
        let (pool, kept) = (Arc::clone(&fx.pool), Arc::clone(&kept));
        engine_with_endless_code(pool, begun.clone(), options, kept, ends)
    })
    .await
    .expect("the turn has an outcome")
}

/// Writes the end of `begun` as the worker does, which killed the stuck child.
async fn settle_the_killed_child(fx: &DurableFixture, begun: &BegunWakeUp) -> WakeUpReleaseOutcome {
    let killed = WakeUpExitFacts::new(ChildProcessExitKind::OsSignal, Some(9))
        .expect("an exit by a signal carries its number");
    let request = WakeUpCrashRecordRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        crash_limit: 3,
        failure: WakeUpFailureKind::BlamedCrash {
            ended_how: SeatEndCode::StuckChildKilled,
            exit: Some(killed),
            steps_recorded: StepsRecorded::CountFromJournal,
            next_due_at: None,
            next_route_id: None,
        },
    };
    record_wake_up_crash_or_quarantine(&fx.pool, StatementLog::Off, &request)
        .await
        .expect("the write of the worker runs")
}

/// Code that a body left never ends: the host reports the wake-up as stuck, and
/// the worker kills its child. Such code never holds back the end that a body gave
/// its run or the cause of a quarantine, and the worker then finds the wake-up over
/// and writes nothing. The end of a wake-up that suspends is not written, and the
/// worker writes the lost wake-up.
#[tokio::test]
async fn code_that_never_ends_costs_the_child_and_not_the_end_of_the_run() {
    let quarantined = RunNow::after_the_end(WorkflowRunState::Quarantined);
    let ended = RunNow::after_the_end(WorkflowRunState::Completed);
    let over = WakeUpReleaseOutcome::WakeUpAbsent;
    let lost = RunNow {
        is_claimed: false,
        ended_wake_ups: 1,
        ..RunNow::before_the_end()
    };
    for (ends, at_the_report, worker_finds, after_the_worker) in [
        (BodyEnds::Returns, ended, over, ended),
        (BodyEnds::Raises, quarantined, over, quarantined),
        (
            BodyEnds::SuspendsAndStaysPending,
            RunNow::before_the_end(),
            WakeUpReleaseOutcome::Released,
            lost,
        ),
    ] {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let begun = begin(&fx).await;
        let policy = policy_of(TIME_LIMIT, SHORT_GRACE);
        match turn_with_endless_code(&fx, &begun, policy, ends).await {
            WakeUpTurnOutcome::Stuck(stuck) => {
                assert_eq!(stuck.phase, WakeUpPhase::ReplayOrUserCode, "{ends:?}");
            }
            other @ (WakeUpTurnOutcome::Ended { .. } | WakeUpTurnOutcome::EnginePanicked(_)) => {
                panic!("{ends:?}: {other:?}")
            }
        }
        let url = fx.db.url();
        assert_eq!(RunNow::read(url, run).await, at_the_report, "{ends:?}");
        let found = settle_the_killed_child(&fx, &begun).await;
        assert_eq!(found, worker_finds, "{ends:?}");
        assert_eq!(RunNow::read(url, run).await, after_the_worker, "{ends:?}");
    }
}

/// The engine tells that the run has its end before it waits for the code that the
/// body left. A wake-up that suspends has no such end to tell.
#[tokio::test]
async fn the_engine_tells_the_end_of_the_run_before_it_waits_for_the_left_code() {
    for (ends, has_its_end) in [
        (BodyEnds::Returns, true),
        (BodyEnds::SuspendsAndStaysPending, false),
    ] {
        let fx = DurableFixture::new().await;
        let _run = fx.start_parent(b"{}").await;
        let begun = begin(&fx).await;
        let options = DurableRunOptions {
            cancel_grace: SHORT_GRACE,
            ..options(&fx)
        };
        let note = options.run_end.clone();
        let kept = Arc::new(Mutex::new(Vec::new()));
        let (pool, code) = (Arc::clone(&fx.pool), Arc::clone(&kept));
        let engine = engine_with_endless_code(pool, begun, options, code, ends);
        let waited = tokio::time::timeout(TIME_LIMIT, engine).await;
        assert!(waited.is_err(), "{ends:?}: the left code never ends");
        assert_eq!(note.run_has_its_end(), has_its_end, "{ends:?}");
    }
}

/// A body raises so late that the grace of the code that it left would end after the
/// time limit. That grace ends before the limit, so the cancel rounds are over in time,
/// and the cause of the quarantine is written before the host gives up.
#[tokio::test]
async fn the_cause_of_a_late_raise_is_written_beside_code_that_never_ends() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = begin(&fx).await;
    let policy = policy_of(TIME_LIMIT, LATE_GRACE);
    let outcome = turn_with_endless_code(&fx, &begun, policy, BodyEnds::RaisesLate).await;
    assert!(
        matches!(outcome, WakeUpTurnOutcome::Stuck(_)),
        "{outcome:?}"
    );
    let raised = QuarantineReason::WorkflowCodeRaised.to_db_code();
    assert_eq!(quarantine_of(&fx, run).await, (3, Some(raised)));
}

// ---------------------------------------------------------------------------
// A run that an operator cancels while its body runs
// ---------------------------------------------------------------------------

/// Starts the code with which a stopped body goes on.
type GoesOn = Arc<dyn Fn() + Send + Sync>;

/// A body whose run the operator cancels while it runs. Its next call stops it. The
/// body catches that stop and goes on with `goes_on`, as the code of a host language
/// can: the engine drops the future of the body, and that code is still code of the
/// wake-up.
fn body_of_a_cancelled_run(
    pool: &Arc<CorePool>,
    begun: &BegunWakeUp,
    goes_on: GoesOn,
) -> Arc<dyn DurableBody> {
    let pool = Arc::clone(pool);
    let (run, class) = (begun.workflow_run_id, begun.retention_class_id);
    Arc::new(move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let (pool, goes_on) = (Arc::clone(&pool), Arc::clone(&goes_on));
        Box::pin(async move {
            operator_command(&pool, run, class, CANCEL).await;
            let stop = ctx.new_id().await.err();
            assert!(
                matches!(
                    &stop,
                    Some(DurableBodyError::Suspend(signal))
                        if signal.reason == DurableSuspendReason::StopPending
                ),
                "{stop:?}"
            );
            goes_on();
            std::future::pending::<Result<DurableBodyResult, DurableBodyError>>().await
        })
    })
}

/// Runs `begun` in its host with the code `body` and the policy `policy`, and gives
/// the host the end of the engine, as a child does.
async fn turn_of(
    pool: &Arc<CorePool>,
    url: &str,
    begun: &BegunWakeUp,
    body: &Arc<dyn DurableBody>,
    policy: WakeUpPolicy,
) -> WakeUpTurnOutcome {
    let committer = PostgresWakeUpCommitter::new(Arc::clone(pool), StatementLog::Off);
    let (_worker, mut control) = mpsc::channel(1);
    let hosted = hosted(begun, policy);
    WakeUpHost::run_turn(&hosted, &committer, &mut control, |context| {
        let options = options_in(&context, &hosted, url);
        let (pool, begun, body) = (Arc::clone(pool), begun.clone(), Arc::clone(body));
        async move {
            let code = hosted_without_steps();
            let log = StatementLog::Off;
            let report = run_hosted_wake_up(pool, log, &begun, &options, code, body.as_ref())
                .await
                .expect("the wake-up runs");
            match report.outcome.to_turn_end() {
                DurableTurnEnd::CommittedByEngine(decision)
                | DurableTurnEnd::Lingering(decision) => decision,
                DurableTurnEnd::NotReached => panic!("the engine reached no end: {report:?}"),
            }
        }
    })
    .await
    .expect("the turn has an outcome")
}

/// The body of a wake-up that must run no code of its function.
fn runs_no_code(_ctx: DurableContextHandle) -> DurableBodyFuture {
    panic!("a run in its ending runs no code of its function")
}

/// A run in its ending whose wake-up holds its claim and wrote no end.
fn ending_beside_its_body() -> RunNow {
    RunNow {
        state: WorkflowRunState::Ending.to_db_code(),
        ..RunNow::before_the_end()
    }
}

/// The body of a cancelled run goes on for longer than its cancel grace. Its wake-up
/// gives its claim back after the body, and the next wake-up ends the run. Only then
/// the end hook starts: a hook can undo the work of the body.
#[tokio::test]
async fn a_cancelled_run_ends_and_starts_its_hook_after_the_body_that_goes_on() {
    let h = hooked_harness().await;
    let run = h.start_graph("dur.with_hooks", 1, b"{}").await;
    let begun = h.begin_next_wake_up_of("dur.with_hooks").await;
    let url = h.db.url();
    let left = LeftCode {
        runs_for: GOES_ON_FOR,
        ..LeftCode::of(url, run)
    };
    let code = left.clone();
    let body = body_of_a_cancelled_run(&h.pool, &begun, Arc::new(move || code.start()));
    let policy = policy_of(WAKE_UP_ENDS_WITHIN, SHORT_GRACE);
    let outcome = turn_of(&h.pool, url, &begun, &body, policy).await;
    assert!(
        matches!(outcome, WakeUpTurnOutcome::Ended { .. }),
        "{outcome:?}"
    );
    assert_eq!(left.at_its_end(), Some(ending_beside_its_body()));
    let given_back = RunNow::after_the_end(WorkflowRunState::Ending);
    assert_eq!(RunNow::read(url, run).await, given_back);

    let next = h.begin_next_wake_up_of("dur.with_hooks").await;
    let no_code: Arc<dyn DurableBody> = Arc::new(runs_no_code);
    let outcome = turn_of(&h.pool, url, &next, &no_code, policy).await;
    assert!(
        matches!(outcome, WakeUpTurnOutcome::Ended { .. }),
        "{outcome:?}"
    );
    let ended = RunNow {
        ended_wake_ups: 2,
        hook_runs: 1,
        ..RunNow::after_the_end(WorkflowRunState::Cancelled)
    };
    assert_eq!(RunNow::read(url, run).await, ended);
    h.teardown().await;
}

/// The operator cancels a run while its body runs, and the body then gives an end of
/// its own. The end of the run stays the one of the cancel, so it waits for the code
/// that the body left, whatever the body gave.
#[tokio::test]
async fn a_cancelled_run_ends_after_the_left_code_whatever_end_its_body_gave() {
    for ends in [
        BodyEnds::Returns,
        BodyEnds::ReturnsAFailure,
        BodyEnds::Raises,
    ] {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let begun = begin(&fx).await;
        let left = LeftCode {
            runs_for: GOES_ON_FOR,
            ..LeftCode::of(fx.db.url(), run)
        };
        let (pool, class, code) = (Arc::clone(&fx.pool), fx.wf_rc_id, left.clone());
        let body = move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let (pool, code) = (Arc::clone(&pool), code.clone());
            Box::pin(async move {
                code.start();
                operator_command(&pool, run, class, CANCEL).await;
                ends.of(ctx).await
            })
        };
        let short = DurableRunOptions {
            cancel_grace: SHORT_GRACE,
            ..options(&fx)
        };
        let outcome = outcome_of(&fx, &begun, &short, &body).await;
        assert!(
            matches!(outcome, DurableTurnOutcome::Cancelled { .. }),
            "{ends:?}: {outcome:?}"
        );
        assert_eq!(
            left.at_its_end(),
            Some(ending_beside_its_body()),
            "{ends:?}"
        );
    }
}

/// The body of a cancelled run goes on for ever. The run does not end beside it: the
/// host reports the wake-up as stuck, and the worker kills its child. The next
/// wake-up runs no code and ends the run.
#[tokio::test]
async fn a_cancelled_run_whose_body_never_ends_ends_after_the_kill_of_its_child() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = begin(&fx).await;
    let url = fx.db.url();
    let kept: Arc<Mutex<Vec<HostWork>>> = Arc::new(Mutex::new(Vec::new()));
    let endless = Arc::clone(&kept);
    let goes_on: GoesOn =
        Arc::new(move || endless.lock().expect("the endless code").push(host_code()));
    let body = body_of_a_cancelled_run(&fx.pool, &begun, goes_on);
    let policy = policy_of(TIME_LIMIT, SHORT_GRACE);
    let outcome = turn_of(&fx.pool, url, &begun, &body, policy).await;
    let WakeUpTurnOutcome::Stuck(stuck) = &outcome else {
        panic!("the body never ends: {outcome:?}");
    };
    assert_eq!(stuck.phase, WakeUpPhase::ReplayOrUserCode);
    assert_eq!(RunNow::read(url, run).await, ending_beside_its_body());

    let found = settle_the_killed_child(&fx, &begun).await;
    assert_eq!(found, WakeUpReleaseOutcome::Released);
    let outcome = outcome_of(&fx, &begin(&fx).await, &options(&fx), &runs_no_code).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Cancelled { .. }),
        "{outcome:?}"
    );
    let ended = RunNow {
        ended_wake_ups: 2,
        ..RunNow::after_the_end(WorkflowRunState::Cancelled)
    };
    assert_eq!(RunNow::read(url, run).await, ended);
}

// ---------------------------------------------------------------------------
// A wait that takes the rest of the time slice
// ---------------------------------------------------------------------------

/// A body that awaits a queued step. Its first run leaves a piece of host code in
/// `kept`. It counts its runs in `runs`.
fn body_that_awaits_a_step(
    kept: &Arc<Mutex<Vec<HostWork>>>,
    runs: &Arc<AtomicUsize>,
) -> Arc<dyn DurableBody> {
    let (kept, runs) = (Arc::clone(kept), Arc::clone(runs));
    Arc::new(move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let kept = Arc::clone(&kept);
        let is_first = runs.fetch_add(1, Ordering::SeqCst) == 0;
        Box::pin(async move {
            if is_first {
                kept.lock().expect("the left code").push(host_code());
            }
            BodyEnds::SuspendsAndStaysPending.of(ctx).await
        })
    })
}

/// Waits until a queued step of `run` can be claimed.
async fn until_a_step_waits(url: &str, run: Uuid) {
    let client = perennial_core_store::test_support::connect(url).await;
    loop {
        let waits: bool = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM perennial.perennial_attempt_queue \
                 WHERE workflow_run_id = $1 AND state = 1)",
                &[&run],
            )
            .await
            .expect("read the queue")
            .get(0);
        if waits {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A wake-up may linger, and the step that its body awaits ends while it waits for the
/// code that the body left. That wait takes the rest of its time slice. The wake-up
/// suspends then: a second run of the body in it would have only the rest of its time.
/// The next wake-up has its whole time.
#[tokio::test]
async fn a_wake_up_that_waited_past_its_time_slice_does_not_run_its_body_again() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = begin(&fx).await;
    let url = fx.db.url();
    let kept: Arc<Mutex<Vec<HostWork>>> = Arc::new(Mutex::new(Vec::new()));
    let runs = Arc::new(AtomicUsize::new(0));
    let body = body_that_awaits_a_step(&kept, &runs);
    let (limit, linger) = (WAKE_UP_ENDS_WITHIN, TIME_SLICE);
    let policy =
        WakeUpPolicy::new(limit, TIME_SLICE, linger, SHORT_GRACE, 3).expect("a valid policy");
    let the_step_ends = async {
        tokio::time::timeout(WAKE_UP_ENDS_WITHIN, until_a_step_waits(url, run))
            .await
            .expect("the step of the body gets into the queue");
        let _step = fx.complete_one_queued_task(b"\"done\"").await;
        tokio::time::sleep(TIME_SLICE * 2).await;
        for code in kept.lock().expect("the left code").drain(..) {
            code.end();
        }
    };
    let turn = turn_of(&fx.pool, url, &begun, &body, policy);
    let (outcome, ()) = tokio::join!(turn, the_step_ends);
    let WakeUpTurnOutcome::Ended { frame, .. } = &outcome else {
        panic!("the wake-up has an end: {outcome:?}");
    };
    assert_eq!(frame.ended_how, SeatEndCode::Suspended.to_db_code());
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    let next = outcome_of(&fx, &begin(&fx).await, &options(&fx), body.as_ref()).await;
    assert!(BodyEnds::Returns.gives(&next), "{next:?}");
}
