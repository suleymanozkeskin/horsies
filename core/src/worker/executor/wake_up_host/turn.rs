//! The drive of one wake-up turn: the runs of the body, their exits, and the
//! final commit. [`super::WakeUpHost::run_turn`] calls [`drive_turn`].
//!
//! - One turn runs the body once, or again at a linger wake. Each run ends
//!   by the body's decision, by the time limit of the wake-up, by a cancel
//!   of the worker, or by a panic of the engine.
//! - The body is dropped, and its drop confirmed, before the final commit
//!   starts.
//! - A body, or work that the body left, that goes on after the time limit for
//!   longer than the cancel grace ends the turn with the stuck frame. The host
//!   commits nothing then. The engine can have committed the end of the run
//!   before: the worker then finds the wake-up over.
//! - A cancel of the worker asks the body to stop and makes no body stuck
//!   sooner: the host waits for it as long as without the cancel. The worker
//!   holds the bound of its own stop: at its drain deadline it kills the
//!   child of a body that goes on, and the wake-up ends as lost at the
//!   shutdown, not blamed.
//! - A wake-up whose body stopped after a cancel of the worker ends as a
//!   clean yield, unless the body met a database failure at its stop: the
//!   wake-up then ends as that failure, because the body can have left an
//!   attempt in flight. A panic of the engine at the stop commits nothing.
//! - Effects: it starts the body through the body factory, reads the control
//!   channel, and calls the committer once (with a reconciliation after an
//!   unknown outcome). It writes nothing else.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::body_task::{BodyEnd, BodyTask};
use super::{
    commit_with_reconciliation, linger_after_suspend, linger_window_of,
    resolve_wake_up_time_limit_code, stop_body_within, BodyDropSentinel, HostedWakeUp, LingerEnd,
    LingerStart, PendingLinger, StoppedBody, SuspendLinger, WakeUpBodyDecision,
    WakeUpCommitRequest, WakeUpCommitter, WakeUpControlSignal, WakeUpEnginePanic, WakeUpHostError,
    WakeUpPhaseTracker, WakeUpTurnContext, WakeUpTurnOutcome,
};
use crate::catalog::SeatEndCode;
use crate::worker::executor::protocol::{
    ChildAfterFrame, LeftoverName, RssReading, StuckWork, WakeUpEndedFrame, WakeUpPhase,
    WakeUpStuckFrame,
};

/// How one run of the body ended.
enum StepExit {
    Completed(WakeUpBodyDecision),
    /// The engine's task panicked with this message.
    Panicked(String),
    /// The time limit of the wake-up passed; the body still runs.
    TimeLimitFired(BodyTask),
    /// The worker cancelled the wake-up; the body still runs.
    ExternalCancel(BodyTask),
}

/// What the host holds of one run of the body: the cancel its body reads
/// and the flag that its drop sets.
struct BodyControl {
    cancel: CancellationToken,
    dropped: Arc<AtomicBool>,
}

/// How a turn ends once its body is dropped: the facts of its final commit.
struct TurnEnding {
    ended_how: SeatEndCode,
    phase_at_end: WakeUpPhase,
    next_due_at: Option<DateTime<Utc>>,
    is_transient_db_error: bool,
    body_dropped: Arc<AtomicBool>,
}

/// What a run of the body leaves to the turn.
enum RunEnd {
    /// Run the body again in the same wake-up.
    RunAgain,
    /// Commit this end.
    Ends(TurnEnding),
    /// End the turn with this outcome; nothing is committed.
    Returns(WakeUpTurnOutcome),
}

/// Whether the body stopped in the time that it had for it, and with which
/// end.
enum Stopped {
    InTime(BodyEnd),
    Stuck(WakeUpStuckFrame),
}

/// What the host waited for while the body ran.
enum Waited {
    BodyEnded(BodyEnd),
    TimeLimit,
    Signal(Option<WakeUpControlSignal>),
}

/// The state of one turn across the runs of its body.
struct Turn<'a> {
    hosted: &'a HostedWakeUp,
    started: Instant,
    phase: WakeUpPhaseTracker,
    deadline: Instant,
    steps_recorded: i32,
    linger_wakes_handled: u32,
    /// The parent's control channel is open until it reads `None`.
    control_open: bool,
}

/// Drives one wake-up turn of `hosted` to its outcome. See
/// [`super::WakeUpHost::run_turn`].
pub(super) async fn drive_turn<F, Fut>(
    hosted: &HostedWakeUp,
    committer: &dyn WakeUpCommitter,
    control_rx: &mut mpsc::Receiver<WakeUpControlSignal>,
    mut body_factory: F,
) -> Result<WakeUpTurnOutcome, WakeUpHostError>
where
    F: FnMut(WakeUpTurnContext) -> Fut,
    Fut: Future<Output = WakeUpBodyDecision> + Send + 'static,
{
    let mut turn = Turn::new(hosted);
    let ending = loop {
        match turn.run_body_once(control_rx, &mut body_factory).await {
            RunEnd::RunAgain => {}
            RunEnd::Ends(ending) => break ending,
            RunEnd::Returns(outcome) => return Ok(outcome),
        }
    };
    turn.commit(committer, ending).await
}

/// The steps that `decision` says the wake-up recorded so far. Pure.
const fn steps_of(decision: &WakeUpBodyDecision) -> i32 {
    match decision {
        WakeUpBodyDecision::Suspend { steps_recorded, .. }
        | WakeUpBodyDecision::ReArm { steps_recorded, .. }
        | WakeUpBodyDecision::Yield { steps_recorded }
        | WakeUpBodyDecision::WorkflowRunEnded { steps_recorded }
        | WakeUpBodyDecision::QuarantinedWorkflowRun { steps_recorded }
        | WakeUpBodyDecision::NewSegment { steps_recorded }
        | WakeUpBodyDecision::TransientDbFailure { steps_recorded, .. } => *steps_recorded,
    }
}

fn ends(
    ended_how: SeatEndCode,
    phase_at_end: WakeUpPhase,
    next_due_at: Option<DateTime<Utc>>,
    is_transient_db_error: bool,
    body_dropped: Arc<AtomicBool>,
) -> RunEnd {
    RunEnd::Ends(TurnEnding {
        ended_how,
        phase_at_end,
        next_due_at,
        is_transient_db_error,
        body_dropped,
    })
}

/// The end of a wake-up whose body met a database failure that may clear:
/// not blamed, and never a clean end. Pure.
fn ends_by_database_failure(
    retry_due_at: Option<DateTime<Utc>>,
    body_dropped: Arc<AtomicBool>,
) -> RunEnd {
    ends(
        SeatEndCode::DatabaseCallFailed,
        WakeUpPhase::HorsiesDbCall,
        retry_due_at,
        true,
        body_dropped,
    )
}

/// The stuck frame of a body that did not stop in its time while the
/// wake-up was in `phase`. Pure.
fn stuck_frame(hosted: &HostedWakeUp, phase: WakeUpPhase) -> WakeUpStuckFrame {
    let name = LeftoverName::cut("wake_up_body");
    let Ok(work) = StuckWork::new(1, 0, vec![name]) else {
        unreachable!("1 task with 1 name is always valid");
    };
    WakeUpStuckFrame {
        dispatch: hosted.dispatch,
        workflow_run_id: hosted.workflow_run_id,
        claim_generation: hosted.claim_generation,
        phase,
        work,
    }
}

impl<'a> Turn<'a> {
    fn new(hosted: &'a HostedWakeUp) -> Self {
        let started = Instant::now();
        Self {
            hosted,
            started,
            phase: WakeUpPhaseTracker::new(WakeUpPhase::ReplayOrUserCode),
            deadline: started + hosted.policy.wake_up_time_limit,
            steps_recorded: 0,
            linger_wakes_handled: 0,
            control_open: true,
        }
    }

    fn time_left(&self) -> Duration {
        self.hosted
            .policy
            .wake_up_time_limit
            .saturating_sub(self.started.elapsed())
    }

    /// Starts the body through `body_factory`, with its cancel and its drop
    /// flag.
    fn start_body<F, Fut>(&self, body_factory: &mut F) -> (BodyTask, BodyControl)
    where
        F: FnMut(WakeUpTurnContext) -> Fut,
        Fut: Future<Output = WakeUpBodyDecision> + Send + 'static,
    {
        let cancel = CancellationToken::new();
        let dropped = Arc::new(AtomicBool::new(false));
        let sentinel = BodyDropSentinel {
            dropped: Arc::clone(&dropped),
        };
        let context = WakeUpTurnContext {
            phase: self.phase.clone(),
            cancel: cancel.clone(),
            wake_up_deadline: self.deadline,
            linger: linger_window_of(&self.hosted.policy, self.started.elapsed()),
            steps_recorded_before: self.steps_recorded,
        };
        let raw_future = body_factory(context);
        let task = BodyTask::start_in(
            &self.hosted.body_hosting,
            self.hosted.body_place,
            (self.hosted.dispatch, self.hosted.workflow_run_id),
            async move {
                let _sentinel = sentinel;
                raw_future.await
            },
        );
        (task, BodyControl { cancel, dropped })
    }

    /// One run of the body, and what it leaves to the turn.
    async fn run_body_once<F, Fut>(
        &mut self,
        control_rx: &mut mpsc::Receiver<WakeUpControlSignal>,
        body_factory: &mut F,
    ) -> RunEnd
    where
        F: FnMut(WakeUpTurnContext) -> Fut,
        Fut: Future<Output = WakeUpBodyDecision> + Send + 'static,
    {
        let remaining = self.time_left();
        if remaining.is_zero() {
            let phase = self.phase.current();
            let code = resolve_wake_up_time_limit_code(self.hosted.seat_kind, phase, true);
            return ends(code, phase, None, false, Arc::new(AtomicBool::new(true)));
        }
        let (task, control) = self.start_body(body_factory);
        // The linger signals that come while the body runs apply to the
        // linger after it.
        let (exit, pending) = self.wait_for_exit(task, control_rx, remaining).await;
        match exit {
            StepExit::Completed(decision) => {
                // The body future has already finished and dropped its sentinel.
                debug_assert!(control.dropped.load(Ordering::SeqCst));
                self.after_decision(decision, pending, control.dropped, control_rx)
                    .await
            }
            StepExit::Panicked(cause) => self.engine_panicked(cause),
            StepExit::TimeLimitFired(task) => {
                let fired_in = self.phase.current();
                let grace = self.hosted.policy.cancel_grace;
                match self.stop_body(task, &control, grace).await {
                    Stopped::Stuck(frame) => RunEnd::Returns(WakeUpTurnOutcome::Stuck(frame)),
                    Stopped::InTime(ended) => {
                        self.count_steps_of(&ended);
                        let code =
                            resolve_wake_up_time_limit_code(self.hosted.seat_kind, fired_in, true);
                        ends(code, fired_in, None, false, control.dropped)
                    }
                }
            }
            StepExit::ExternalCancel(task) => {
                let cancelled_in = self.phase.current();
                let time = self.time_to_stop_for_the_worker();
                match self.stop_body(task, &control, time).await {
                    Stopped::Stuck(frame) => RunEnd::Returns(WakeUpTurnOutcome::Stuck(frame)),
                    Stopped::InTime(ended) => {
                        self.after_cancel(ended, cancelled_in, control.dropped)
                    }
                }
            }
        }
    }

    /// The end of a turn whose engine panicked with `cause`. No end is
    /// committed: the child ends itself, and the worker settles the wake-up by
    /// the exit of the child. Pure.
    fn engine_panicked(&self, cause: String) -> RunEnd {
        RunEnd::Returns(WakeUpTurnOutcome::EnginePanicked(WakeUpEnginePanic {
            workflow_run_id: self.hosted.workflow_run_id,
            claim_generation: self.hosted.claim_generation,
            cause,
        }))
    }

    /// The time that a body has to stop after a cancel of the worker: what is
    /// left of the time limit of the wake-up, and the cancel grace. A body that
    /// nobody cancelled has the same time, so a cancel makes no body stuck
    /// sooner. The worker kills the child at its drain deadline when that comes
    /// first.
    fn time_to_stop_for_the_worker(&self) -> Duration {
        self.time_left()
            .saturating_add(self.hosted.policy.cancel_grace)
    }

    /// The end of a wake-up that the worker cancelled in `cancelled_in`, and
    /// whose body then stopped with `ended`: a clean yield, or the database
    /// failure that the body met at its stop.
    ///
    /// # Panics
    ///
    /// As [`Self::exit_of_body_end`].
    fn after_cancel(
        &mut self,
        ended: BodyEnd,
        cancelled_in: WakeUpPhase,
        body_dropped: Arc<AtomicBool>,
    ) -> RunEnd {
        self.count_steps_of(&ended);
        let decision = match ended {
            BodyEnd::Decided(decision) => decision,
            BodyEnd::Panicked(cause) => return self.engine_panicked(cause),
            BodyEnd::Aborted => self.panic_at_an_abort_that_no_host_asked(),
        };
        match decision {
            WakeUpBodyDecision::TransientDbFailure { retry_due_at, .. } => {
                ends_by_database_failure(retry_due_at, body_dropped)
            }
            WakeUpBodyDecision::Suspend { .. }
            | WakeUpBodyDecision::ReArm { .. }
            | WakeUpBodyDecision::Yield { .. }
            | WakeUpBodyDecision::WorkflowRunEnded { .. }
            | WakeUpBodyDecision::QuarantinedWorkflowRun { .. }
            | WakeUpBodyDecision::NewSegment { .. } => ends(
                SeatEndCode::Yielded,
                cancelled_in,
                None,
                false,
                body_dropped,
            ),
        }
    }

    /// Keeps the steps that a stopped body says the wake-up recorded so far.
    /// A body that gave no decision says none.
    fn count_steps_of(&mut self, ended: &BodyEnd) {
        match ended {
            BodyEnd::Decided(decision) => {
                self.steps_recorded = self.steps_recorded.max(steps_of(decision));
            }
            BodyEnd::Panicked(_) | BodyEnd::Aborted => {}
        }
    }

    /// Waits for the end of the body, the time limit (`remaining` from
    /// now), or a cancel of the worker. The linger signals that come on the
    /// way are kept in the returned pending signal.
    async fn wait_for_exit(
        &mut self,
        mut body: BodyTask,
        control_rx: &mut mpsc::Receiver<WakeUpControlSignal>,
        remaining: Duration,
    ) -> (StepExit, PendingLinger) {
        let deadline_sleep = tokio::time::sleep(remaining);
        tokio::pin!(deadline_sleep);
        let mut pending = PendingLinger::Nothing;
        loop {
            let waited = tokio::select! {
                biased;
                ended = &mut body => Waited::BodyEnded(ended),
                () = &mut deadline_sleep => Waited::TimeLimit,
                signal = control_rx.recv(), if self.control_open => Waited::Signal(signal),
            };
            match waited {
                Waited::BodyEnded(ended) => return (self.exit_of_body_end(ended), pending),
                Waited::TimeLimit => return (StepExit::TimeLimitFired(body), pending),
                Waited::Signal(Some(WakeUpControlSignal::Cancel(_cause))) => {
                    return (StepExit::ExternalCancel(body), pending)
                }
                Waited::Signal(Some(WakeUpControlSignal::LingerWake)) => {
                    pending = pending.with_wake();
                }
                Waited::Signal(Some(WakeUpControlSignal::SuspendLingerNow)) => {
                    pending = PendingLinger::SuspendNow;
                }
                // The parent stopped sending: the body runs to its end or
                // its time limit.
                Waited::Signal(None) => self.control_open = false,
            }
        }
    }

    /// The exit of a body that ended by itself.
    ///
    /// # Panics
    ///
    /// When the body ended aborted: only the host aborts it, and only after
    /// this wait ended.
    fn exit_of_body_end(&self, ended: BodyEnd) -> StepExit {
        match ended {
            BodyEnd::Decided(decision) => StepExit::Completed(decision),
            BodyEnd::Panicked(text) => StepExit::Panicked(text),
            BodyEnd::Aborted => self.panic_at_an_abort_that_no_host_asked(),
        }
    }

    /// The defect of a body that ended aborted: only the host aborts it, and
    /// then it reads no end of it.
    fn panic_at_an_abort_that_no_host_asked(&self) -> ! {
        panic!(
            "the engine task of the wake-up of workflow run {} ended aborted before the host \
             aborted it",
            self.hosted.workflow_run_id
        )
    }

    /// Cancels the body that still runs and waits for its end, for at most
    /// `time`.
    async fn stop_body(&self, task: BodyTask, control: &BodyControl, time: Duration) -> Stopped {
        let phase_when_stopped = self.phase.current();
        control.cancel.cancel();
        match stop_body_within(task, &control.dropped, time).await {
            StoppedBody::InTime(ended) => Stopped::InTime(ended),
            StoppedBody::Stuck => Stopped::Stuck(stuck_frame(self.hosted, phase_when_stopped)),
        }
    }

    /// The turn after a run of the body that ended with `decision`.
    async fn after_decision(
        &mut self,
        decision: WakeUpBodyDecision,
        pending: PendingLinger,
        body_dropped: Arc<AtomicBool>,
        control_rx: &mut mpsc::Receiver<WakeUpControlSignal>,
    ) -> RunEnd {
        self.steps_recorded = self.steps_recorded.max(steps_of(&decision));
        let current = self.phase.current();
        match decision {
            WakeUpBodyDecision::Suspend {
                next_due_at,
                linger,
                ..
            } => {
                self.suspend(next_due_at, linger, pending, body_dropped, control_rx)
                    .await
            }
            WakeUpBodyDecision::ReArm { next_due_at, .. } => ends(
                SeatEndCode::ReArmed,
                current,
                Some(next_due_at),
                false,
                body_dropped,
            ),
            WakeUpBodyDecision::Yield { .. } => {
                ends(SeatEndCode::Yielded, current, None, false, body_dropped)
            }
            WakeUpBodyDecision::WorkflowRunEnded { .. } => ends(
                SeatEndCode::WorkflowRunEnded,
                current,
                None,
                false,
                body_dropped,
            ),
            WakeUpBodyDecision::QuarantinedWorkflowRun { .. } => ends(
                SeatEndCode::QuarantinedWorkflowRun,
                current,
                None,
                false,
                body_dropped,
            ),
            WakeUpBodyDecision::NewSegment { .. } => {
                ends(SeatEndCode::NewSegment, current, None, false, body_dropped)
            }
            WakeUpBodyDecision::TransientDbFailure { retry_due_at, .. } => {
                ends_by_database_failure(retry_due_at, body_dropped)
            }
        }
    }

    /// A clean suspend: commit it now, or linger first and run the body
    /// again at a wake.
    async fn suspend(
        &mut self,
        next_due_at: Option<DateTime<Utc>>,
        linger: SuspendLinger,
        pending: PendingLinger,
        body_dropped: Arc<AtomicBool>,
        control_rx: &mut mpsc::Receiver<WakeUpControlSignal>,
    ) -> RunEnd {
        let after = match linger {
            SuspendLinger::CommitNow => LingerEnd::Suspend,
            SuspendLinger::Linger(wait) => {
                let start = LingerStart {
                    wait,
                    pending,
                    window: self.hosted.policy.wake_up_linger,
                    remaining: self.time_left(),
                };
                linger_after_suspend(start, control_rx, &mut self.control_open).await
            }
        };
        match after {
            LingerEnd::RunAgain(cause) => {
                self.linger_wakes_handled = self.linger_wakes_handled.saturating_add(cause.wakes());
                RunEnd::RunAgain
            }
            LingerEnd::Suspend => ends(
                SeatEndCode::Suspended,
                self.phase.current(),
                next_due_at,
                false,
                body_dropped,
            ),
        }
    }

    /// The final commit of `ending`, strictly after the body drop.
    async fn commit(
        &self,
        committer: &dyn WakeUpCommitter,
        ending: TurnEnding,
    ) -> Result<WakeUpTurnOutcome, WakeUpHostError> {
        let body_dropped_before_commit = ending.body_dropped.load(Ordering::SeqCst);
        debug_assert!(
            body_dropped_before_commit,
            "wake-up body must be dropped before final commit executes"
        );
        let hosted = self.hosted;
        let _final_commit_guard = self.phase.enter(WakeUpPhase::FinalCommit);
        let request = WakeUpCommitRequest {
            workflow_run_id: hosted.workflow_run_id,
            retention_class_id: hosted.retention_class_id,
            worker_id: hosted.worker_id,
            claim_generation: hosted.claim_generation,
            ended_how: ending.ended_how,
            steps_recorded: self.steps_recorded,
            next_due_at: ending.next_due_at,
            next_route_id: None,
            crash_limit: hosted.policy.wake_up_crash_limit,
            is_transient_db_error: ending.is_transient_db_error,
        };
        let (commit_outcome, reconciled_after_outcome_unknown) =
            commit_with_reconciliation(committer, &request).await?;
        Ok(WakeUpTurnOutcome::Ended {
            frame: WakeUpEndedFrame {
                dispatch: hosted.dispatch,
                workflow_run_id: hosted.workflow_run_id,
                claim_generation: hosted.claim_generation,
                ended_how: ending.ended_how.to_db_code(),
                steps_recorded: self.steps_recorded,
                phase_at_end: ending.phase_at_end,
                body_dropped_before_commit,
                rss: RssReading::Unreadable,
                child: ChildAfterFrame::ServesOn,
            },
            commit_outcome,
            reconciled_after_outcome_unknown,
            linger_wakes_handled: self.linger_wakes_handled,
        })
    }
}
