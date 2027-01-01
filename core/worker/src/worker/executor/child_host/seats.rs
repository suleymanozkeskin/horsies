//! The serve loops of a Rust child, one per child kind.
//!
//! - Isolated: one task at a time; the parent holds the deadline. A body
//!   that returns while work it started with `spawn_in_run` is alive sends
//!   `body_returned`; the child waits the cancel grace of the task for that
//!   work, aborts it in rounds and sends
//!   `left_work_ended`, or sends `left_work_stuck` for work that did not stop.
//! - Shared async: up to `seats` async bodies at once on the child's
//!   runtime. At the deadline the run's cancel signal fires and
//!   `deadline_fired` is sent; the run ends as a timeout whatever its body
//!   returns. When anything of the run (the body or its work) is alive after
//!   the cancel grace, `second_cancel` is sent and everything of the run is
//!   stopped in rounds (Rust work is dropped; host-held work gets a stop
//!   request and stays), then `run_stuck` names what is alive 0.3 s later,
//!   and the run keeps its seat until it ends or the parent kills the
//!   child. The parent reads from `second_cancel` which of the two ended the
//!   run. A body that returns before its deadline with work alive waits
//!   the cancel grace for it, then sends `leftover_cancel` and aborts it in
//!   rounds, then `leftover_stuck`. A body, or work it started with `spawn_in_run`,
//!   that holds a runtime thread for 5 s in one poll is reported with
//!   `loop_blocked` and its run as the culprit, and the parent kills the
//!   child. The encode of a result that a body
//!   returned, and the envelope of that result, are not held polls. A long
//!   one runs under `block_in_place` (`in_end_path`), and no runtime worker
//!   waits for it. A host loop that has not turned for 5 s is reported the
//!   same way (`event_loop`).
//! - Shared thread: up to `seats` blocking bodies at once, each on a seat
//!   thread. A thread cannot be stopped: at the deadline `deadline_fired` is
//!   sent, the run's cancel state reads the deadline, and the body runs on;
//!   when it returns, its value is dropped and the run ends timed out. One
//!   atomic gate decides between the return, the deadline and an operator
//!   cancel. When the app gives a host loop (the main thread that hands
//!   each run to the host), a watch thread reports a block of that loop
//!   with `loop_blocked`, with no named culprit.
//!
//! The end path of a run (the encode and the checks of its result after the
//! body returned, `end_path`): the body asks the latch (`enter_end_path`) when
//! it returns. `Latched`: the deadline no longer applies to the run, and an
//! operator cancel or a lost claim still stops the end path. `AlreadyStopped`:
//! the deadline or a stop came first, its frame is queued, and the end path
//! does not run. While the end path works, the child writes `end_progress`
//! frames (one progress entry per run, at most one per interval, only with a
//! larger count): the seat task of an async run, a ticker task of a thread run.
//! A stop in the end path of a thread run sends `cancel_fired` only after the
//! end path stopped.
//!
//! The operator cancel of a run (`cancel_run`, protocol version 4): the
//! cancel statement left a stop request on the entry of the attempt, and the
//! run ends when the child reports it. The child fires the run's cancel
//! signal with the operator cause, and the run ends cancelled whatever the
//! body returns:
//!
//! - A cancel that comes before the body starts (while the start write is
//!   in flight) is kept; the body does not start, and the end is cancelled
//!   with body `not_started`. A start that ends the run another way reports
//!   that end, and the cancel is dropped.
//! - Isolated: the serve loop reads the parent frames while the run runs.
//!   When the body ends, the work it left is aborted in rounds, and
//!   `run_cancelled` goes out in place of the result; work that holds its
//!   thread past the rounds is reported `held`, and the parent kills the
//!   child before the run ends.
//! - The timeout of an isolated run is a `cancel_run` with the cause
//!   `timeout`, because the parent holds the deadline. The run ends with
//!   `run_cancelled`, as after an operator cancel, and the parent records the
//!   timeout. A timeout that comes in the end path of the run changes nothing.
//! - Shared async: `cancel_fired`, then the cancel grace, `second_cancel`
//!   and the rounds, and `run_stuck`, as after a deadline. The deadline adds
//!   nothing after an operator cancel; a deadline that fired first keeps the
//!   timeout, and the later cancel is ignored.
//! - Shared thread: `cancel_fired`; the thread runs on, and its return ends
//!   the run cancelled. A stop does not remove the time limit of the body: a
//!   body that runs at its deadline sends `deadline_fired` after `cancel_fired`,
//!   and the parent kills the child as for each thread body past its deadline.
//!   A deadline that fired first keeps the timeout.
//! - A cancel of a run that the child does not run (its end and the cancel
//!   crossed) is ignored. The child writes nothing for a cancelled run: the
//!   worker writes its end.
//!
//! Work that a body starts with plain `tokio::spawn` is not tracked; work
//! started with `spawn_in_run` belongs to the run (`run_work`).
//!
//! The stopped host core (`host_core`): each kind reads it before the body
//! of a run and after it. A stopped core starts no body, or keeps the
//! body's result. The end has `child: ends_itself`, and the serve loop ends
//! with [`TaskServeEnd::CoreStopped`] once the frame is queued. A shared
//! child ends after the first such frame.
//!
//! A start refused for good (`Started::Refused`): the run ends with the stop
//! `START_REFUSED`, and the worker charges the attempt. A shared child ends
//! only that run; its other seats run on. An isolated child sends the end
//! with `child: ends_itself` and then ends itself with exit code 1.

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinError;
use uuid::Uuid;

use super::body_scope::{BodyOutcome, OpenBody, SpanSource};
use super::end_path::{AsyncProgress, IsolatedReports, ProgressTicker, ThreadEndPath};
use super::event_loop::{HostCulprit, HostLoopWatched, HostPass, WatchPasses};
use super::host_core::{
    end_after_core_stop, CoreStopCause, CoreStopEnd, CoreStopMoment, HostCoreState, HostCoreStop,
    TaskSeatPanic,
};
use super::host_seat::tell_the_worker;
use super::panic::{catch_body_panic, CatchPanic, PanicRecord};
use super::rss::read_rss;
use super::run::{
    async_body_in, checked_stop_return, end_work_of, error_envelope, kind_mismatch_end, prepare,
    refusal_end, result_end, run_blocking_body, HostContext, Prepared, RunFacts, RunLog,
};
use super::run_work::{
    in_end_path, left_report, millis_since, stuck_report, Alive, CancelCause, Fire, PollsNow,
    RoundsEnd, RunCancelSignal, RunPolls, RunScope, SignalState, Watched, WorkWait,
};
use super::shared_wake_ups::{SeatStart, SeatWakeUpHosts, SharedSeatKind};
use super::wake_up_seat::{serve_isolated_wake_up, WakeUpServed};
use crate::worker::executor::child_host::frame_writer::FrameWriter;
use crate::worker::executor::protocol::{
    body_in_process, note_a_body_began, AttemptOccupant, BodyEnd, BodyInProcess, BodyReturnedFrame,
    CancelGraceMicros, CancelRunCause, CancelTarget, CancelledBody, CancelledLoop, ChildFrame,
    DeadlineMovedFrame, FailureDetail, IsolatedWork, LeftWorkEnd, LeftWorkEndedFrame,
    LeftWorkStuckFrame, LeftoverCancelFrame, LeftoverStuckFrame, LoopBlockedFrame, LoopCulprit,
    NoLeftWork, ParentFrame, ResultFrame, RunCancelledFrame, RunEnd, RunFrame, RunRef,
    RunStuckFrame, SeatEnd, SharedResultFrame, SharedRunFrame, SharedWork, StoredOptionsRefusal,
    TaskInputText, TaskTimeoutMicros, TimeLeftMicros, LOOP_BLOCK_LIMIT,
};
use perennial_core_durable::host::running_body::body_time::{BodyTimeLimit, LimitStep};
use perennial_core_durable::host::running_body::end_path::{BlockingLatch, EndPathEntry};
use perennial_core_durable::host::running_body::host_seat::HOST_SEAT_START_BOUND;
use perennial_core_durable::host::running_body::host_seat::{
    run_on_host_seat, take_host_seat, HostSeatStage, TakenHostSeat,
};
use perennial_core_durable::host::running_body::wake_up_host::{
    BodyFuture, SeatJob, SeatThreads, TimedBodies, WakeUpControlSignal, WakeUpEnginePanic,
};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_model::core::length::micros_of_millis;
use perennial_core_model::core::reported_work::{BlockedWhere, DispatchNumber};
use perennial_core_model::core::task::error::{ClientEnd, TaskError};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::fn_trait::{
    AsyncTaskFn, BlockingTaskFn, RawTaskResult, RegisteredTask, TaskModule,
};
use perennial_core_model::events::AttemptStart;
use perennial_core_operations::client_calls::attempt::AttemptHandle;

/// How often the poll watch reads the polls in progress.
pub(super) const POLL_WATCH_INTERVAL: Duration = Duration::from_millis(250);
const POLL_WATCH_THREAD_NAME: &str = "perennial-child-poll-watch";
/// The location of a `loop_blocked` report of a host loop: the core does
/// not see the code that the host runs.
const HOST_LOOP_LOCATION: &str = "the event loop of the host program";
/// The name of the seat threads of a shared thread child.
pub(super) const SEAT_THREAD_NAME: &str = "perennial-child-seat";
/// The location of a `loop_blocked` report of a wake-up body.
const WAKE_UP_BODY_LOCATION: &str = "wake_up_body";

/// The longest wait of a seat thread whose body returned after an operator
/// cancel, for the serve loop to queue the `cancel_fired` frame of the run,
/// so that the frame goes out before the end of the run. The serve loop
/// queues it right after it marks the gate; only a writer that takes no
/// frame makes the wait reach its bound.
const CANCEL_REPORT_WAIT: Duration = Duration::from_secs(5);

/// The rule that keeps the deadline after the start of a shared body: the
/// seat starts the deadline with the body.
const NO_DEADLINE_BEFORE_BODY: &str =
    "the deadline of a shared run fires only after its body started";

/// How the serve loop of a handler child ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ServeEnd {
    /// The stop frame came with no task in flight.
    Stopped,
    /// A frame that does not fit the child kind or its state.
    BadParentFrame,
    /// The control thread ended.
    ParentGone,
}

/// How the serve loop of a task child ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TaskServeEnd {
    /// The stop frame came with no task in flight.
    Stopped,
    /// A frame that does not fit the child kind or its state. With it: whether a
    /// body of a run began in the child before the frame.
    BadParentFrame(BodyInProcess),
    /// The control thread ended.
    ParentGone,
    /// The core of the child stopped ([`CoreStopCause::HostCore`]): a run
    /// met the stopped host core; or the seat of a run panicked outside its body
    /// ([`CoreStopCause::TaskSeat`]). The frames queued before are written (or
    /// the flush reached its bound), and the cause is logged. With it: whether a
    /// body of a run began in the child before.
    CoreStopped(BodyInProcess),
    /// The workflow engine of a wake-up panicked outside its body
    /// ([`CoreStopCause::WakeUpEngine`]); the frames queued before are
    /// written (or the flush reached its bound), and the panic is logged. With
    /// it: whether a body of a run began in the child before.
    EnginePanicked(BodyInProcess),
}

/// The end of the serve loop at a frame that does not fit. The fact of its payload is
/// read here, with the frame: the bodies on the other seats go on until the process
/// ends, and one of them can begin in that time.
fn end_at_a_bad_frame() -> TaskServeEnd {
    TaskServeEnd::BadParentFrame(body_in_process())
}

/// The end of the serve loop of a child that ends itself for `cause`, when
/// `body` says whether a body of a run began in it before. Pure.
pub(super) fn serve_end_of(cause: &CoreStopCause, body: BodyInProcess) -> TaskServeEnd {
    match cause {
        CoreStopCause::HostCore(_) | CoreStopCause::TaskSeat(_) => TaskServeEnd::CoreStopped(body),
        CoreStopCause::WakeUpEngine(_) => TaskServeEnd::EnginePanicked(body),
    }
}

/// What the child does after the frame of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RunAfter {
    ServesOn,
    /// The run met the stopped host core: the child ends.
    EndsItself(CoreStopEnd),
}

/// The `child` field of a frame that ends a run with `after`. Pure.
fn after_frame(after: &RunAfter) -> ChildAfterFrame {
    match after {
        RunAfter::ServesOn => ChildAfterFrame::ServesOn,
        RunAfter::EndsItself(_) => ChildAfterFrame::EndsItself,
    }
}

/// The host core before the start write of task `task_id`: `ServesOn`
/// while it runs.
fn before_start(context: &HostContext, task_id: Uuid) -> RunAfter {
    match context.host.host_core.read() {
        HostCoreState::Running => RunAfter::ServesOn,
        HostCoreState::Stopped(stop) => RunAfter::EndsItself(CoreStopEnd {
            stop,
            moment: CoreStopMoment::AtStart(task_id),
        }),
    }
}

/// The host core after the body of task `task_id` ended: `ServesOn` while it
/// runs.
fn after_body(context: &HostContext, task_id: Uuid) -> RunAfter {
    match context.host.host_core.read() {
        HostCoreState::Running => RunAfter::ServesOn,
        HostCoreState::Stopped(stop) => RunAfter::EndsItself(CoreStopEnd {
            stop,
            moment: CoreStopMoment::AfterBody(task_id),
        }),
    }
}

/// The end of a begun run that met the stopped host core before its body
/// started: no body ran, and the child ends itself after the frame.
fn core_stopped_before_body(stop: &HostCoreStop) -> RunEnd {
    RunEnd::WorkerFailure(FailureDetail::cut(&format!(
        "child host core stopped before body ({}: {})",
        stop.subject, stop.cause
    )))
}

// ---------------------------------------------------------------------------
// Isolated
// ---------------------------------------------------------------------------

pub(super) async fn serve_isolated(
    context: HostContext,
    frames: &mut mpsc::Receiver<ParentFrame>,
) -> TaskServeEnd {
    let mut held: Option<ParentFrame> = None;
    loop {
        let next = match held.take() {
            Some(frame) => Some(frame),
            None => frames.recv().await,
        };
        match next {
            None => return TaskServeEnd::ParentGone,
            Some(ParentFrame::Stop) => return TaskServeEnd::Stopped,
            Some(ParentFrame::Run { run, .. }) => {
                match serve_isolated_run(&context, run, frames).await {
                    AfterIsolatedRun::ReadOn => {}
                    AfterIsolatedRun::Held(frame) => held = Some(*frame),
                    AfterIsolatedRun::ParentGone => return TaskServeEnd::ParentGone,
                    AfterIsolatedRun::CoreStopped(end) => {
                        let cause = CoreStopCause::HostCore(end);
                        return end_after_core_stop(&context.writer, &cause).await;
                    }
                }
            }
            Some(ParentFrame::RunWakeUp { wake_up, .. }) => {
                match serve_isolated_wake_up(&context, wake_up, frames).await {
                    WakeUpServed::ReadOn => {}
                    WakeUpServed::Held(frame) => held = Some(*frame),
                    WakeUpServed::ParentGone => return TaskServeEnd::ParentGone,
                    WakeUpServed::NoDatabase => return end_at_a_bad_frame(),
                    WakeUpServed::EnginePanicked(panic) => {
                        let cause = CoreStopCause::WakeUpEngine(panic);
                        return end_after_core_stop(&context.writer, &cause).await;
                    }
                }
            }
            Some(ParentFrame::CancelRun {
                target: CancelTarget::Isolated { task_id },
                ..
            }) => {
                tracing::debug!(
                    task_run_id = %task_id,
                    "a cancel_run came with no run in flight; the run ended first, and the cancel \
                     is ignored",
                );
            }
            Some(
                ParentFrame::WakeUpLingerWake {
                    workflow_run_id,
                    claim_generation,
                }
                | ParentFrame::SuspendLingerNow {
                    workflow_run_id,
                    claim_generation,
                }
                | ParentFrame::CancelWakeUp {
                    workflow_run_id,
                    claim_generation,
                    ..
                },
            ) => {
                tracing::debug!(
                    workflow_run_id = %workflow_run_id,
                    wake_up_generation = claim_generation,
                    "a wake-up control frame came with no wake-up in flight; the wake-up ended \
                     first, and the frame is ignored",
                );
            }
            Some(
                ParentFrame::CancelRun {
                    target: CancelTarget::Shared(_),
                    ..
                }
                | ParentFrame::Init(_)
                | ParentFrame::SharedRun { .. }
                | ParentFrame::SharedRunWakeUp { .. }
                | ParentFrame::RunLease(_)
                | ParentFrame::Events(_)
                | ParentFrame::AttemptReply(_)
                | ParentFrame::WorkerEndedSpan(_),
            ) => return end_at_a_bad_frame(),
        }
    }
}

/// The cancel cause that task code reads for the cause of a `cancel_run`
/// frame. Pure.
pub(super) fn cancel_cause_of(cause: CancelRunCause) -> CancelCause {
    match cause {
        CancelRunCause::Operator => CancelCause::Operator,
        CancelRunCause::WorkflowEnding => CancelCause::WorkflowEnding,
        CancelRunCause::WorkflowStopSteps => CancelCause::WorkflowStopSteps,
        CancelRunCause::RunCancel => CancelCause::RunCancel,
        CancelRunCause::ClaimLost => CancelCause::ClaimLost,
        CancelRunCause::WakeUpTimeLimit => CancelCause::WakeUpTimeLimit,
        CancelRunCause::WorkerDraining => CancelCause::WorkerDraining,
        CancelRunCause::Timeout => CancelCause::Deadline,
    }
}

/// What the serve loop of an isolated child does after a run.
enum AfterIsolatedRun {
    /// Read the next frame.
    ReadOn,
    /// A frame other than a cancel came during the run: it is served after
    /// the run, as it was before the child read frames during a run.
    Held(Box<ParentFrame>),
    /// The control thread ended during the run.
    ParentGone,
    /// The run met the stopped host core: the child ends, and a frame held
    /// during the run is not served.
    CoreStopped(CoreStopEnd),
}

/// The step of the serve loop after a run that ended with `after`, when
/// the serve loop would go on with `next`.
fn after_isolated_run(after: RunAfter, next: AfterIsolatedRun) -> AfterIsolatedRun {
    match after {
        RunAfter::ServesOn => next,
        RunAfter::EndsItself(end) => AfterIsolatedRun::CoreStopped(end),
    }
}

/// One run of an isolated child, with the parent frames read while it runs:
/// a `cancel_run` for its task fires the run's cancel signal with the cause
/// of the frame; a `cancel_run` for another task is ignored (that run
/// ended); any other frame is held until the run ends, and no later frame
/// is read during the run. The run counts for the run lease until it returned,
/// and until the process ends when work of it did not stop.
async fn serve_isolated_run(
    context: &HostContext,
    run: RunFrame,
    frames: &mut mpsc::Receiver<ParentFrame>,
) -> AfterIsolatedRun {
    let task_id = run.task_id;
    let attempt = context.read_by_body(run.task_attempt(), run.retention_class_id);
    let scope = RunScope::isolated(attempt, context.writer.clone(), task_id);
    let held = context.held_runs.hold_one();
    let ran = run_isolated(context, run, &scope);
    tokio::pin!(ran);
    let (after, next) = loop {
        tokio::select! {
            after = &mut ran => break (after, AfterIsolatedRun::ReadOn),

            frame = frames.recv() => match frame {
                Some(ParentFrame::CancelRun {
                    target: CancelTarget::Isolated { task_id: target },
                    cause,
                }) if target == task_id => {
                    let _fired = scope.fire_cancel(cancel_cause_of(cause));
                }
                Some(ParentFrame::CancelRun {
                    target: CancelTarget::Isolated { task_id: other },
                    ..
                }) => {
                    tracing::debug!(
                        task_run_id = %other,
                        running = %task_id,
                        "a cancel_run names a task that this child does not run; it is ignored",
                    );
                }
                Some(other) => {
                    let next = AfterIsolatedRun::Held(Box::new(other));
                    break (ran.as_mut().await, next);
                }
                None => break (ran.as_mut().await, AfterIsolatedRun::ParentGone),
            },
        }
    };
    match scope.alive() {
        Alive::Nothing => drop(held),
        Alive::Work { .. } => held.keep_until_the_process_ends(),
    }
    after_isolated_run(after, next)
}

/// Whether the host core is checked after the body returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PostBodyCheck {
    /// The run ended normally (check host core before serving on).
    CheckCore,
    /// The run timed out or needed a cancel: its end goes out at once.
    Skip,
}

/// What the body of a run returned.
fn body_end_of(end: &RunEnd) -> BodyEnd {
    match end {
        RunEnd::Result(result) => BodyEnd::Result(result.clone()),
        RunEnd::WorkerFailure(detail) => BodyEnd::WorkerFailure(detail.clone()),
        RunEnd::StoppedAtDrain => BodyEnd::StoppedAtDrain,
    }
}

/// Queue the result frame of the isolated run of `task_id`, and give
/// `after` back.
async fn send_isolated_result(
    context: &HostContext,
    task_id: uuid::Uuid,
    end: RunEnd,
    started_at: AttemptStart,
    after: RunAfter,
) -> RunAfter {
    let frame = ChildFrame::Result(ResultFrame {
        task_id,
        end,
        started_at,
        rss: read_rss(),
        task_loop: NoLeftWork::NoTaskLoop,
        child: after_frame(&after),
    });
    context.writer.send(frame).await;
    after
}

/// One run of an isolated child and its report (Python `_report_run`), with
/// `scope` as its run: a stop of the parent fires the signal of `scope`. A
/// stopped host core before or after its body gives
/// [`RunAfter::EndsItself`] once the frame is queued.
pub(super) async fn run_isolated(
    context: &HostContext,
    run: RunFrame,
    scope: &RunScope,
) -> RunAfter {
    let RunFrame {
        task_id,
        task_name,
        queue_name,
        attempt,
        max_retries,
        worker_id,
        claim_generation,
        begun_at,
        retention_class_id,
        tree_root: _,
        operation_chain_root,
        origin,
        workflow,
        lineage,
        work,
        trace,
        input,
    } = run;
    let facts = RunFacts {
        task_id,
        operation_chain_root,
        task_name,
        queue_name,
        attempt,
        max_retries,
        worker_id,
        retention_class_id,
        origin_code: origin,
        lineage,
        begun_at,
    };
    let started_at = facts.begun_at;
    if let RunAfter::EndsItself(end) = before_start(context, task_id) {
        let stopped = core_stopped_before_body(&end.stop);
        let after = RunAfter::EndsItself(end);
        return send_isolated_result(
            context,
            task_id,
            stopped,
            AttemptStart::Reported { started_at },
            after,
        )
        .await;
    }
    match scope.cancel_state() {
        SignalState::NotFired
        | SignalState::EndPath
        | SignalState::Fired {
            cause: CancelCause::WorkerDraining,
        } => {}
        SignalState::Fired {
            cause:
                CancelCause::Operator
                | CancelCause::WorkflowEnding
                | CancelCause::WorkflowStopSteps
                | CancelCause::RunCancel
                | CancelCause::ClaimLost
                | CancelCause::WakeUpTimeLimit
                | CancelCause::Deadline,
        } => {
            scope.close();
            let task_loop = CancelledLoop::NoLeftWork(NoLeftWork::NoTaskLoop);
            let body = CancelledBody::NotStarted;
            send_run_cancelled(context, task_id, body, started_at, task_loop).await;
            return RunAfter::ServesOn;
        }
    }
    let (end, left_work_grace) = match work {
        IsolatedWork::Refusal(refusal) => (refusal_end(&facts.task_name, &refusal), None),
        IsolatedWork::Run {
            cancel_grace_micros,
        } => {
            let grace = Duration::from_micros(cancel_grace_micros.get());
            match prepare(&context.code, &facts.task_name, input) {
                Prepared::Ended(end) => (end, Some(grace)),
                Prepared::Body { task, input } => {
                    let body = context.body_scope.open(
                        &facts,
                        ExecutionMode::Isolated,
                        SpanSource {
                            trace: &trace,
                            workflow,
                        },
                    );
                    let occupant = AttemptOccupant::Isolated {
                        task_id,
                        claim_generation,
                    };
                    let mut reports =
                        IsolatedReports::to(&context.writer, facts.log(workflow), scope, occupant);
                    let calls = context.relay.attempt_of(occupant);
                    let result = isolated_body(
                        scope,
                        &facts.task_name,
                        *task,
                        input,
                        body,
                        &mut reports,
                        calls,
                    )
                    .await;
                    match scope.cancel_state() {
                        SignalState::NotFired
                        | SignalState::EndPath
                        | SignalState::Fired {
                            cause: CancelCause::WorkerDraining,
                        } => (result_end(&facts.task_name, result), Some(grace)),
                        SignalState::Fired {
                            cause:
                                CancelCause::Operator
                                | CancelCause::WorkflowEnding
                                | CancelCause::WorkflowStopSteps
                                | CancelCause::RunCancel
                                | CancelCause::ClaimLost
                                | CancelCause::WakeUpTimeLimit
                                | CancelCause::Deadline,
                        } => {
                            end_cancelled_run(context, task_id, scope, started_at).await;
                            return RunAfter::ServesOn;
                        }
                    }
                }
            }
        }
    };
    match scope.close_when_idle() {
        Alive::Nothing => {
            let after = after_body(context, facts.task_id);
            let started = AttemptStart::Reported { started_at };
            send_isolated_result(context, task_id, end, started, after).await
        }
        Alive::Work { count, names } => {
            let left = left_report(count, names);
            let grace = left_work_grace.unwrap_or_else(|| {
                Duration::from_micros(perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS)
            });
            end_left_work(context, &facts, scope, &end, left, started_at, grace).await
        }
    }
}

/// The body of an isolated run, inside the span of its open body scope
/// `body`, which it closes with what the body returned, or by the stop that
/// fired on `scope` before the body ended: as cancelled, as timed out, or as a
/// lost claim. An async body runs inside the run, so the work it starts with
/// `spawn_in_run` belongs to the run. A blocking body runs on a blocking
/// thread of the runtime. A panic of either is `UNHANDLED_EXCEPTION` with its
/// record. Both read the fencing token and the cancel signal of `scope`.
pub(super) async fn isolated_body(
    scope: &RunScope,
    task_name: &str,
    task: RegisteredTask,
    input: Vec<u8>,
    body: OpenBody,
    reports: &mut IsolatedReports<'_>,
    calls: AttemptHandle,
) -> RawTaskResult {
    let span = body.span();
    let result = match task {
        RegisteredTask::Async { task, metadata } => joined_result(
            task_name,
            metadata.module,
            reports
                .until(scope.spawn_body(
                    task_name,
                    async_body_in(
                        task,
                        input,
                        span,
                        calls,
                        scope.cancel_signal().waits_for_its_host(),
                    ),
                ))
                .await,
        ),
        RegisteredTask::Blocking { task, metadata } => {
            let name = task_name.to_owned();
            let attempt = scope.task_attempt();
            let cancel = scope.cancel_signal();
            let runtime = tokio::runtime::Handle::current();
            let tell = reports.of_the_host_seat();
            let (on, signal) = (runtime.clone(), cancel.clone());
            let thread = tokio::task::spawn_blocking(move || {
                run_on_host_seat(&on, task.as_ref(), &signal, tell, || {
                    run_blocking_body(
                        &task,
                        input,
                        &name,
                        metadata.module,
                        &span,
                        attempt,
                        cancel,
                        BlockingLatch::Signal,
                        calls,
                        runtime,
                    )
                })
            });
            match reports.until(thread).await {
                Ok(result) => result,
                Err(error) => end_of_a_lost_body_task(
                    &error,
                    BodyTaskKind::BlockingThread,
                    format!(
                        "the thread of blocking task '{task_name}' ended with no result: {error}"
                    ),
                ),
            }
        }
    };
    let result = checked_stop_return(task_name, result, scope.cancel_state());
    match scope.cancel_state() {
        SignalState::NotFired
        | SignalState::EndPath
        | SignalState::Fired {
            cause: CancelCause::WorkerDraining,
        } => {
            body.close(&BodyOutcome::of_result(&result));
        }
        SignalState::Fired {
            cause:
                CancelCause::Operator
                | CancelCause::WorkflowEnding
                | CancelCause::WorkflowStopSteps
                | CancelCause::RunCancel
                | CancelCause::WakeUpTimeLimit,
        } => body.close(&BodyOutcome::Cancelled),
        SignalState::Fired {
            cause: CancelCause::ClaimLost,
        } => body.close(&BodyOutcome::ClaimLost),
        SignalState::Fired {
            cause: CancelCause::Deadline,
        } => body.close(&BodyOutcome::TimedOut),
    }
    result
}

/// `run_cancelled` for the isolated run of task `task_id`, whose start write
/// returned at `started_at`. The child writes nothing: the worker writes the
/// end of the run.
async fn send_run_cancelled(
    context: &HostContext,
    task_id: Uuid,
    body: CancelledBody,
    started_at: DateTime<Utc>,
    task_loop: CancelledLoop,
) {
    let frame = ChildFrame::RunCancelled(RunCancelledFrame {
        task_id,
        body,
        started_at,
        rss: read_rss(),
        task_loop,
        child: ChildAfterFrame::ServesOn,
    });
    context.writer.send(frame).await;
}

/// The body of an isolated run ended after a stop of the parent: the work it
/// left is aborted at once, in rounds, and `run_cancelled` reports the run.
/// Work that holds its thread past the rounds is reported `held`: the
/// parent kills the child before the run ends.
async fn end_cancelled_run(
    context: &HostContext,
    task_id: Uuid,
    scope: &RunScope,
    started_at: DateTime<Utc>,
) {
    scope.close();
    let no_left_work = CancelledLoop::NoLeftWork(NoLeftWork::NoTaskLoop);
    let task_loop = match scope.alive() {
        Alive::Nothing => no_left_work,
        Alive::Work { .. } => match (scope.end_in_rounds().await, scope.alive()) {
            (RoundsEnd::Ended, _) | (RoundsEnd::Stuck, Alive::Nothing) => no_left_work,
            (RoundsEnd::Stuck, Alive::Work { count, names }) => {
                CancelledLoop::WorkLeft(left_report(count, names))
            }
        },
    };
    send_run_cancelled(context, task_id, CancelledBody::Ran, started_at, task_loop).await;
}

/// The body returned with work alive (Python `_report_run`,
/// `TaskLoop.end_left_work`): `body_returned` with what it returned and the
/// start of the attempt, then up to `grace` (the task's cancel grace, or the
/// core default when none is declared) for the work, then the cancel rounds.
/// Work that ended gives `left_work_ended`; work that did not stop gives
/// `left_work_stuck`, and the parent kills the child. With a stopped host core
/// the child ends after `left_work_ended`.
async fn end_left_work(
    context: &HostContext,
    facts: &RunFacts,
    scope: &RunScope,
    end: &RunEnd,
    left: perennial_core_model::core::reported_work::LoopHoldsTasks,
    started_at: DateTime<Utc>,
    grace: Duration,
) -> RunAfter {
    let task_id = facts.task_id;
    let returned = body_end_of(end);
    context
        .writer
        .send(ChildFrame::BodyReturned(BodyReturnedFrame {
            task_id,
            returned,
            started_at,
            left,
        }))
        .await;
    let ended = match scope.wait_idle_then_close(grace).await {
        WorkWait::Done => LeftWorkEnd::InGrace,
        WorkWait::StillAlive => {
            scope.close();
            match (scope.end_in_rounds().await, scope.alive()) {
                (RoundsEnd::Ended, _) | (RoundsEnd::Stuck, Alive::Nothing) => {
                    LeftWorkEnd::Cancelled
                }
                (RoundsEnd::Stuck, Alive::Work { count, names }) => {
                    let still = left_report(count, names);
                    context
                        .writer
                        .send(ChildFrame::LeftWorkStuck(LeftWorkStuckFrame {
                            task_id,
                            still,
                        }))
                        .await;
                    return RunAfter::ServesOn;
                }
            }
        }
    };
    scope.close();
    let after = after_body(context, facts.task_id);
    let frame = ChildFrame::LeftWorkEnded(LeftWorkEndedFrame {
        task_id,
        end: ended,
        rss: read_rss(),
    });
    context.writer.send(frame).await;
    after
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn facts_of(run: &SharedRunFrame) -> RunFacts {
    facts_of_impl(run)
}

#[cfg(not(any(test, feature = "test-support")))]
fn facts_of(run: &SharedRunFrame) -> RunFacts {
    facts_of_impl(run)
}

fn facts_of_impl(run: &SharedRunFrame) -> RunFacts {
    RunFacts {
        task_id: run.task_id,
        operation_chain_root: run.operation_chain_root,
        lineage: run.lineage.clone(),
        task_name: run.task_name.clone(),
        queue_name: run.queue_name.clone(),
        attempt: run.attempt,
        max_retries: run.max_retries,
        worker_id: run.worker_id,
        retention_class_id: run.retention_class_id,
        origin_code: run.origin,
        begun_at: run.begun_at,
    }
}

fn run_ref_of(run: &SharedRunFrame) -> RunRef {
    RunRef {
        dispatch: run.dispatch,
        task_id: run.task_id,
    }
}

/// Count a run in flight; `false` when the parent sent more than `seats`.
pub(super) fn take_seat(in_flight: &AtomicUsize, seats: usize) -> bool {
    in_flight
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |held| {
            (held < seats).then_some(held + 1)
        })
        .is_ok()
}

/// The stop frame is valid only with no run in flight. A seat frees its run
/// before the end of the run is queued ([`end_seat_run`]), so a stop that the
/// parent sends after it read the last end finds no run in flight.
pub(super) fn stop_end(in_flight: &AtomicUsize) -> TaskServeEnd {
    match in_flight.load(Ordering::Acquire) {
        0 => TaskServeEnd::Stopped,
        _ => end_at_a_bad_frame(),
    }
}

/// Whether a seat of a shared child met the stopped host core.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CoreStopNotice {
    NotSeen,
    /// The first seat that met it: a run whose frame is queued, a seat that
    /// panicked, or a wake-up whose engine panicked.
    Seen(CoreStopCause),
}

/// The notice of the first seat of a shared child whose core stopped (a run
/// that met the stopped host core, a seat that panicked, or a wake-up whose
/// engine panicked), for its serve loop. Later notices change nothing: the child
/// ends after the first frame that says `ends_itself` (Python
/// `shared_child._end_after_written`), or after the first panic.
#[derive(Clone)]
pub struct CoreStopWatch {
    notice: Arc<watch::Sender<CoreStopNotice>>,
}

impl CoreStopWatch {
    pub fn new() -> Self {
        let (notice, _first_receiver) = watch::channel(CoreStopNotice::NotSeen);
        Self {
            notice: Arc::new(notice),
        }
    }

    /// After the frame of a run is queued: note `after` when the run met the
    /// stopped host core. Never blocks.
    fn note(&self, after: RunAfter) {
        let RunAfter::EndsItself(end) = after else {
            return;
        };
        self.note_cause(CoreStopCause::HostCore(end));
    }

    /// The seat of the run of task `task_id` panicked outside the body: the
    /// child ends. Never blocks.
    fn note_seat_panic(&self, task_id: Uuid, panic: PanicRecord) {
        self.note_cause(CoreStopCause::TaskSeat(TaskSeatPanic {
            task_id,
            cause: panic.text,
        }));
    }

    /// The engine of a wake-up on a seat panicked: the child ends. Never
    /// blocks.
    pub(super) fn note_engine_panic(&self, panic: WakeUpEnginePanic) {
        self.note_cause(CoreStopCause::WakeUpEngine(panic));
    }

    fn note_cause(&self, cause: CoreStopCause) {
        let _changed = self.notice.send_if_modified(|notice| match notice {
            CoreStopNotice::NotSeen => {
                *notice = CoreStopNotice::Seen(cause);
                true
            }
            CoreStopNotice::Seen(_) => false,
        });
    }

    fn subscribe(&self) -> watch::Receiver<CoreStopNotice> {
        self.notice.subscribe()
    }
}

/// Wait until a seat noted that the core stopped; give the cause that the
/// first seat noted. Cancel safe.
async fn first_core_stop(seen: &mut watch::Receiver<CoreStopNotice>) -> CoreStopCause {
    loop {
        if let CoreStopNotice::Seen(end) = &*seen.borrow_and_update() {
            return end.clone();
        }
        seen.changed()
            .await
            .expect("the serve loop holds the sender of the core stop notice while it waits");
    }
}

/// The next step of the serve loop of a shared child: a parent frame, or
/// the stopped host core that a seat met.
enum SharedNext {
    /// Boxed: a parent frame is much larger than a core stop end.
    Frame(Option<Box<ParentFrame>>),
    CoreStopped(CoreStopCause),
}

async fn shared_next(
    frames: &mut mpsc::Receiver<ParentFrame>,
    seen: &mut watch::Receiver<CoreStopNotice>,
) -> SharedNext {
    tokio::select! {
        biased;
        end = first_core_stop(seen) => SharedNext::CoreStopped(end),
        frame = frames.recv() => SharedNext::Frame(frame.map(Box::new)),
    }
}

/// Whether a shared child runs a run now, and what a cancel of it needs.
enum RunLookup<C> {
    InFlight(C),
    NotInFlight,
}

/// One run in flight on a seat: its task, and what a cancel of it needs.
struct InFlightRun<C> {
    task_id: Uuid,
    cancel: C,
}

/// The runs in flight of a shared child, by dispatch, with what a
/// `cancel_run` for each needs. A seat enters its run before the start
/// write and leaves it before it sends the end of the run, so a cancel
/// that finds no run is a cancel of a run that ended. At most `seats` runs.
pub(super) struct InFlightRuns<C> {
    runs: Arc<Mutex<HashMap<DispatchNumber, InFlightRun<C>>>>,
}

impl<C> Clone for InFlightRuns<C> {
    fn clone(&self) -> Self {
        Self {
            runs: Arc::clone(&self.runs),
        }
    }
}

impl<C: Clone> InFlightRuns<C> {
    pub fn new() -> Self {
        Self {
            runs: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<DispatchNumber, InFlightRun<C>>> {
        // A poisoned lock means a panic while it was held; the map is valid.
        self.runs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn enter(&self, run: RunRef, cancel: C) {
        let _replaced = self.lock().insert(
            run.dispatch,
            InFlightRun {
                task_id: run.task_id,
                cancel,
            },
        );
    }

    fn leave(&self, dispatch: DispatchNumber) {
        let _removed = self.lock().remove(&dispatch);
    }

    /// What a cancel of `run` needs, when the child runs it now: the
    /// dispatch is in flight with the same task.
    fn find(&self, run: RunRef) -> RunLookup<C> {
        match self.lock().get(&run.dispatch) {
            Some(in_flight) if in_flight.task_id == run.task_id => {
                RunLookup::InFlight(in_flight.cancel.clone())
            }
            Some(_) | None => RunLookup::NotInFlight,
        }
    }
}

/// Log a cancel of a run that the child does not run.
fn log_ignored_cancel(run: RunRef) {
    tracing::debug!(
        dispatch = run.dispatch.get(),
        task_run_id = %run.task_id,
        "a cancel_run names a run that this child does not run; the run ended first, and the \
         cancel is ignored",
    );
}

/// Free the seat of the run `dispatch`: the run leaves the runs that a
/// cancel can reach, and the count of runs in flight drops.
fn free_seat<C: Clone>(
    in_flight: &AtomicUsize,
    cancels: &InFlightRuns<C>,
    dispatch: DispatchNumber,
) {
    cancels.leave(dispatch);
    let _held_before = in_flight.fetch_sub(1, Ordering::AcqRel);
}

/// End a run on its seat: free the seat ([`free_seat`]), then queue `end`,
/// the end of the run. The parent frees the seat when it reads the end, and
/// may then send `stop` or a new run at once. The seat is free before the
/// end can be read, so neither frame finds the seat still taken (Python
/// `_send_end`).
pub(super) async fn end_seat_run<C: Clone>(
    writer: &FrameWriter,
    in_flight: &AtomicUsize,
    cancels: &InFlightRuns<C>,
    end: SharedResultFrame,
) {
    free_seat(in_flight, cancels, end.run.dispatch);
    writer.send(ChildFrame::SharedResult(end)).await;
}

/// [`end_seat_run`] on a seat thread, which is not a runtime thread.
pub(super) fn end_seat_run_blocking<C: Clone>(
    writer: &FrameWriter,
    in_flight: &AtomicUsize,
    cancels: &InFlightRuns<C>,
    end: SharedResultFrame,
) {
    free_seat(in_flight, cancels, end.run.dispatch);
    writer.send_blocking(ChildFrame::SharedResult(end));
}

// ---------------------------------------------------------------------------
// Shared async
// ---------------------------------------------------------------------------

/// The work of a seat of a shared async child.
pub(super) enum AsyncSeatWork {
    Task {
        timeout: TaskTimeoutMicros,
        grace: CancelGraceMicros,
    },
    Refusal(StoredOptionsRefusal),
}

pub(super) async fn serve_shared_async(
    context: HostContext,
    watch: PollWatch,
    frames: &mut mpsc::Receiver<ParentFrame>,
    seats: usize,
) -> TaskServeEnd {
    // The seats in use are the runs that the run lease watch reads.
    let in_flight = context.held_runs.counter();
    let cancels: InFlightRuns<RunCancelSignal> = InFlightRuns::new();
    let core_stop = CoreStopWatch::new();
    let wake_ups = SeatWakeUpHosts::new(SharedSeatKind::Async, core_stop.clone());
    let mut seen = core_stop.subscribe();
    loop {
        let next = match shared_next(frames, &mut seen).await {
            SharedNext::Frame(frame) => frame.map(|boxed| *boxed),
            SharedNext::CoreStopped(cause) => {
                return end_after_core_stop(&context.writer, &cause).await;
            }
        };
        let run = match next {
            None => return TaskServeEnd::ParentGone,
            Some(ParentFrame::Stop) => return stop_end(&in_flight),
            Some(ParentFrame::SharedRun { run, .. }) => run,
            Some(ParentFrame::CancelRun {
                target: CancelTarget::Shared(target),
                cause,
            }) => {
                match cancels.find(target) {
                    RunLookup::InFlight(signal) => {
                        // A deadline that fired first keeps its cause.
                        let _fired = signal.fire(cancel_cause_of(cause));
                    }
                    RunLookup::NotInFlight => log_ignored_cancel(target),
                }
                continue;
            }
            Some(ParentFrame::SharedRunWakeUp {
                dispatch, wake_up, ..
            }) => match wake_ups.start(&context, &in_flight, seats, dispatch, wake_up) {
                SeatStart::Started => continue,
                SeatStart::Refused => return end_at_a_bad_frame(),
            },
            Some(ParentFrame::WakeUpLingerWake {
                workflow_run_id,
                claim_generation,
            }) => {
                wake_ups.route(
                    workflow_run_id,
                    claim_generation,
                    WakeUpControlSignal::LingerWake,
                );
                continue;
            }
            Some(ParentFrame::SuspendLingerNow {
                workflow_run_id,
                claim_generation,
            }) => {
                wake_ups.route(
                    workflow_run_id,
                    claim_generation,
                    WakeUpControlSignal::SuspendLingerNow,
                );
                continue;
            }
            Some(ParentFrame::CancelWakeUp {
                workflow_run_id,
                claim_generation,
                cause,
            }) => {
                wake_ups.route(
                    workflow_run_id,
                    claim_generation,
                    WakeUpControlSignal::Cancel(cause),
                );
                continue;
            }
            Some(
                ParentFrame::CancelRun {
                    target: CancelTarget::Isolated { .. },
                    ..
                }
                | ParentFrame::Init(_)
                | ParentFrame::Run { .. }
                | ParentFrame::RunWakeUp { .. }
                | ParentFrame::RunLease(_)
                | ParentFrame::Events(_)
                | ParentFrame::AttemptReply(_)
                | ParentFrame::WorkerEndedSpan(_),
            ) => return end_at_a_bad_frame(),
        };
        let work = match run.work.clone() {
            SharedWork::AsyncTask {
                timeout_micros,
                cancel_grace_micros,
            } => AsyncSeatWork::Task {
                timeout: timeout_micros,
                grace: cancel_grace_micros,
            },
            SharedWork::Refusal(refusal) => AsyncSeatWork::Refusal(refusal),
            SharedWork::ThreadTask { .. } => return end_at_a_bad_frame(),
        };
        if !take_seat(&in_flight, seats) {
            return end_at_a_bad_frame();
        }
        // The signal exists before the start write, so a cancel that comes
        // before the body starts reaches the run.
        let signal = RunCancelSignal::new();
        cancels.enter(run_ref_of(&run), signal.clone());
        let seat = AsyncSeat {
            context: context.clone(),
            watch: watch.clone(),
            in_flight: Arc::clone(&in_flight),
            cancels: cancels.clone(),
            signal,
            core_stop: core_stop.clone(),
        };
        tokio::spawn(async_seat_or_panic(seat, run, work));
    }
}

/// What one seat of a shared async child shares with its serve loop: the
/// child's context and poll watch, the count of runs in flight, the runs
/// that a cancel can reach, the cancel signal of this run, and the notice
/// of the stopped host core.
struct AsyncSeat {
    context: HostContext,
    watch: PollWatch,
    in_flight: Arc<AtomicUsize>,
    cancels: InFlightRuns<RunCancelSignal>,
    signal: RunCancelSignal,
    core_stop: CoreStopWatch,
}

/// Runs [`async_seat`]. A panic of it, outside the body of the run, ends the
/// child: the run would have no end, and its seat would never be free again.
async fn async_seat_or_panic(seat: AsyncSeat, run: SharedRunFrame, work: AsyncSeatWork) {
    let core_stop = seat.core_stop.clone();
    let task_id = run.task_id;
    match CatchPanic::new(async_seat(seat, run, work)).await {
        Ok(()) => {}
        Err(panic) => core_stop.note_seat_panic(task_id, panic),
    }
}

async fn async_seat(seat: AsyncSeat, run: SharedRunFrame, work: AsyncSeatWork) {
    let AsyncSeat {
        context,
        watch,
        in_flight,
        cancels,
        signal,
        core_stop,
    } = seat;
    let run_ref = run_ref_of(&run);
    let facts = facts_of(&run);
    let (end, started, after) = match before_start(&context, facts.task_id) {
        RunAfter::EndsItself(stop) => (
            SeatEnd::Finished(core_stopped_before_body(&stop.stop)),
            AttemptStart::Reported {
                started_at: facts.begun_at,
            },
            RunAfter::EndsItself(stop),
        ),
        RunAfter::ServesOn => async_seat_run(&context, &watch, run, &facts, work, signal).await,
    };
    let frame = SharedResultFrame {
        run: run_ref,
        end,
        started_at: started,
        rss: read_rss(),
        child: after_frame(&after),
    };
    end_seat_run(&context.writer, &in_flight, &cancels, frame).await;
    core_stop.note(after);
}

/// The run of an async seat for an already-begun attempt: its end,
/// the start that its frame reports, and what the child does after it.
pub(super) async fn async_seat_run(
    context: &HostContext,
    watch: &PollWatch,
    run: SharedRunFrame,
    facts: &RunFacts,
    work: AsyncSeatWork,
    signal: RunCancelSignal,
) -> (SeatEnd, AttemptStart, RunAfter) {
    let run_ref = run_ref_of(&run);
    let started_at = facts.begun_at;
    let workflow = run.workflow;
    let (end, post) = match (signal.state(), work) {
        (
            SignalState::Fired {
                cause:
                    CancelCause::Operator
                    | CancelCause::WorkflowEnding
                    | CancelCause::WorkflowStopSteps
                    | CancelCause::RunCancel
                    | CancelCause::ClaimLost
                    | CancelCause::WakeUpTimeLimit,
            },
            _,
        ) => cancelled_before_body(context, run_ref).await,
        (
            SignalState::Fired {
                cause: CancelCause::Deadline,
            },
            _,
        ) => unreachable!("{NO_DEADLINE_BEFORE_BODY}"),
        (
            SignalState::NotFired
            | SignalState::EndPath
            | SignalState::Fired {
                cause: CancelCause::WorkerDraining,
            },
            AsyncSeatWork::Refusal(refusal),
        ) => (
            SeatEnd::Finished(refusal_end(&facts.task_name, &refusal)),
            PostBodyCheck::CheckCore,
        ),
        (
            SignalState::NotFired
            | SignalState::EndPath
            | SignalState::Fired {
                cause: CancelCause::WorkerDraining,
            },
            AsyncSeatWork::Task { timeout, grace },
        ) => {
            let body = SeatBody {
                run_ref,
                facts,
                input: run.input,
                span: SpanSource {
                    trace: &run.trace,
                    workflow,
                },
                started_at,
            };
            let limits = SeatLimits { timeout, grace };
            async_body(context, watch, body, limits, signal).await
        }
    };
    let after = match post {
        PostBodyCheck::CheckCore => after_body(context, facts.task_id),
        PostBodyCheck::Skip => RunAfter::ServesOn,
    };
    (end, AttemptStart::Reported { started_at }, after)
}

/// What the async body of task `task_name` (defined in `module`) ended
/// with. Its panic is caught in its poll (`CatchPanic`) and is
/// `UNHANDLED_EXCEPTION` with its record. A join error means the body ended
/// with no result ([`end_of_a_lost_body_task`]).
fn joined_result(
    task_name: &str,
    module: TaskModule,
    joined: Result<Result<RawTaskResult, PanicRecord>, JoinError>,
) -> RawTaskResult {
    match joined {
        Ok(Ok(result)) => result,
        Ok(Err(record)) => RawTaskResult::Err(super::panic::panic_error(task_name, module, record)),
        Err(error) => end_of_a_lost_body_task(
            &error,
            BodyTaskKind::AsyncTask,
            format!("the async body of task '{task_name}' ended with no result: {error}"),
        ),
    }
}

/// How the runtime ran the body of a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyTaskKind {
    /// A thread of the blocking pool: once it runs, nothing cancels it.
    BlockingThread,
    /// A task of the runtime: the end of the runtime cancels it where it waits.
    AsyncTask,
}

/// The end of a task whose body task of `kind` ended with `error` and no
/// result, with `message`. The body's own panic is caught inside the task, so
/// a panic here is of the seat code around it: a defect of the seat. A cancel
/// is the end of the runtime as the child process ends: a blocking thread
/// that is cancelled never began, and an async task may have run in part.
/// Pure.
fn end_of_a_lost_body_task(
    error: &JoinError,
    kind: BodyTaskKind,
    message: String,
) -> RawTaskResult {
    let end = match (error.is_panic(), kind) {
        (true, _) => {
            return RawTaskResult::Err(TaskError::from_built_in_code(
                BuiltInCode::AttemptLostSeatDefect,
                message,
            ))
        }
        (false, BodyTaskKind::BlockingThread) => ClientEnd::BeforeBodyStart,
        (false, BodyTaskKind::AsyncTask) => ClientEnd::ChildProcessEnded,
    };
    RawTaskResult::Err(TaskError::of_client_end(end, message))
}

/// The facts of one run on a seat after its start: its reference, its
/// facts, its input, its stored trace with the workflow node that its start
/// read, and the time that its start write returned.
struct SeatBody<'a> {
    run_ref: RunRef,
    facts: &'a RunFacts,
    input: TaskInputText,
    span: SpanSource<'a>,
    started_at: DateTime<Utc>,
}

/// The deadline and the cancel grace of a shared async run.
#[derive(Debug, Clone, Copy)]
struct SeatLimits {
    timeout: TaskTimeoutMicros,
    grace: CancelGraceMicros,
}

/// A cancel came after the start write and before the body started: the
/// body does not start. `cancel_fired`, then the end.
async fn cancelled_before_body(context: &HostContext, run_ref: RunRef) -> (SeatEnd, PostBodyCheck) {
    context.writer.send(ChildFrame::CancelFired(run_ref)).await;
    (
        SeatEnd::Cancelled(CancelledBody::NotStarted),
        PostBodyCheck::Skip,
    )
}

/// The body of a shared async run, inside the span of its body scope. The
/// scope is closed with what the body returned, with `TimedOut` at the
/// deadline, or with `Cancelled` at an operator cancel (the signal `signal`
/// of the run fired with the operator cause): the body may run on in the
/// cancel grace, and the span ends when the body ends or is dropped.
async fn async_body(
    context: &HostContext,
    watch: &PollWatch,
    body: SeatBody<'_>,
    limits: SeatLimits,
    signal: RunCancelSignal,
) -> (SeatEnd, PostBodyCheck) {
    let SeatLimits { timeout, grace } = limits;
    let SeatBody {
        run_ref,
        facts,
        input,
        span,
        started_at,
    } = body;
    let (task, module, input): (Arc<dyn AsyncTaskFn>, TaskModule, Vec<u8>) =
        match prepare(&context.code, &facts.task_name, input) {
            Prepared::Ended(end) => {
                return (SeatEnd::Finished(end), PostBodyCheck::CheckCore);
            }
            Prepared::Body { task, input } => match *task {
                RegisteredTask::Async { task, metadata } => (task, metadata.module, input),
                RegisteredTask::Blocking { .. } => {
                    return (
                        SeatEnd::Finished(kind_mismatch_end(&facts.task_name, "shared async")),
                        PostBodyCheck::CheckCore,
                    )
                }
            },
        };
    let attempt = context.read_by_body(facts.task_attempt(), facts.retention_class_id);
    let scope = RunScope::timed(watch.register(run_ref), attempt, signal);
    let open = context
        .body_scope
        .open(facts, ExecutionMode::SharedAsync, span);
    let calls = context.relay.attempt_of(AttemptOccupant::Shared {
        dispatch: run_ref.dispatch,
        task_id: run_ref.task_id,
    });
    let cancel = scope.cancel_signal();
    // The clock begins before the wait, so the body never has more than its timeout.
    let mut deadline = BodyTimeLimit::new(
        cancel.clone(),
        Duration::from_micros(timeout.get()),
        tokio::time::Instant::now(),
    );
    let not_begun = cancel.waits_for_its_host();
    let body = async_body_in(task, input, open.span(), calls, not_begun);
    let mut handle = scope.spawn_body(&facts.task_name, body);
    let mut progress = AsyncProgress::new(run_ref, facts.log(span.workflow), cancel.clone());
    let mut deadline_applies = DeadlineApplies::Yes;
    let outcome = loop {
        // An arm that ends the run breaks out of the loop with its end; an
        // arm that does not (the deadline of a run in its end path, a
        // progress tick) lets the wait go on. The end of the body is asked
        // first: the seat can be polled after both the body and the deadline,
        // and a body that returned in time has its result.
        tokio::select! {
            biased;
            joined = &mut handle => {
                let result = joined_result(&facts.task_name, module, joined);
                let result =
                    checked_stop_return(&facts.task_name, result, scope.cancel_state());
                break match scope.cancel_state() {
                    SignalState::NotFired
                    | SignalState::EndPath
                    | SignalState::Fired {
                        cause: CancelCause::WorkerDraining,
                    } => {
                        open.close(&BodyOutcome::of_result(&result));
                        // The scan of a long result runs off the runtime worker: no
                        // other run, timer or deadline waits for it.
                        let end = in_end_path(end_work_of(&result), || {
                            result_end(&facts.task_name, result)
                        });
                        after_return(context, run_ref, &scope, end, grace, started_at).await
                    }
                    SignalState::Fired {
                        cause:
                            CancelCause::Operator
                            | CancelCause::WorkflowEnding
                            | CancelCause::WorkflowStopSteps
                            | CancelCause::RunCancel
                            | CancelCause::WakeUpTimeLimit,
                    } => {
                        // The body returned after the operator/wake-up cancel: what it
                        // returned is dropped.
                        open.close(&BodyOutcome::Cancelled);
                        stop_after_cancel(context, run_ref, &scope, grace).await
                    }
                    SignalState::Fired { cause: CancelCause::ClaimLost } => {
                        // The body returned after the stop of the lost claim:
                        // what it returned is dropped.
                        open.close(&BodyOutcome::ClaimLost);
                        stop_after_cancel(context, run_ref, &scope, grace).await
                    }
                    SignalState::Fired { cause: CancelCause::Deadline } => {
                        unreachable!("the seat fires the deadline only after the deadline won")
                    }
                };
            }
            step = deadline.next(), if deadline_applies == DeadlineApplies::Yes => {
                match step {
                    LimitStep::Passed => {}
                    LimitStep::Moves { left } => {
                        deadline_applies =
                            deadline_moved(context, run_ref, scope.cancel_state(), left).await;
                        continue;
                    }
                }
                match scope.fire_cancel(CancelCause::Deadline) {
                    Fire::Won => {
                        open.close(&BodyOutcome::TimedOut);
                        // The body runs on: it sees the signal and has the grace to
                        // end.
                        context.writer.send(ChildFrame::DeadlineFired(run_ref)).await;
                        stop_after_signal(context, run_ref, &scope, grace).await;
                        break (SeatEnd::TimedOut, PostBodyCheck::Skip);
                    }
                    Fire::AlreadyFired => {
                        // A stop of the parent fired first: the deadline adds
                        // nothing.
                        let cause = cancel.fired_cause().await;
                        open.close(&BodyOutcome::of_parent_stop(cause));
                        break stop_after_cancel(context, run_ref, &scope, grace).await;
                    }
                    Fire::EndPath => {
                        // The body returned first: the deadline no longer
                        // applies. The run waits on for its end path and for a
                        // stop.
                        deadline_applies = DeadlineApplies::No;
                    }
                }
            }
            cause = cancel.cancelling_cause() => {
                // Before the deadline branch fires it, only a cancelling stop of the
                // parent (operator cancel, lost claim, or wake-up time limit) fires
                // this arm. Advisory WorkerDraining notifies the body without dropping
                // its return.
                open.close(&BodyOutcome::of_parent_stop(cause));
                break stop_after_cancel(context, run_ref, &scope, grace).await;
            }
            () = progress.next_tick() => {
                // The end path works: tell the parent, so that its backstop
                // does not end a child that moves. A report is a slot entry; it
                // never waits.
                let _report = progress.report(&context.writer);
            }
        }
    };
    scope.close();
    watch.unregister(run_ref.dispatch);
    outcome
}

/// The timeout of a body was due, and the body, which waited for its host, has
/// `left` of it. Tells the parent, which has a clock of the run too, and gives
/// whether the deadline still applies. A body that returned (`state`) has no
/// deadline, so the parent gets no frame: its end path reports its own progress.
async fn deadline_moved(
    context: &HostContext,
    run: RunRef,
    state: SignalState,
    left: Duration,
) -> DeadlineApplies {
    match state {
        SignalState::EndPath => DeadlineApplies::No,
        SignalState::NotFired | SignalState::Fired { cause: _ } => {
            let moved = DeadlineMovedFrame {
                run,
                left: time_left(left),
            };
            context.writer.send(ChildFrame::DeadlineMoved(moved)).await;
            DeadlineApplies::Yes
        }
    }
}

/// What a body has left of its timeout, for the parent. Never more than the
/// timeout, which has the bound of the frame. A part of a microsecond counts as
/// one, so the parent never has the shorter time. Pure.
fn time_left(left: Duration) -> TimeLeftMicros {
    let micros = u64::try_from(left.as_nanos().div_ceil(1_000)).unwrap_or(u64::MAX);
    let Some(left) = TimeLeftMicros::new(micros) else {
        unreachable!("a body has at most its timeout left, not {left:?}")
    };
    left
}

/// Whether the deadline of a shared async run still applies. It stops
/// applying when the body returned first (the latch of the end path).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeadlineApplies {
    Yes,
    No,
}

/// The body returned before its deadline: the deadline no longer applies.
/// Work it left gets the cancel grace, then `leftover_cancel` and the
/// cancel rounds, then `leftover_stuck`, each with the start of the attempt;
/// the run keeps its seat until that work ends or the parent kills the
/// child. The end is what the body returned.
async fn after_return(
    context: &HostContext,
    run_ref: RunRef,
    scope: &RunScope,
    end: RunEnd,
    grace: CancelGraceMicros,
    started_at: DateTime<Utc>,
) -> (SeatEnd, PostBodyCheck) {
    if let Alive::Nothing = scope.close_when_idle() {
        return (SeatEnd::Finished(end), PostBodyCheck::CheckCore);
    }
    let grace = Duration::from_micros(grace.get());
    if scope.wait_idle_then_close(grace).await == WorkWait::Done {
        return (SeatEnd::Finished(end), PostBodyCheck::CheckCore);
    }
    let returned = body_end_of(&end);
    context
        .writer
        .send(ChildFrame::LeftoverCancel(LeftoverCancelFrame {
            run: run_ref,
            returned: returned.clone(),
            started_at,
        }))
        .await;
    scope.close();
    if scope.end_in_rounds().await == RoundsEnd::Ended {
        return (SeatEnd::Finished(end), PostBodyCheck::Skip);
    }
    if let Alive::Work { count, names } = scope.alive() {
        context
            .writer
            .send(ChildFrame::LeftoverStuck(LeftoverStuckFrame {
                run: run_ref,
                work: stuck_report(count, names),
                returned,
                started_at,
            }))
            .await;
        scope.wait_all_ended().await;
    }
    (SeatEnd::Finished(end), PostBodyCheck::Skip)
}

/// After an operator cancel reached the body of a shared async run:
/// `cancel_fired`, then the stop of [`stop_after_signal`]. The end is
/// cancelled whatever the body returns.
async fn stop_after_cancel(
    context: &HostContext,
    run_ref: RunRef,
    scope: &RunScope,
    grace: CancelGraceMicros,
) -> (SeatEnd, PostBodyCheck) {
    context.writer.send(ChildFrame::CancelFired(run_ref)).await;
    stop_after_signal(context, run_ref, scope, grace).await;
    (SeatEnd::Cancelled(CancelledBody::Ran), PostBodyCheck::Skip)
}

/// After the run's cancel signal fired, at its deadline or at an operator
/// cancel: when anything of the run (the body or its work) is alive after
/// the cancel grace, report the second cancel and drop it all in rounds;
/// then report what is stuck, and wait for the end. A run that ended within
/// the grace sends no second cancel, so the parent records that the body
/// returned after the signal.
async fn stop_after_signal(
    context: &HostContext,
    run_ref: RunRef,
    scope: &RunScope,
    grace: CancelGraceMicros,
) {
    let grace = Duration::from_micros(grace.get());
    if scope.wait_idle_then_close(grace).await == WorkWait::Done {
        return;
    }
    context.writer.send(ChildFrame::SecondCancel(run_ref)).await;
    scope.close();
    if scope.end_in_rounds().await == RoundsEnd::Ended {
        return;
    }
    if let Alive::Work { count, names } = scope.alive() {
        context
            .writer
            .send(ChildFrame::RunStuck(RunStuckFrame {
                run: run_ref,
                work: stuck_report(count, names),
            }))
            .await;
        // The run keeps its seat until all of it ends or the parent kills
        // the child; the end is the timeout or the cancel either way.
        scope.wait_all_ended().await;
    }
}

/// Whether a run's blocked poll was reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockReport {
    NotReported,
    Reported,
}

/// What the poll watch times under one dispatch number.
#[derive(Clone, Copy)]
enum WatchedOccupant {
    /// The body and the work of a task run.
    Run(RunRef),
    /// The body of the wake-up of `workflow_run_id`: it belongs to no task
    /// run, so a report of it names the wake-up.
    WakeUp { workflow_run_id: Uuid },
}

struct WatchedRun {
    occupant: WatchedOccupant,
    /// The poll starts of the run's body and of each piece of its work.
    polls: RunPolls,
    report: BlockReport,
}

/// The poll watch of a shared async child: a thread of its own, so a body
/// that holds every runtime thread cannot keep it from reporting. The same
/// thread reads the host loop when the app gives one; in a shared thread
/// child it reads only that loop, and no run registers polls on it.
#[derive(Clone)]
pub(super) struct PollWatch {
    runs: Arc<Mutex<HashMap<DispatchNumber, WatchedRun>>>,
    epoch: Instant,
}

fn lock_runs(
    runs: &Mutex<HashMap<DispatchNumber, WatchedRun>>,
) -> MutexGuard<'_, HashMap<DispatchNumber, WatchedRun>> {
    // A poisoned lock means a panic while it was held; the map is valid.
    runs.lock().unwrap_or_else(PoisonError::into_inner)
}

impl PollWatch {
    /// A watch with no thread: its owner makes the passes
    /// ([`Self::reports_of_pass`]). The watch thread of a child never ends, so
    /// a child in the process of its parent has none.
    pub(super) fn without_thread(epoch: Instant) -> Self {
        Self {
            runs: Arc::new(Mutex::new(HashMap::new())),
            epoch,
        }
    }

    /// Start the watch thread. Each pass reads every run once, then the
    /// host loop of `host` once.
    pub fn start(
        writer: crate::worker::executor::child_host::frame_writer::FrameWriter,
        host: HostLoopWatched,
    ) -> io::Result<Self> {
        let watch = Self {
            runs: Arc::new(Mutex::new(HashMap::new())),
            epoch: Instant::now(),
        };
        let thread_watch = watch.clone();
        let mut passes = thread_watch.passes();
        let mut host_watch = host.start();
        thread::Builder::new()
            .name(POLL_WATCH_THREAD_NAME.to_owned())
            .spawn(move || loop {
                thread::sleep(POLL_WATCH_INTERVAL);
                for frame in thread_watch.reports_of_pass(&mut passes) {
                    writer.send_blocking(frame);
                }
                match host_watch.pass() {
                    HostPass::NoReport => {}
                    HostPass::Blocked {
                        blocked_ms,
                        culprit,
                    } => {
                        let place = host_watch.place();
                        writer.send_blocking(thread_watch.host_loop_frame(
                            blocked_ms,
                            culprit,
                            place.as_deref(),
                        ));
                    }
                }
            })?;
        Ok(watch)
    }

    /// The `loop_blocked` frame of a host loop that has not turned for
    /// `blocked_ms`, not counting the end-path time that the host
    /// bracketed. The culprit is the run of the held task, or the held
    /// wake-up, while it is in flight on a seat; else none is named. The
    /// location is `place`, the source line that holds the loop, or a fixed
    /// text when the host cannot tell.
    pub(super) fn host_loop_frame(
        &self,
        blocked_ms: u64,
        culprit: HostCulprit,
        place: Option<&str>,
    ) -> ChildFrame {
        let culprit = match culprit {
            HostCulprit::Unknown => LoopCulprit::Unknown,
            HostCulprit::Run(task_id) => lock_runs(&self.runs)
                .values()
                .find_map(|watched| match watched.occupant {
                    WatchedOccupant::Run(run) if run.task_id == task_id => Some(run),
                    WatchedOccupant::Run(_) | WatchedOccupant::WakeUp { .. } => None,
                })
                .map_or(LoopCulprit::Unknown, LoopCulprit::Run),
            HostCulprit::WakeUp(held) => lock_runs(&self.runs)
                .iter()
                .find_map(|(dispatch, watched)| match watched.occupant {
                    WatchedOccupant::WakeUp { workflow_run_id } if workflow_run_id == held => {
                        Some(LoopCulprit::WakeUp {
                            dispatch: *dispatch,
                            workflow_run_id,
                        })
                    }
                    WatchedOccupant::Run(_) | WatchedOccupant::WakeUp { .. } => None,
                })
                .unwrap_or(LoopCulprit::Unknown),
        };
        ChildFrame::LoopBlocked(LoopBlockedFrame {
            culprit,
            blocked_micros: micros_of_millis(blocked_ms),
            location: BlockedWhere::cut(place.unwrap_or(HOST_LOOP_LOCATION)),
        })
    }

    /// Watch the polls of `run`: the run's scope times its body and each
    /// piece of its work in the returned polls.
    pub fn register(&self, run: RunRef) -> RunPolls {
        let polls = RunPolls::new(self.epoch);
        lock_runs(&self.runs).insert(
            run.dispatch,
            WatchedRun {
                occupant: WatchedOccupant::Run(run),
                polls: polls.clone(),
                report: BlockReport::NotReported,
            },
        );
        polls
    }

    /// Watch the polls of the body of the wake-up with `dispatch` of the
    /// workflow run `workflow_run_id`.
    fn register_wake_up(&self, dispatch: DispatchNumber, workflow_run_id: Uuid) -> RunPolls {
        let polls = RunPolls::new(self.epoch);
        lock_runs(&self.runs).insert(
            dispatch,
            WatchedRun {
                occupant: WatchedOccupant::WakeUp { workflow_run_id },
                polls: polls.clone(),
                report: BlockReport::NotReported,
            },
        );
        polls
    }

    fn unregister(&self, dispatch: DispatchNumber) {
        let _removed = lock_runs(&self.runs).remove(&dispatch);
    }

    /// The time now on the clock of the poll starts: milliseconds after the
    /// epoch, plus 1.
    fn now_ms(&self) -> u64 {
        millis_since(self.epoch).saturating_add(1)
    }

    /// The passes of a watch that starts now.
    pub fn passes(&self) -> WatchPasses {
        WatchPasses::starting_at(self.now_ms())
    }

    /// The `loop_blocked` frames of one pass of the watch thread, whose
    /// earlier passes are in `passes`: no poll counts the time before the
    /// last pass after this process stood still ([`WatchPasses`]).
    pub(super) fn reports_of_pass(&self, passes: &mut WatchPasses) -> Vec<ChildFrame> {
        let now = self.now_ms();
        self.reports_counted_from(passes.count_from(now), now, LOOP_BLOCK_LIMIT)
    }

    /// The frames of a pass now, each poll counted from its start.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn blocked_reports(&self) -> Vec<ChildFrame> {
        self.blocked_reports_after(LOOP_BLOCK_LIMIT)
    }

    /// [`Self::blocked_reports`] with `block_limit` in place of the limit of
    /// the protocol.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn blocked_reports_after(&self, block_limit: Duration) -> Vec<ChildFrame> {
        self.reports_counted_from(0, self.now_ms(), block_limit)
    }

    /// The `loop_blocked` frames of runs whose body or work has a poll in
    /// progress past `block_limit` at `now`, each run reported once. The time
    /// before `count_from` does not count. The location is the task name for
    /// the body, the work's name for work.
    pub(super) fn reports_counted_from(
        &self,
        count_from: u64,
        now: u64,
        block_limit: Duration,
    ) -> Vec<ChildFrame> {
        let limit = u64::try_from(block_limit.as_millis()).unwrap_or(u64::MAX);
        let counted_ms = now.saturating_sub(count_from);
        let mut runs = lock_runs(&self.runs);
        let mut frames = Vec::new();
        for (dispatch, watched) in runs.iter_mut() {
            let (blocked_ms, location) = match watched.polls.longest_poll(now) {
                PollsNow::NoPollInProgress => continue,
                PollsNow::Longest {
                    blocked_ms,
                    location,
                } => (blocked_ms.min(counted_ms), location),
            };
            if blocked_ms >= limit && watched.report == BlockReport::NotReported {
                watched.report = BlockReport::Reported;
                let culprit = match watched.occupant {
                    WatchedOccupant::Run(run) => LoopCulprit::Run(run),
                    WatchedOccupant::WakeUp { workflow_run_id } => LoopCulprit::WakeUp {
                        dispatch: *dispatch,
                        workflow_run_id,
                    },
                };
                frames.push(ChildFrame::LoopBlocked(LoopBlockedFrame {
                    culprit,
                    blocked_micros: micros_of_millis(blocked_ms),
                    location,
                }));
            }
        }
        frames
    }
}

/// Leaves the poll watch when the timed body of a wake-up is dropped.
struct LeaveWatch {
    watch: PollWatch,
    dispatch: DispatchNumber,
}

impl Drop for LeaveWatch {
    fn drop(&mut self) {
        self.watch.unregister(self.dispatch);
    }
}

impl TimedBodies for PollWatch {
    fn timed(
        &self,
        dispatch: DispatchNumber,
        workflow_run_id: Uuid,
        body: BodyFuture,
    ) -> BodyFuture {
        let polls = self.register_wake_up(dispatch, workflow_run_id);
        let started = polls.start_of(0, WAKE_UP_BODY_LOCATION);
        let timed = Watched::new(body, started, self.epoch);
        let leave = LeaveWatch {
            watch: self.clone(),
            dispatch,
        };
        Box::pin(async move {
            let _leave = leave;
            timed.await
        })
    }
}

// ---------------------------------------------------------------------------
// Shared thread
// ---------------------------------------------------------------------------

/// The work of a seat of a shared thread child.
enum ThreadSeatWork {
    Task { timeout: TaskTimeoutMicros },
    Refusal(StoredOptionsRefusal),
}

/// Whether the serve loop queued the `cancel_fired` frame of a thread run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelReport {
    NotQueued,
    Queued,
}

/// What a cancel of one thread run needs: its gate, its cancel signal (the
/// body reads it on its thread), and the mark that the serve loop queued
/// `cancel_fired`.
#[derive(Clone)]
struct ThreadSeatCancel {
    gate: Arc<RunGate>,
    signal: RunCancelSignal,
    report: Arc<watch::Sender<CancelReport>>,
}

impl ThreadSeatCancel {
    fn new() -> Self {
        let (report, _first_receiver) = watch::channel(CancelReport::NotQueued);
        Self {
            gate: Arc::new(RunGate::new()),
            signal: RunCancelSignal::new(),
            report: Arc::new(report),
        }
    }
}

/// Serves the runs of a shared thread child: each takes a seat, and runs
/// as one job on the seat thread that `threads` started at boot.
pub(super) async fn serve_shared_thread(
    context: HostContext,
    frames: &mut mpsc::Receiver<ParentFrame>,
    seats: usize,
    threads: SeatThreads,
) -> TaskServeEnd {
    // The seats in use are the runs that the run lease watch reads.
    let in_flight = context.held_runs.counter();
    let cancels: InFlightRuns<ThreadSeatCancel> = InFlightRuns::new();
    let runtime = tokio::runtime::Handle::current();
    let core_stop = CoreStopWatch::new();
    let wake_ups = SeatWakeUpHosts::new(SharedSeatKind::Thread, core_stop.clone());
    let mut seen = core_stop.subscribe();
    loop {
        let next = match shared_next(frames, &mut seen).await {
            SharedNext::Frame(frame) => frame.map(|boxed| *boxed),
            SharedNext::CoreStopped(cause) => {
                return end_after_core_stop(&context.writer, &cause).await;
            }
        };
        let run = match next {
            None => return TaskServeEnd::ParentGone,
            Some(ParentFrame::Stop) => return stop_end(&in_flight),
            Some(ParentFrame::SharedRun { run, .. }) => run,
            Some(ParentFrame::CancelRun {
                target: CancelTarget::Shared(target),
                cause,
            }) => {
                cancel_thread_run(&context, &cancels, target, cause).await;
                continue;
            }
            Some(ParentFrame::SharedRunWakeUp {
                dispatch, wake_up, ..
            }) => match wake_ups.start(&context, &in_flight, seats, dispatch, wake_up) {
                SeatStart::Started => continue,
                SeatStart::Refused => return end_at_a_bad_frame(),
            },
            Some(ParentFrame::WakeUpLingerWake {
                workflow_run_id,
                claim_generation,
            }) => {
                wake_ups.route(
                    workflow_run_id,
                    claim_generation,
                    WakeUpControlSignal::LingerWake,
                );
                continue;
            }
            Some(ParentFrame::SuspendLingerNow {
                workflow_run_id,
                claim_generation,
            }) => {
                wake_ups.route(
                    workflow_run_id,
                    claim_generation,
                    WakeUpControlSignal::SuspendLingerNow,
                );
                continue;
            }
            Some(ParentFrame::CancelWakeUp {
                workflow_run_id,
                claim_generation,
                cause,
            }) => {
                wake_ups.route(
                    workflow_run_id,
                    claim_generation,
                    WakeUpControlSignal::Cancel(cause),
                );
                continue;
            }
            Some(
                ParentFrame::CancelRun {
                    target: CancelTarget::Isolated { .. },
                    ..
                }
                | ParentFrame::Init(_)
                | ParentFrame::Run { .. }
                | ParentFrame::RunWakeUp { .. }
                | ParentFrame::RunLease(_)
                | ParentFrame::Events(_)
                | ParentFrame::AttemptReply(_)
                | ParentFrame::WorkerEndedSpan(_),
            ) => return end_at_a_bad_frame(),
        };
        let work = match run.work.clone() {
            SharedWork::ThreadTask { timeout_micros } => ThreadSeatWork::Task {
                timeout: timeout_micros,
            },
            SharedWork::Refusal(refusal) => ThreadSeatWork::Refusal(refusal),
            SharedWork::AsyncTask { .. } => return end_at_a_bad_frame(),
        };
        if !take_seat(&in_flight, seats) {
            return end_at_a_bad_frame();
        }
        let run_ref = run_ref_of(&run);
        let seat_cancel = ThreadSeatCancel::new();
        cancels.enter(run_ref, seat_cancel.clone());
        let seat = ThreadSeat {
            context: context.clone(),
            runtime: runtime.clone(),
            in_flight: Arc::clone(&in_flight),
            cancels: cancels.clone(),
            cancel: seat_cancel,
            core_stop: core_stop.clone(),
        };
        let job: SeatJob = Box::new(move || thread_seat_or_panic(&seat, run, work));
        if let Err(refused) = threads.run(job) {
            // No start was written: the row is still CLAIMED.
            let frame = SharedResultFrame {
                run: run_ref,
                end: SeatEnd::Finished(RunEnd::WorkerFailure(FailureDetail::cut(&format!(
                    "the seat threads of the child cannot take the run: {refused}"
                )))),
                started_at: AttemptStart::NotReported,
                rss: read_rss(),
                child: ChildAfterFrame::ServesOn,
            };
            end_seat_run(&context.writer, &in_flight, &cancels, frame).await;
        }
    }
}

/// The seat threads of a thread child of `seats` seats, for the tests of
/// the serve loop.
#[cfg(any(test, feature = "test-support"))]
pub(super) fn seat_threads_for_test(seats: usize) -> SeatThreads {
    let seats = std::num::NonZeroUsize::new(seats).expect("a test has a seat");
    SeatThreads::start(seats, SEAT_THREAD_NAME).expect("the test seat threads start")
}

/// A cancel of the thread run `target` for `cause` (an operator cancel, or
/// the loss of the claim). A body that runs gets the
/// cancel in its cancel state, and `cancel_fired` is queued at once; the
/// thread runs on. A cancel before the body starts is kept for the seat,
/// which sends `cancel_fired` itself. A body whose end path runs gets the
/// cancel in its cancel state and no frame: its seat thread sends
/// `cancel_fired` after the end path stopped. A run that ended, or whose
/// deadline fired first, ignores the cancel.
async fn cancel_thread_run(
    context: &HostContext,
    cancels: &InFlightRuns<ThreadSeatCancel>,
    target: RunRef,
    cause: CancelRunCause,
) {
    let RunLookup::InFlight(seat) = cancels.find(target) else {
        log_ignored_cancel(target);
        return;
    };
    if matches!(cause, CancelRunCause::WorkerDraining) {
        let _fired = seat.signal.fire(CancelCause::WorkerDraining);
        return;
    }
    match seat.gate.cancel(cause) {
        GateCancel::BodyRunning => {
            let _fired = seat.signal.fire(cancel_cause_of(cause));
            context.writer.send(ChildFrame::CancelFired(target)).await;
            let _earlier = seat.report.send_replace(CancelReport::Queued);
        }
        GateCancel::BeforeBody => {
            let _fired = seat.signal.fire(cancel_cause_of(cause));
        }
        GateCancel::EndPath => {
            // The end path stops at its next block. `cancel_fired` waits for
            // that: the seat thread sends it after its end path stopped.
            let _fired = seat.signal.fire(cancel_cause_of(cause));
        }
        GateCancel::RunEnded => log_ignored_cancel(target),
    }
}

/// What one seat thread of a shared thread child shares with its serve
/// loop: the child's context and runtime, the count of runs in flight, the
/// runs that a cancel can reach, the cancel of this run, and the notice of
/// the stopped host core.
struct ThreadSeat {
    context: HostContext,
    runtime: tokio::runtime::Handle,
    in_flight: Arc<AtomicUsize>,
    cancels: InFlightRuns<ThreadSeatCancel>,
    cancel: ThreadSeatCancel,
    core_stop: CoreStopWatch,
}

/// Runs [`thread_seat`] on the thread of the seat. A panic of it, outside the
/// body of the run, ends the child, as in [`async_seat_or_panic`].
fn thread_seat_or_panic(seat: &ThreadSeat, run: SharedRunFrame, work: ThreadSeatWork) {
    let task_id = run.task_id;
    match catch_body_panic(|| thread_seat(seat, run, work)) {
        Ok(()) => {}
        Err(panic) => seat.core_stop.note_seat_panic(task_id, panic),
    }
}

fn thread_seat(seat: &ThreadSeat, run: SharedRunFrame, work: ThreadSeatWork) {
    let run_ref = run_ref_of(&run);
    let facts = facts_of(&run);
    let (end, started, after) = match before_start(&seat.context, facts.task_id) {
        RunAfter::EndsItself(stop) => (
            SeatEnd::Finished(core_stopped_before_body(&stop.stop)),
            AttemptStart::Reported {
                started_at: facts.begun_at,
            },
            RunAfter::EndsItself(stop),
        ),
        RunAfter::ServesOn => thread_seat_run(seat, run, &facts, work),
    };
    let frame = SharedResultFrame {
        run: run_ref,
        end,
        started_at: started,
        rss: read_rss(),
        child: after_frame(&after),
    };
    end_seat_run_blocking(&seat.context.writer, &seat.in_flight, &seat.cancels, frame);
    seat.core_stop.note(after);
}

/// The run of a thread seat for an already-begun attempt: its end,
/// the start that its frame reports, and what the child does after it.
fn thread_seat_run(
    seat: &ThreadSeat,
    run: SharedRunFrame,
    facts: &RunFacts,
    work: ThreadSeatWork,
) -> (SeatEnd, AttemptStart, RunAfter) {
    let ThreadSeat { context, .. } = seat;
    let run_ref = run_ref_of(&run);
    let started_at = facts.begun_at;
    let span = SpanSource {
        trace: &run.trace,
        workflow: run.workflow,
    };
    let (end, post) = match work {
        ThreadSeatWork::Refusal(refusal) => {
            let end = refusal_end(&facts.task_name, &refusal);
            end_without_body(context, run_ref, &seat.cancel.gate, end)
        }
        ThreadSeatWork::Task { timeout } => {
            let body = ThreadBody {
                run_ref,
                facts,
                input: run.input,
                span,
                timeout,
            };
            thread_body(seat, body)
        }
    };
    let after = match post {
        PostBodyCheck::CheckCore => after_body(context, facts.task_id),
        PostBodyCheck::Skip => RunAfter::ServesOn,
    };
    (end, AttemptStart::Reported { started_at }, after)
}

/// The body has not started.
const GATE_STARTING: u8 = 0;
/// The body runs.
const GATE_RUNNING: u8 = 1;
/// The body returned first.
const GATE_RETURNED: u8 = 2;
/// The deadline fired first.
const GATE_DEADLINE_FIRED: u8 = 3;
/// An operator cancel came before the body started.
const GATE_CANCELLED_BEFORE_BODY: u8 = 4;
/// An operator cancel came first while the body ran.
const GATE_CANCEL_FIRED: u8 = 5;
/// The stop of a lost claim came first while the body ran.
const GATE_CLAIM_LOST_FIRED: u8 = 6;
/// The body returned first and its end path runs ([`RunGate::enter_end_path`]).
const GATE_END_PATH: u8 = 7;
/// An operator cancel stopped the end path.
const GATE_END_PATH_CANCEL_STOPPED: u8 = 8;
/// The stop of a lost claim stopped the end path.
const GATE_END_PATH_CLAIM_LOST_STOPPED: u8 = 9;
/// A wake-up time limit stop came first while the body ran.
const GATE_WAKE_UP_TIME_LIMIT_FIRED: u8 = 10;
/// A wake-up time limit stop stopped the end path.
const GATE_END_PATH_WAKE_UP_TIME_LIMIT_STOPPED: u8 = 11;
/// A workflow-ending stop came first while the body ran.
const GATE_WORKFLOW_ENDING_FIRED: u8 = 12;
/// A workflow-ending stop stopped the end path.
const GATE_END_PATH_WORKFLOW_ENDING_STOPPED: u8 = 13;
/// A workflow-stop-steps stop came first while the body ran.
const GATE_WORKFLOW_STOP_STEPS_FIRED: u8 = 14;
/// A workflow-stop-steps stop stopped the end path.
const GATE_END_PATH_WORKFLOW_STOP_STEPS_STOPPED: u8 = 15;
/// A run-cancel stop came first while the body ran.
const GATE_RUN_CANCEL_FIRED: u8 = 16;
/// A run-cancel stop stopped the end path.
const GATE_END_PATH_RUN_CANCEL_STOPPED: u8 = 17;

/// Which came first for a thread run whose body ran: its return, its
/// deadline, or a stop of the parent (an operator cancel, or a lost claim).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateEnd {
    /// The body returned first, with its end path latched or not.
    Returned,
    DeadlineFired,
    /// A stop came while the body ran; its `cancel_fired` is queued.
    CancelFired {
        cause: CancelRunCause,
    },
    /// A stop came in the end path of the body. No frame is queued: the
    /// seat thread sends `cancel_fired` after its end path stopped.
    EndPathStopped {
        cause: CancelRunCause,
    },
}

/// Whether the body of a thread run starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BodyStart {
    Start,
    /// An operator cancel came first: the body does not start.
    CancelledBeforeBody,
}

/// What the deadline of a thread run found at its gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DeadlineFire {
    /// The body runs and no stop came: the run ends as a timeout.
    Won,
    /// A stop of the parent came first, while the body ran: the run keeps the
    /// end of that stop, and a body that still runs has no time left.
    AfterStop,
    /// The body returned first: its deadline no longer applies.
    Lost,
}

/// What an operator cancel found at the gate of a thread run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateCancel {
    /// The body runs: the cancel won; the body sees it in its cancel state.
    BodyRunning,
    /// The body has not started: it will not start.
    BeforeBody,
    /// The body returned, its deadline fired, or the run ended with no body:
    /// the cancel changes nothing.
    RunEnded,
    /// The body returned and its end path runs: the cancel stops the end
    /// path. The caller fires the signal and sends no frame.
    EndPath,
}

/// One gate per thread run. The body starts once, unless an operator cancel
/// came first; then exactly one of the return, the deadline and an operator
/// cancel wins.
pub struct RunGate(AtomicU8);

impl RunGate {
    pub fn new() -> Self {
        Self(AtomicU8::new(GATE_STARTING))
    }

    /// The body is about to start: `Start`, unless an operator cancel came
    /// first.
    pub(super) fn begin_body(&self) -> BodyStart {
        match self.0.compare_exchange(
            GATE_STARTING,
            GATE_RUNNING,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => BodyStart::Start,
            Err(GATE_CANCELLED_BEFORE_BODY) => BodyStart::CancelledBeforeBody,
            Err(other) => unreachable!("a thread run begins its body once, not in state {other}"),
        }
    }

    /// The run ends with no body (a refusal, a task that is not found, a
    /// kind that does not fit): `Start` closes the gate to a later cancel,
    /// unless an operator cancel came first.
    pub(super) fn end_without_body(&self) -> BodyStart {
        match self.0.compare_exchange(
            GATE_STARTING,
            GATE_RETURNED,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => BodyStart::Start,
            Err(GATE_CANCELLED_BEFORE_BODY) => BodyStart::CancelledBeforeBody,
            Err(other) => unreachable!("a thread run with no body ends once, not in state {other}"),
        }
    }

    /// The deadline: `Won` when the body still ran and no stop came,
    /// `AfterStop` when a stop came while the body ran. The gate cannot tell
    /// whether the body returned after that stop: the seat thread ends the
    /// deadline task before the end of the run goes out.
    pub(super) fn fire_deadline(&self) -> DeadlineFire {
        match self.0.compare_exchange(
            GATE_RUNNING,
            GATE_DEADLINE_FIRED,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => DeadlineFire::Won,
            Err(
                GATE_CANCEL_FIRED
                | GATE_CLAIM_LOST_FIRED
                | GATE_WAKE_UP_TIME_LIMIT_FIRED
                | GATE_WORKFLOW_ENDING_FIRED
                | GATE_WORKFLOW_STOP_STEPS_FIRED
                | GATE_RUN_CANCEL_FIRED,
            ) => DeadlineFire::AfterStop,
            Err(_) => DeadlineFire::Lost,
        }
    }

    /// A stop of the parent for `cause`: an operator cancel, or a lost
    /// claim.
    pub fn cancel(&self, cause: CancelRunCause) -> GateCancel {
        let (fired, end_path_stopped) = match cause {
            CancelRunCause::Operator => (GATE_CANCEL_FIRED, GATE_END_PATH_CANCEL_STOPPED),
            CancelRunCause::WorkflowEnding => (
                GATE_WORKFLOW_ENDING_FIRED,
                GATE_END_PATH_WORKFLOW_ENDING_STOPPED,
            ),
            CancelRunCause::WorkflowStopSteps => (
                GATE_WORKFLOW_STOP_STEPS_FIRED,
                GATE_END_PATH_WORKFLOW_STOP_STEPS_STOPPED,
            ),
            CancelRunCause::RunCancel => (GATE_RUN_CANCEL_FIRED, GATE_END_PATH_RUN_CANCEL_STOPPED),
            CancelRunCause::ClaimLost => (GATE_CLAIM_LOST_FIRED, GATE_END_PATH_CLAIM_LOST_STOPPED),
            CancelRunCause::WakeUpTimeLimit => (
                GATE_WAKE_UP_TIME_LIMIT_FIRED,
                GATE_END_PATH_WAKE_UP_TIME_LIMIT_STOPPED,
            ),
            // Neither comes to this gate: WorkerDraining is advisory and handled
            // before it, and a shared child fires the deadline of its runs itself.
            CancelRunCause::WorkerDraining | CancelRunCause::Timeout => {
                return GateCancel::RunEnded
            }
        };
        let changed =
            self.0
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| match state {
                    GATE_STARTING => Some(GATE_CANCELLED_BEFORE_BODY),
                    GATE_RUNNING => Some(fired),
                    GATE_END_PATH => Some(end_path_stopped),
                    _ => None,
                });
        match changed {
            Ok(GATE_STARTING) => GateCancel::BeforeBody,
            Ok(GATE_RUNNING) => GateCancel::BodyRunning,
            Ok(GATE_END_PATH) => GateCancel::EndPath,
            Ok(other) => unreachable!("a cancel changed the gate from state {other}"),
            Err(_) => GateCancel::RunEnded,
        }
    }

    /// The body returned: the latch of its end path. One atomic step
    /// against the deadline and against a stop. `Latched`: the body returned
    /// first; the deadline now loses its step ([`Self::fire_deadline`]), and
    /// a stop moves the gate to an end-path stop. `AlreadyStopped`: the
    /// deadline or a stop came first, and its frame is queued. A second call
    /// answers `Latched` while the end path runs and after the run recorded
    /// the return, and the stop that ended the end path after a stop.
    pub(super) fn enter_end_path(&self) -> EndPathEntry {
        match self.0.compare_exchange(
            GATE_RUNNING,
            GATE_END_PATH,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) | Err(GATE_END_PATH | GATE_RETURNED) => EndPathEntry::Latched,
            Err(GATE_DEADLINE_FIRED) => EndPathEntry::AlreadyStopped {
                cause: CancelCause::Deadline,
            },
            Err(GATE_CANCEL_FIRED | GATE_END_PATH_CANCEL_STOPPED) => EndPathEntry::AlreadyStopped {
                cause: CancelCause::Operator,
            },
            Err(GATE_WORKFLOW_ENDING_FIRED | GATE_END_PATH_WORKFLOW_ENDING_STOPPED) => {
                EndPathEntry::AlreadyStopped {
                    cause: CancelCause::WorkflowEnding,
                }
            }
            Err(GATE_WORKFLOW_STOP_STEPS_FIRED | GATE_END_PATH_WORKFLOW_STOP_STEPS_STOPPED) => {
                EndPathEntry::AlreadyStopped {
                    cause: CancelCause::WorkflowStopSteps,
                }
            }
            Err(GATE_RUN_CANCEL_FIRED | GATE_END_PATH_RUN_CANCEL_STOPPED) => {
                EndPathEntry::AlreadyStopped {
                    cause: CancelCause::RunCancel,
                }
            }
            Err(GATE_CLAIM_LOST_FIRED | GATE_END_PATH_CLAIM_LOST_STOPPED) => {
                EndPathEntry::AlreadyStopped {
                    cause: CancelCause::ClaimLost,
                }
            }
            Err(GATE_WAKE_UP_TIME_LIMIT_FIRED | GATE_END_PATH_WAKE_UP_TIME_LIMIT_STOPPED) => {
                EndPathEntry::AlreadyStopped {
                    cause: CancelCause::WakeUpTimeLimit,
                }
            }
            Err(other) => unreachable!("a thread run entered its end path in state {other}"),
        }
    }

    /// The return of the body: which one won.
    pub fn finish(&self) -> GateEnd {
        let changed =
            self.0
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| match state {
                    GATE_RUNNING | GATE_END_PATH => Some(GATE_RETURNED),
                    _ => None,
                });
        match changed {
            Ok(_) => GateEnd::Returned,
            Err(GATE_DEADLINE_FIRED) => GateEnd::DeadlineFired,
            Err(GATE_CANCEL_FIRED) => GateEnd::CancelFired {
                cause: CancelRunCause::Operator,
            },
            Err(GATE_WORKFLOW_ENDING_FIRED) => GateEnd::CancelFired {
                cause: CancelRunCause::WorkflowEnding,
            },
            Err(GATE_WORKFLOW_STOP_STEPS_FIRED) => GateEnd::CancelFired {
                cause: CancelRunCause::WorkflowStopSteps,
            },
            Err(GATE_RUN_CANCEL_FIRED) => GateEnd::CancelFired {
                cause: CancelRunCause::RunCancel,
            },
            Err(GATE_CLAIM_LOST_FIRED) => GateEnd::CancelFired {
                cause: CancelRunCause::ClaimLost,
            },
            Err(GATE_END_PATH_CANCEL_STOPPED) => GateEnd::EndPathStopped {
                cause: CancelRunCause::Operator,
            },
            Err(GATE_END_PATH_WORKFLOW_ENDING_STOPPED) => GateEnd::EndPathStopped {
                cause: CancelRunCause::WorkflowEnding,
            },
            Err(GATE_END_PATH_WORKFLOW_STOP_STEPS_STOPPED) => GateEnd::EndPathStopped {
                cause: CancelRunCause::WorkflowStopSteps,
            },
            Err(GATE_END_PATH_RUN_CANCEL_STOPPED) => GateEnd::EndPathStopped {
                cause: CancelRunCause::RunCancel,
            },
            Err(GATE_END_PATH_CLAIM_LOST_STOPPED) => GateEnd::EndPathStopped {
                cause: CancelRunCause::ClaimLost,
            },
            Err(GATE_WAKE_UP_TIME_LIMIT_FIRED) => GateEnd::CancelFired {
                cause: CancelRunCause::WakeUpTimeLimit,
            },
            Err(GATE_END_PATH_WAKE_UP_TIME_LIMIT_STOPPED) => GateEnd::EndPathStopped {
                cause: CancelRunCause::WakeUpTimeLimit,
            },
            Err(other) => unreachable!("the body of a thread run returned in state {other}"),
        }
    }
}

/// A cancel came after the start write and before the body started, on a
/// seat thread: `cancel_fired`, then the end.
fn cancelled_before_body_blocking(
    context: &HostContext,
    run_ref: RunRef,
) -> (SeatEnd, PostBodyCheck) {
    context
        .writer
        .send_blocking(ChildFrame::CancelFired(run_ref));
    (
        SeatEnd::Cancelled(CancelledBody::NotStarted),
        PostBodyCheck::Skip,
    )
}

/// A thread run that ends with `end` and no body, unless an operator cancel
/// came first.
fn end_without_body(
    context: &HostContext,
    run_ref: RunRef,
    gate: &RunGate,
    end: RunEnd,
) -> (SeatEnd, PostBodyCheck) {
    match gate.end_without_body() {
        BodyStart::Start => (SeatEnd::Finished(end), PostBodyCheck::CheckCore),
        BodyStart::CancelledBeforeBody => cancelled_before_body_blocking(context, run_ref),
    }
}

/// Wait until the serve loop queued the `cancel_fired` frame of a run whose
/// body returned after an operator cancel, at most [`CANCEL_REPORT_WAIT`].
fn wait_for_cancel_report(
    runtime: &tokio::runtime::Handle,
    report: &watch::Sender<CancelReport>,
    run_ref: RunRef,
    log: RunLog,
) {
    let mut queued = report.subscribe();
    let waited = runtime.block_on(async move {
        tokio::time::timeout(CANCEL_REPORT_WAIT, async {
            queued
                .wait_for(|report| *report == CancelReport::Queued)
                .await
                .map(|_seen| ())
        })
        .await
    });
    match waited {
        Ok(Ok(())) => {}
        Ok(Err(_)) | Err(_) => tracing::warn!(
            dispatch = run_ref.dispatch.get(),
            task_run_id = %run_ref.task_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            "the cancel_fired frame of a cancelled thread run was not queued within {} ms; the \
             end of the run goes out now",
            CANCEL_REPORT_WAIT.as_millis(),
        ),
    }
}

/// The deadline of the thread run `run_ref`, `timeout` after its body started:
/// queues `deadline_fired` when the body still runs. After a stop the frame
/// waits for `cancel_fired`, which the serve loop queues directly after the
/// stop took the gate: the parent accepts them in that order only. That wait
/// ends with the run, whose seat thread aborts this task.
async fn report_deadline(
    writer: FrameWriter,
    cancel: ThreadSeatCancel,
    run_ref: RunRef,
    timeout: TaskTimeoutMicros,
) {
    tokio::time::sleep(Duration::from_micros(timeout.get())).await;
    match cancel.gate.fire_deadline() {
        DeadlineFire::Won => {
            #[cfg(any(test, feature = "test-support"))]
            super::deadline_hold::pause(run_ref.task_id).await;
            // The frame goes out first: a body that returns once it
            // reads the deadline ends after it.
            writer.send(ChildFrame::DeadlineFired(run_ref)).await;
            let _fired = cancel.signal.fire(CancelCause::Deadline);
        }
        DeadlineFire::AfterStop => {
            let mut report = cancel.report.subscribe();
            report
                .wait_for(|report| *report == CancelReport::Queued)
                .await
                .map(|_seen| ())
                .expect("this task holds the sender of the report");
            writer.send(ChildFrame::DeadlineFired(run_ref)).await;
        }
        DeadlineFire::Lost => {}
    }
}

/// Takes the seat of the host that the body of `task` needs, and begins the
/// body. The deadline of the run counts from here on.
///
/// Errors: the end of a run whose body does not start: a cancel came first, or
/// the seat did not start.
fn begin_on_host_seat<'a>(
    seat: &ThreadSeat,
    run_ref: RunRef,
    task: &'a dyn BlockingTaskFn,
) -> Result<Option<TakenHostSeat<'a>>, (SeatEnd, PostBodyCheck)> {
    let ThreadSeat {
        context,
        runtime,
        cancel,
        ..
    } = seat;
    let occupant = AttemptOccupant::Shared {
        dispatch: run_ref.dispatch,
        task_id: run_ref.task_id,
    };
    let stage = take_host_seat(
        runtime,
        task,
        &cancel.signal,
        HOST_SEAT_START_BOUND,
        |report| tell_the_worker(&context.writer, occupant, report),
    );
    let taken = match stage {
        HostSeatStage::Taken(taken) => Some(taken),
        // The gate holds the cancel, so the body does not begin below.
        HostSeatStage::CancelCameFirst => None,
        HostSeatStage::NotStarted(error) => {
            let end = error_envelope(error);
            return Err(end_without_body(context, run_ref, &cancel.gate, end));
        }
    };
    match cancel.gate.begin_body() {
        BodyStart::Start => {
            // The body of the run begins now: a defect from here on can come from its code.
            match &taken {
                Some(held) => held.note_the_body_begins(),
                // No seat is held only after a cancel that came first, which the gate
                // holds; a body that begins all the same is noted.
                None => note_a_body_began(),
            }
            Ok(taken)
        }
        BodyStart::CancelledBeforeBody => Err(cancelled_before_body_blocking(context, run_ref)),
    }
}

/// The facts of a thread body: its run, its input, its span source, and
/// its deadline.
struct ThreadBody<'a> {
    run_ref: RunRef,
    facts: &'a RunFacts,
    input: TaskInputText,
    span: SpanSource<'a>,
    timeout: TaskTimeoutMicros,
}

/// The body of a shared thread run on the seat thread, inside the span of
/// its body scope. The scope is closed with what the body returned, with
/// `TimedOut` when the deadline came first, or with `Cancelled` when an
/// operator cancel came first: a thread cannot be stopped, so the body
/// returns before the scope closes either way. The deadline also fires the
/// run's cancel signal with the deadline cause, so the body reads it in
/// its cancel state. After a stop the cause of the stop stays, and the
/// deadline is only reported ([`report_deadline`]).
fn thread_body(seat: &ThreadSeat, body: ThreadBody<'_>) -> (SeatEnd, PostBodyCheck) {
    let ThreadSeat {
        context,
        runtime,
        cancel,
        ..
    } = seat;
    let ThreadBody {
        run_ref,
        facts,
        input,
        span,
        timeout,
    } = body;
    let (task, module, input) = match prepare(&context.code, &facts.task_name, input) {
        Prepared::Ended(end) => return end_without_body(context, run_ref, &cancel.gate, end),
        Prepared::Body { task, input } => match *task {
            RegisteredTask::Blocking { task, metadata } => (task, metadata.module, input),
            RegisteredTask::Async { .. } => {
                let end = kind_mismatch_end(&facts.task_name, "shared thread");
                return end_without_body(context, run_ref, &cancel.gate, end);
            }
        },
    };
    let _held_until_the_body_ended = match begin_on_host_seat(seat, run_ref, task.as_ref()) {
        Ok(taken) => taken,
        Err(end) => return end,
    };
    let timer = runtime.spawn(report_deadline(
        context.writer.clone(),
        cancel.clone(),
        run_ref,
        timeout,
    ));
    let open = context
        .body_scope
        .open(facts, ExecutionMode::SharedThread, span);
    let ticker = Arc::new(ProgressTicker::new(
        runtime.clone(),
        context.writer.clone(),
        run_ref,
        facts.log(span.workflow),
        cancel.signal.clone(),
    ));
    let latch = BlockingLatch::Gate(Arc::new(ThreadEndPath::new(
        Arc::clone(&cancel.gate),
        Arc::clone(&ticker),
    )));
    let result = run_blocking_body(
        &task,
        input,
        &facts.task_name,
        module,
        &open.span(),
        context.read_by_body(facts.task_attempt(), facts.retention_class_id),
        cancel.signal.clone(),
        latch,
        context.relay.attempt_of(AttemptOccupant::Shared {
            dispatch: run_ref.dispatch,
            task_id: run_ref.task_id,
        }),
        runtime.clone(),
    );
    let gate_end = cancel.gate.finish();
    // No progress entry of the run is set after this call returns, so none
    // can follow a later frame of the run.
    ticker.stop_and_wait();
    match gate_end {
        GateEnd::Returned => {
            timer.abort();
            let result = checked_stop_return(&facts.task_name, result, cancel.signal.state());
            open.close(&BodyOutcome::of_result(&result));
            (
                SeatEnd::Finished(result_end(&facts.task_name, result)),
                PostBodyCheck::CheckCore,
            )
        }
        // The deadline came first: what the body returned is dropped.
        GateEnd::DeadlineFired => {
            // The deadline task won the gate; its `deadline_fired` frame may
            // not be queued yet. The end of the run goes after it: wait for
            // the task to end.
            let _timer_ended = runtime.block_on(timer);
            open.close(&BodyOutcome::TimedOut);
            (SeatEnd::TimedOut, PostBodyCheck::CheckCore)
        }
        // A stop of the parent came first: what the body returned is
        // dropped.
        GateEnd::CancelFired { cause } => {
            // The deadline task may be queueing `deadline_fired`. The end of
            // the run goes out after the task ended, so it is the last frame
            // of the run.
            timer.abort();
            let _timer_ended = runtime.block_on(timer);
            open.close(&BodyOutcome::of_parent_stop(cancel_cause_of(cause)));
            let log = facts.log(span.workflow);
            wait_for_cancel_report(runtime, &cancel.report, run_ref, log);
            (SeatEnd::Cancelled(CancelledBody::Ran), PostBodyCheck::Skip)
        }
        // A stop came in the end path: the end path stopped, so the report
        // goes out now, from this thread and before the end of the run.
        GateEnd::EndPathStopped { cause } => {
            timer.abort();
            open.close(&BodyOutcome::of_parent_stop(cancel_cause_of(cause)));
            context
                .writer
                .send_blocking(ChildFrame::CancelFired(run_ref));
            (SeatEnd::Cancelled(CancelledBody::Ran), PostBodyCheck::Skip)
        }
    }
}

#[cfg(test)]
mod lost_body_task_tests {
    use super::*;

    /// The join error of a task that the runtime cancelled, and of one that
    /// panicked.
    async fn join_errors() -> (JoinError, JoinError) {
        let pending = tokio::spawn(std::future::pending::<()>());
        pending.abort();
        let cancelled = pending.await.expect_err("an aborted task is cancelled");
        let panicked = tokio::spawn(async { panic!("the seat code broke") })
            .await
            .expect_err("a panic ends the task");
        (cancelled, panicked)
    }

    /// The code of the end of a task body. Pure.
    fn code_of(end: &RawTaskResult) -> Option<BuiltInCode> {
        match end {
            RawTaskResult::Err(error) => error.error_code.as_built_in_code(),
            RawTaskResult::Ok(_) | RawTaskResult::OverBound(_) | RawTaskResult::StopRequested => {
                None
            }
        }
    }

    /// A body task that the runtime cancelled is no exception of the body:
    /// an async body may have run in part as the child process ended, and a
    /// blocking thread that is cancelled never began. A panic outside the
    /// catch of the body is a defect of the seat. Before, each of them ended
    /// `UNHANDLED_EXCEPTION`.
    #[tokio::test]
    async fn a_body_task_that_ends_with_no_result_ends_by_its_cause() {
        let (cancelled, panicked) = join_errors().await;
        let end = |error: &JoinError, kind| end_of_a_lost_body_task(error, kind, "why".to_owned());
        assert_eq!(
            code_of(&end(&cancelled, BodyTaskKind::AsyncTask)),
            Some(BuiltInCode::AttemptLostAsChildProcessEnded)
        );
        assert_eq!(
            code_of(&end(&cancelled, BodyTaskKind::BlockingThread)),
            Some(BuiltInCode::AttemptLostBeforeBodyStart)
        );
        for kind in [BodyTaskKind::AsyncTask, BodyTaskKind::BlockingThread] {
            assert_eq!(
                code_of(&end(&panicked, kind)),
                Some(BuiltInCode::AttemptLostSeatDefect)
            );
        }
    }
}
