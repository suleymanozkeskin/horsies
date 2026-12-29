//! The end path of a run in a Rust child: the work of Perennial after the
//! body returned (encode, read-back, size check, frame write).
//!
//! Three things belong to it:
//!
//! - The latch ([`EndPathEntry`]). The body returns, and one atomic step
//!   decides between the return and a stop that came first. A shared async
//!   run, an isolated run and a test run latch on their cancel signal; a
//!   shared thread run latches on the gate of its seat ([`BlockingLatch`]).
//!   After the latch the deadline does nothing; an operator cancel or a lost
//!   claim still stops the end path.
//! - The work count and the stop check ([`EndPathStep`]). Each block of the
//!   end path adds its work to the count of the run and reads the stop.
//! - The progress reports. While the end path works, the child tells the
//!   parent so with `end_progress` frames: one entry in the progress slot of
//!   the frame writer for each run, set at most once per
//!   [`END_PROGRESS_INTERVAL`] and only with a larger count than the entry
//!   before ([`ProgressSender`]). A shared async run reports from its seat
//!   task ([`AsyncProgress`]); a shared thread run from a ticker task that
//!   the seat thread stops before it sends a later frame of the run
//!   ([`ProgressTicker`]).

use std::sync::{Arc, Mutex, PoisonError};

use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{interval_at, Instant, Interval, MissedTickBehavior};

use super::frame_writer::{FrameWriter, ProgressSet};
use super::host_seat::tell_the_worker;
use super::run::RunLog;
use super::run_work::{CancelCause, RunCancelSignal, SignalState};
use super::seats::RunGate;
use crate::worker::executor::protocol::{
    AttemptOccupant, EndProgressFrame, EndWork, HostSeatReport, IsolatedEndPathFrame, RunRef,
    END_PROGRESS_INTERVAL,
};

/// The answer of the latch at the return of a body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndPathEntry {
    /// The body returned first. The deadline no longer applies; a stop of
    /// the parent still does.
    Latched,
    /// The deadline, an operator cancel or a lost claim came first, with
    /// `cause`. Its frame is queued already. The end path does not run: no
    /// encode, no progress.
    AlreadyStopped { cause: CancelCause },
}

/// What one block of end-path work found when it added its work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndPathStep {
    /// No stop: the end path goes on.
    Continue,
    /// An operator cancel or a lost claim ended the end path, with `cause`.
    /// The caller writes no more and drops what it built.
    Stopped { cause: CancelCause },
}

/// Why a latch or a work step was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EndPathRefused {
    /// The caller is not the body of a run in a Rust child (its async body,
    /// or the thread of its blocking body), nor work that an async body
    /// started with `spawn_in_run`.
    #[error("the end path was entered outside the body of a task run in a child")]
    NotInARun,
}

/// What a report of progress did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ProgressReport {
    /// The entry of the run is set in the progress slot.
    Set,
    /// The count is not larger than the count of the last entry that this
    /// sender set: nothing was set.
    NotLarger,
    /// The slot is full: nothing was set.
    SlotsFull,
    /// The run is not in its end path (a stop ended it): nothing was set.
    NotInEndPath,
    /// The writer of the child ended: nothing was set.
    WriterGone,
}

/// Sets the progress entries of one run. It sets an entry only with a larger
/// count than its last entry, so the parent never sees a count that does not
/// grow. The first entry may carry any count: it tells the parent that the
/// body returned.
pub(super) struct ProgressSender {
    target: ProgressFor,
    log: RunLog,
    last_set: Option<EndWork>,
}

/// The run that a sender reports for: a run of a shared child, or the run
/// of an isolated child.
#[derive(Debug, Clone, Copy)]
enum ProgressFor {
    Shared(RunRef),
    Isolated(uuid::Uuid),
}

impl ProgressSender {
    pub(super) fn new(run: RunRef, log: RunLog) -> Self {
        Self {
            target: ProgressFor::Shared(run),
            log,
            last_set: None,
        }
    }

    /// A sender for the run `log` of an isolated child. Its latch set the
    /// first entry, with the count 0 ([`RunCancelSignal::reporting_latch`]),
    /// so a later entry needs a larger count.
    pub(super) fn isolated(log: RunLog) -> Self {
        let at_latch = EndWork::new(0)
            .unwrap_or_else(|| unreachable!("0 is within the bound of the end-path work"));
        Self {
            target: ProgressFor::Isolated(log.task_id),
            log,
            last_set: Some(at_latch),
        }
    }

    /// Set the entry of the run to `work` when it is the first entry or
    /// larger than the last one. Effects: the progress slot of `writer`.
    pub(super) fn report(&mut self, writer: &FrameWriter, work: EndWork) -> ProgressReport {
        match self.last_set {
            Some(last) if work <= last => return ProgressReport::NotLarger,
            Some(_) | None => {}
        }
        let set = match self.target {
            ProgressFor::Shared(run) => writer.set_progress(EndProgressFrame { run, work }),
            ProgressFor::Isolated(task_id) => {
                writer.set_isolated_progress(IsolatedEndPathFrame { task_id, work })
            }
        };
        match set {
            ProgressSet::Set => {
                self.last_set = Some(work);
                ProgressReport::Set
            }
            ProgressSet::SlotsFull => {
                tracing::warn!(
                    task_run_id = %self.log.task_id,
                    attempt = self.log.attempt.get(),
                    workflow_run_id = self.log.step.run_field(),
                    step_seq = self.log.step.seq_field(),
                    "the progress slot of the child writer is full; no progress report of the \
                     end path of the run was set",
                );
                ProgressReport::SlotsFull
            }
            ProgressSet::WriterGone => ProgressReport::WriterGone,
        }
    }
}

/// The progress reports of a shared async run, from its seat task, or of an
/// isolated run, from the serve loop of its child: one more
/// branch of its wait. Armed when the run enters its end path; one tick of
/// [`END_PROGRESS_INTERVAL`] later, and each interval after, it reads the
/// run's count.
pub(super) struct AsyncProgress {
    signal: RunCancelSignal,
    sender: ProgressSender,
    ticks: Interval,
    armed: Armed,
}

/// Whether the ticks of an async run's progress run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Armed {
    /// The run has not entered its end path.
    WaitingForEntry,
    /// The run entered its end path; the ticks run.
    Ticking,
}

impl AsyncProgress {
    pub(super) fn new(run: RunRef, log: RunLog, signal: RunCancelSignal) -> Self {
        Self::with_sender(ProgressSender::new(run, log), signal)
    }

    /// The progress reports of the run `log` of an isolated child, from its
    /// serve loop.
    pub(super) fn isolated(log: RunLog, signal: RunCancelSignal) -> Self {
        Self::with_sender(ProgressSender::isolated(log), signal)
    }

    fn with_sender(sender: ProgressSender, signal: RunCancelSignal) -> Self {
        let mut ticks = interval_at(
            Instant::now() + END_PROGRESS_INTERVAL,
            END_PROGRESS_INTERVAL,
        );
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        Self {
            signal,
            sender,
            ticks,
            armed: Armed::WaitingForEntry,
        }
    }

    /// Complete at the next tick of the end path. Before the run enters its
    /// end path it waits for the entry (or for a stop, which also ends the
    /// wait: [`Self::report`] then sets nothing); the first tick is one
    /// interval after the entry. Cancel safe.
    pub(super) async fn next_tick(&mut self) {
        match self.armed {
            Armed::Ticking => {}
            Armed::WaitingForEntry => {
                self.signal.end_path_entered_or_fired().await;
                self.ticks.reset();
                self.armed = Armed::Ticking;
            }
        }
        let _tick_time = self.ticks.tick().await;
    }

    /// Set the entry of the run when it is in its end path and its count
    /// grew. Effects: the progress slot of `writer`.
    pub(super) fn report(&mut self, writer: &FrameWriter) -> ProgressReport {
        match self.signal.state() {
            SignalState::EndPath => self.sender.report(writer, self.signal.end_work()),
            SignalState::NotFired | SignalState::Fired { .. } => ProgressReport::NotInEndPath,
        }
    }
}

/// The ticker of a shared thread run: a task on the child runtime that sets
/// the run's progress entries. Started by the latch of the run
/// ([`ThreadEndPath::enter`]), never before; the seat thread stops it and
/// waits for its end before it sends any later frame of the run.
pub(super) struct ProgressTicker {
    runtime: Handle,
    writer: FrameWriter,
    run: RunRef,
    log: RunLog,
    signal: RunCancelSignal,
    state: Mutex<TickerState>,
}

enum TickerState {
    NotStarted,
    Running(RunningTicker),
    Stopped,
}

struct RunningTicker {
    stop: oneshot::Sender<()>,
    ended: JoinHandle<()>,
}

impl ProgressTicker {
    pub(super) fn new(
        runtime: Handle,
        writer: FrameWriter,
        run: RunRef,
        log: RunLog,
        signal: RunCancelSignal,
    ) -> Self {
        Self {
            runtime,
            writer,
            run,
            log,
            signal,
            state: Mutex::new(TickerState::NotStarted),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, TickerState> {
        // A poisoned lock means a panic while it was held; the state is a
        // valid value.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Start the ticker. A ticker that runs or ended already stays as it is.
    pub(super) fn start(&self) {
        let mut state = self.lock();
        match &*state {
            TickerState::NotStarted => {
                let (stop, stopped) = oneshot::channel();
                let ended = self.runtime.spawn(report_until_stopped(
                    self.writer.clone(),
                    self.run,
                    self.log,
                    self.signal.clone(),
                    stopped,
                ));
                *state = TickerState::Running(RunningTicker { stop, ended });
            }
            TickerState::Running(_) | TickerState::Stopped => {}
        }
    }

    /// Stop the ticker and wait until its task ended, so that no entry of
    /// the run is set after this call returns. Call it on a thread that is
    /// not a runtime thread. A ticker that never started stays stopped.
    pub(super) fn stop_and_wait(&self) {
        let before = std::mem::replace(&mut *self.lock(), TickerState::Stopped);
        match before {
            TickerState::Running(running) => {
                // The task may have ended already; both outcomes mean it
                // sets no more entries.
                let _stop_sent = running.stop.send(());
                let _ended = self.runtime.block_on(running.ended);
            }
            TickerState::NotStarted | TickerState::Stopped => {}
        }
    }
}

/// Set the run's progress entries at each interval until `stopped` gives, or
/// until a stop fires the signal of the run: a stop ends the ticker at once, not
/// at the next interval. The advice of a draining worker is no stop: the end path
/// goes on, and the worker still waits for its progress.
pub(super) async fn report_until_stopped(
    writer: FrameWriter,
    run: RunRef,
    log: RunLog,
    signal: RunCancelSignal,
    stopped: oneshot::Receiver<()>,
) {
    let mut sender = ProgressSender::new(run, log);
    let mut ticks = interval_at(
        Instant::now() + END_PROGRESS_INTERVAL,
        END_PROGRESS_INTERVAL,
    );
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    tokio::pin!(stopped);
    loop {
        tokio::select! {
            // A stop, or a dropped sender, ends the ticker.
            _stopped = &mut stopped => return,
            _cause = signal.cancelling_cause() => return,
            _tick_time = ticks.tick() => {
                // The gate of a thread run latches the end path, not its
                // signal: the signal is not fired until a stop or a drain
                // reaches it, and no progress frame follows a stop.
                match signal.state() {
                    SignalState::NotFired
                    | SignalState::EndPath
                    | SignalState::Fired {
                        cause: CancelCause::WorkerDraining,
                    } => {
                        let _report = sender.report(&writer, signal.end_work());
                    }
                    SignalState::Fired { .. } => return,
                }
            }
        }
    }
}

/// The latch of a shared thread run: the gate of its seat decides, and the
/// first latched call starts the ticker of the run's progress entries.
#[derive(Clone)]
pub(super) struct ThreadEndPath {
    gate: Arc<RunGate>,
    ticker: Arc<ProgressTicker>,
}

impl ThreadEndPath {
    pub(super) fn new(gate: Arc<RunGate>, ticker: Arc<ProgressTicker>) -> Self {
        Self { gate, ticker }
    }

    fn enter(&self) -> EndPathEntry {
        match self.gate.enter_end_path() {
            EndPathEntry::Latched => {
                self.ticker.start();
                EndPathEntry::Latched
            }
            stopped @ EndPathEntry::AlreadyStopped { .. } => stopped,
        }
    }
}

/// The latch of the end path of a blocking body, read on its thread.
#[derive(Clone)]
pub(super) enum BlockingLatch {
    /// A shared thread run: its gate decides.
    Gate(ThreadEndPath),
    /// A run with no gate (an isolated blocking run, a test run): its cancel
    /// signal decides.
    Signal,
}

impl BlockingLatch {
    /// The latch of the run whose cancel signal is `cancel`.
    pub(super) fn enter(&self, cancel: &RunCancelSignal) -> EndPathEntry {
        match self {
            Self::Gate(end_path) => end_path.enter(),
            Self::Signal => cancel.enter_end_path(),
        }
    }
}

/// The progress reports of the run of an isolated child while its body and
/// its end path work. The serve loop of the child owns it for one run.
pub(super) enum IsolatedReports<'a> {
    /// No parent reads the child (a test of the body scope): nothing is
    /// reported.
    #[cfg(test)]
    NoParent,
    Parent {
        progress: AsyncProgress,
        writer: &'a FrameWriter,
        occupant: AttemptOccupant,
    },
}

impl<'a> IsolatedReports<'a> {
    /// The reports of the run `log` of `occupant`, whose cancel signal is that of `scope`,
    /// to the parent through `writer`.
    pub(super) fn to(
        writer: &'a FrameWriter,
        log: RunLog,
        scope: &super::run_work::RunScope,
        occupant: AttemptOccupant,
    ) -> Self {
        Self::Parent {
            occupant,
            progress: AsyncProgress::isolated(log, scope.cancel_signal()),
            writer,
        }
    }

    /// Tells the parent how the start of the seat of the run stands.
    pub(super) fn of_the_host_seat(&self) -> impl Fn(HostSeatReport) + Send + 'static {
        let parent = match self {
            #[cfg(test)]
            Self::NoParent => None,
            Self::Parent {
                writer, occupant, ..
            } => Some(((*writer).clone(), *occupant)),
        };
        move |report| {
            if let Some((writer, occupant)) = &parent {
                tell_the_worker(writer, *occupant, report);
            }
        }
    }

    /// Wait for `work`, and set the progress entry of the run at each tick
    /// of its end path while it waits. No report follows the return of this
    /// call, so none follows a later frame of the run.
    pub(super) async fn until<T>(&mut self, work: impl std::future::Future<Output = T>) -> T {
        match self {
            #[cfg(test)]
            Self::NoParent => work.await,
            Self::Parent {
                progress, writer, ..
            } => {
                tokio::pin!(work);
                loop {
                    tokio::select! {
                        done = &mut work => return done,
                        () = progress.next_tick() => {
                            let _report = progress.report(writer);
                        }
                    }
                }
            }
        }
    }
}
