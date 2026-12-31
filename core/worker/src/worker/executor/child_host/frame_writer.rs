//! The writer of a child's frames: three lanes and a progress slot behind one
//! lock, and one writer thread that writes them in order.
//!
//! The places a frame can wait:
//!
//! - The body lane: the frames that carry a returned value (`shared_result`,
//!   `leftover_cancel`, `leftover_stuck`), the frames of the whole child
//!   (`loop_blocked`, `handler_stats`, the frames of an isolated child) and
//!   the flushes. First in, first out.
//! - The control lane: the frames of one run that carry no returned value
//!   (`deadline_fired`, `cancel_fired`, `second_cancel`, `run_stuck`, `host_seat`). First in,
//!   first out. A control frame of run R goes to the body lane in place of
//!   this lane when a frame of R waits in the body lane or is in write, so
//!   the frames of one run keep their order.
//! - The relay lane: the `attempt_call` frames of the bodies, which carry the
//!   value of a call (an output chunk, a published value). First in, first
//!   out. The relay lane is the last to be written: no frame of any other
//!   lane waits for a relay frame that is not yet in write.
//! - The progress slot: one `end_progress` or `deadline_moved` entry for each run, and one
//!   `isolated_end_path` entry for the one run of an isolated child. A new
//!   entry of a run replaces its old one, and it is never counted in the
//!   bound.
//!
//! After each frame it writes, and when it wakes, the writer thread writes
//! every progress entry, then every control frame, then one frame of the
//! body lane, else one frame of the relay lane. So a control frame or a
//! progress entry waits for at most the one body frame or relay frame that is
//! in write when it is queued.
//!
//! A frame of a run, queued in either lane, removes the progress entry of
//! that run in the same step under the lock: an entry never follows a later
//! frame of its run (the parent ends the child for that order).
//!
//! The body lane and the control lane share one bound. A send waits while they
//! hold `bound` frames; a progress entry never waits. The relay lane has a
//! bound of its own (the same number), so a relay frame never takes room that a
//! control frame needs.
//!
//! A child without its writer thread would live on, and no result and no report
//! of its runs would reach the parent. So the thread ends the process: with the
//! parent-gone code when a write fails, and with the core-stopped code when the
//! thread panics.

use std::any::Any;
use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::os::unix::net::UnixStream;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;

use tokio::sync::{oneshot, Notify};

use super::link::write_frame;
use crate::worker::executor::protocol::{
    ChildFrame, DeadlineMovedFrame, EndProgressFrame, IsolatedEndPathFrame, CORE_STOPPED_EXIT_CODE,
    PARENT_GONE_EXIT_CODE,
};
use perennial_core_durable::host::running_body::end_path::EndWork;
use perennial_core_durable::host::running_body::latch_watcher::LatchWatcher;
use perennial_core_model::caught_future::Panicked;
use perennial_core_model::core::reported_work::DispatchNumber;
use perennial_core_model::process_exit::ProcessExit;

const WRITER_THREAD_NAME: &str = "perennial-child-writer";

/// What a frame belongs to, for the order of the frames of one run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FrameOf {
    Run(DispatchNumber),
    /// The frames that end or report the run of an isolated child.
    IsolatedRun,
    ChildWide,
}

/// A frame, a flush or a progress entry, with the place it goes to.
enum Routed {
    Body {
        item: BodyItem,
        of: FrameOf,
    },
    Control {
        frame: ChildFrame,
        run: DispatchNumber,
    },
    Progress(RunEntry),
    IsolatedEndPath(IsolatedEndPathFrame),
    /// An `attempt_call` frame.
    Relay(ChildFrame),
}

/// What the progress slot holds of one run. A body that waits has no end path, and
/// a body that returned has no deadline, so the newer entry replaces the older one
/// also when it is of the other kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunEntry {
    EndProgress(EndProgressFrame),
    DeadlineMoved(DeadlineMovedFrame),
}

impl RunEntry {
    fn dispatch(self) -> DispatchNumber {
        match self {
            Self::EndProgress(progress) => progress.run.dispatch,
            Self::DeadlineMoved(moved) => moved.run.dispatch,
        }
    }

    fn into_frame(self) -> ChildFrame {
        match self {
            Self::EndProgress(progress) => ChildFrame::EndProgress(progress),
            Self::DeadlineMoved(moved) => ChildFrame::DeadlineMoved(moved),
        }
    }
}

/// What waits in the body lane.
enum BodyItem {
    Frame(ChildFrame),
    /// Answered when the writer reaches it, after every frame queued before
    /// it is written.
    Flush(oneshot::Sender<()>),
}

/// The place of `frame`. Total over the frames of a child.
fn route(frame: ChildFrame) -> Routed {
    enum Place {
        Body(FrameOf),
        Control(DispatchNumber),
        Progress(RunEntry),
        IsolatedEndPath(IsolatedEndPathFrame),
        Relay,
    }
    let place = match &frame {
        ChildFrame::AttemptCall(_) => Place::Relay,
        ChildFrame::DeadlineFired(run)
        | ChildFrame::SecondCancel(run)
        | ChildFrame::CancelFired(run) => Place::Control(run.dispatch),
        ChildFrame::RunStuck(stuck) => Place::Control(stuck.run.dispatch),
        ChildFrame::DeadlineMoved(moved) => Place::Progress(RunEntry::DeadlineMoved(*moved)),
        ChildFrame::HostSeat(seat) => match seat.occupant.dispatch() {
            Some(dispatch) => Place::Control(dispatch),
            None => Place::Body(FrameOf::IsolatedRun),
        },
        ChildFrame::SharedResult(result) => Place::Body(FrameOf::Run(result.run.dispatch)),
        ChildFrame::LeftoverCancel(left) => Place::Body(FrameOf::Run(left.run.dispatch)),
        ChildFrame::LeftoverStuck(left) => Place::Body(FrameOf::Run(left.run.dispatch)),
        ChildFrame::EndProgress(progress) => Place::Progress(RunEntry::EndProgress(*progress)),
        ChildFrame::IsolatedEndPath(end_path) => Place::IsolatedEndPath(*end_path),
        ChildFrame::WakeUpEnded(ended) => match ended.dispatch {
            Some(dispatch) => Place::Body(FrameOf::Run(dispatch)),
            None => Place::Body(FrameOf::IsolatedRun),
        },
        ChildFrame::WakeUpEndNotWritten(not_written) => match not_written.dispatch {
            Some(dispatch) => Place::Body(FrameOf::Run(dispatch)),
            None => Place::Body(FrameOf::IsolatedRun),
        },
        ChildFrame::WakeUpCodeMissing(missing) => match missing.dispatch {
            Some(dispatch) => Place::Body(FrameOf::Run(dispatch)),
            None => Place::Body(FrameOf::IsolatedRun),
        },
        ChildFrame::WakeUpStuck(stuck) => match stuck.dispatch {
            Some(dispatch) => Place::Control(dispatch),
            None => Place::Body(FrameOf::IsolatedRun),
        },
        ChildFrame::Result(_)
        | ChildFrame::BodyReturned(_)
        | ChildFrame::LeftWorkEnded(_)
        | ChildFrame::LeftWorkStuck(_)
        | ChildFrame::RunCancelled(_) => Place::Body(FrameOf::IsolatedRun),
        ChildFrame::Ready(_)
        | ChildFrame::BootFailed(_)
        | ChildFrame::LoopBlocked(_)
        | ChildFrame::NoticeEvents(_)
        | ChildFrame::FeedWritten
        | ChildFrame::HandlerStats(_) => Place::Body(FrameOf::ChildWide),
    };
    match place {
        Place::Body(of) => Routed::Body {
            item: BodyItem::Frame(frame),
            of,
        },
        Place::Control(run) => Routed::Control { frame, run },
        Place::Progress(progress) => Routed::Progress(progress),
        Place::IsolatedEndPath(end_path) => Routed::IsolatedEndPath(end_path),
        Place::Relay => Routed::Relay(frame),
    }
}

/// A body-lane item with the run it belongs to.
struct BodyQueued {
    item: BodyItem,
    of: FrameOf,
}

/// What the writer thread has in write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InWrite {
    Nothing,
    BodyFrame(FrameOf),
}

/// Whether the writer thread lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriterLife {
    /// Senders exist; the writer waits for frames.
    Open,
    /// Every sender is gone; the writer ends when its lanes are empty.
    SendersGone,
    /// The writer thread ended; its lanes were dropped.
    WriterEnded,
}

struct WriterState {
    body: VecDeque<BodyQueued>,
    control: VecDeque<ChildFrame>,
    /// The `attempt_call` frames, written when no other lane has a frame.
    relay: VecDeque<ChildFrame>,
    progress: BTreeMap<DispatchNumber, RunEntry>,
    /// The entry of the run of an isolated child, if one waits.
    isolated_progress: Option<IsolatedEndPathFrame>,
    in_write: InWrite,
    life: WriterLife,
    /// The most frames the two lanes hold together.
    bound: usize,
}

/// The next thing for the writer thread to write.
enum Next {
    Frame(ChildFrame),
    Flush(oneshot::Sender<()>),
}

/// How a send ended, once it had room.
enum Sent {
    Queued,
    /// The writer thread ended; the item was dropped.
    WriterGone,
}

/// How one queue attempt under the lock ended.
enum QueueAttempt {
    Queued,
    /// The lanes hold `bound` frames; the item comes back.
    Full(Routed),
    /// The writer thread ended; the item is dropped. The thread ends the
    /// process when a write fails, so this is the end of the process.
    WriterGone,
}

impl WriterState {
    fn lanes_full(&self) -> bool {
        self.body.len() + self.control.len() >= self.bound
    }

    /// Whether the relay lane holds `bound` frames. The relay lane has its
    /// own count, so a frame of another lane never waits for room that relay
    /// frames took.
    fn relay_full(&self) -> bool {
        self.relay.len() >= self.bound
    }

    /// Whether a frame of `run` waits in the body lane or is in write.
    fn body_holds_frame_of(&self, run: DispatchNumber) -> bool {
        let of = FrameOf::Run(run);
        self.in_write == InWrite::BodyFrame(of) || self.body.iter().any(|queued| queued.of == of)
    }

    fn drop_progress_of(&mut self, of: FrameOf) {
        match of {
            FrameOf::Run(dispatch) => {
                let _stale = self.progress.remove(&dispatch);
            }
            FrameOf::IsolatedRun => self.isolated_progress = None,
            FrameOf::ChildWide => {}
        }
    }

    /// Queue `routed` in its lane when there is room, and remove the
    /// progress entry of its run.
    fn try_queue(&mut self, routed: Routed) -> QueueAttempt {
        match self.life {
            WriterLife::WriterEnded => return QueueAttempt::WriterGone,
            WriterLife::Open | WriterLife::SendersGone => {}
        }
        match routed {
            Routed::Progress(progress) => {
                // A progress entry is set through `set_entry`; one that
                // arrives as a frame takes the same path.
                let _set = self.set_entry(progress);
                QueueAttempt::Queued
            }
            Routed::IsolatedEndPath(end_path) => {
                // As an entry of the slot: set through
                // `set_isolated_progress`; one that arrives as a frame
                // takes the same path.
                let _set = self.set_isolated_progress(end_path);
                QueueAttempt::Queued
            }
            Routed::Body { item, of } => match self.lanes_full() {
                true => QueueAttempt::Full(Routed::Body { item, of }),
                false => {
                    self.drop_progress_of(of);
                    self.body.push_back(BodyQueued { item, of });
                    QueueAttempt::Queued
                }
            },
            Routed::Relay(frame) => match self.relay_full() {
                true => QueueAttempt::Full(Routed::Relay(frame)),
                false => {
                    self.relay.push_back(frame);
                    QueueAttempt::Queued
                }
            },
            Routed::Control { frame, run } => match self.lanes_full() {
                true => QueueAttempt::Full(Routed::Control { frame, run }),
                false => {
                    self.drop_progress_of(FrameOf::Run(run));
                    match self.body_holds_frame_of(run) {
                        true => self.body.push_back(BodyQueued {
                            item: BodyItem::Frame(frame),
                            of: FrameOf::Run(run),
                        }),
                        false => self.control.push_back(frame),
                    }
                    QueueAttempt::Queued
                }
            },
        }
    }

    fn set_entry(&mut self, entry: RunEntry) -> ProgressSet {
        match self.life {
            WriterLife::WriterEnded => return ProgressSet::WriterGone,
            WriterLife::Open | WriterLife::SendersGone => {}
        }
        let dispatch = entry.dispatch();
        match self.progress.contains_key(&dispatch) || self.progress.len() < self.bound {
            true => {
                let _replaced = self.progress.insert(dispatch, entry);
                ProgressSet::Set
            }
            false => ProgressSet::SlotsFull,
        }
    }

    fn set_isolated_progress(&mut self, entry: IsolatedEndPathFrame) -> ProgressSet {
        match self.life {
            WriterLife::WriterEnded => ProgressSet::WriterGone,
            WriterLife::Open | WriterLife::SendersGone => {
                self.isolated_progress = Some(entry);
                ProgressSet::Set
            }
        }
    }

    /// Take the next thing to write: a progress entry, else a control frame,
    /// else one item of the body lane. A body frame is in write until the
    /// writer asks again.
    fn next(&mut self) -> Option<Next> {
        self.in_write = InWrite::Nothing;
        if let Some((_dispatch, entry)) = self.progress.pop_first() {
            return Some(Next::Frame(entry.into_frame()));
        }
        if let Some(entry) = self.isolated_progress.take() {
            return Some(Next::Frame(ChildFrame::IsolatedEndPath(entry)));
        }
        if let Some(frame) = self.control.pop_front() {
            return Some(Next::Frame(frame));
        }
        let Some(queued) = self.body.pop_front() else {
            return self.relay.pop_front().map(Next::Frame);
        };
        match queued.item {
            BodyItem::Frame(frame) => {
                self.in_write = InWrite::BodyFrame(queued.of);
                Some(Next::Frame(frame))
            }
            BodyItem::Flush(written) => Some(Next::Flush(written)),
        }
    }
}

/// The answer to a progress entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ProgressSet {
    /// The entry waits in the slot; it replaced the entry of its run, if
    /// any.
    Set,
    /// The slot holds one entry for each of `bound` runs and none is of this
    /// run: nothing was set. A correct child never gets here: a run holds
    /// one seat.
    SlotsFull,
    /// The writer ended: nothing was set, and nothing will be written.
    WriterGone,
}

/// How a flush of the frame writer ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flushed {
    /// Every frame queued before the flush is written.
    Written,
    /// The writer thread is gone: it ended without the answer. The thread
    /// exits the process when a write fails, so this is the end of the
    /// process.
    WriterGone,
}

struct Shared {
    state: Mutex<WriterState>,
    /// The writer thread waits here for something to write.
    writable: Condvar,
    /// A sender on a thread waits here for room in the lanes.
    room_for_thread: Condvar,
    /// A sender in async code waits here for room in the lanes.
    room_for_task: Notify,
    /// Woken at each queued frame, for a reader of the lanes
    /// ([`QueuedFrames`]).
    queued: Notify,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, WriterState> {
        // A poisoned lock means a panic while it was held; the lanes are a
        // valid value.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn after_queue(&self) {
        self.writable.notify_one();
        self.queued.notify_waiters();
    }

    fn after_take(&self) {
        self.room_for_thread.notify_all();
        self.room_for_task.notify_waiters();
    }

    /// Queue `routed`; wait for room on the calling thread.
    fn queue_blocking(&self, mut routed: Routed) -> Sent {
        let mut state = self.lock();
        loop {
            match state.try_queue(routed) {
                QueueAttempt::Queued => {
                    drop(state);
                    self.after_queue();
                    return Sent::Queued;
                }
                QueueAttempt::WriterGone => return Sent::WriterGone,
                QueueAttempt::Full(back) => {
                    routed = back;
                    state = self
                        .room_for_thread
                        .wait(state)
                        .unwrap_or_else(PoisonError::into_inner);
                }
            }
        }
    }

    /// Queue `routed`; wait for room in async code.
    async fn queue_waiting(&self, mut routed: Routed) -> Sent {
        loop {
            let room = self.room_for_task.notified();
            tokio::pin!(room);
            // Registered before the attempt, so a frame taken between the
            // attempt and the wait still wakes it.
            room.as_mut().enable();
            let attempt = self.lock().try_queue(routed);
            match attempt {
                QueueAttempt::Queued => {
                    self.after_queue();
                    return Sent::Queued;
                }
                QueueAttempt::WriterGone => return Sent::WriterGone,
                QueueAttempt::Full(back) => {
                    routed = back;
                    room.await;
                }
            }
        }
    }

    /// Wait for the next thing to write. `None`: every sender is gone and
    /// the lanes are empty.
    fn wait_for_next(&self) -> Option<Next> {
        let mut state = self.lock();
        loop {
            if let Some(next) = state.next() {
                drop(state);
                self.after_take();
                return Some(next);
            }
            match state.life {
                WriterLife::SendersGone | WriterLife::WriterEnded => return None,
                WriterLife::Open => {
                    state = self
                        .writable
                        .wait(state)
                        .unwrap_or_else(PoisonError::into_inner);
                }
            }
        }
    }
}

/// Marks the end of the last sender, so that the writer thread ends when
/// its lanes are empty.
struct SendersGuard {
    shared: Arc<Shared>,
}

impl Drop for SendersGuard {
    fn drop(&mut self) {
        let mut state = self.shared.lock();
        if state.life == WriterLife::Open {
            state.life = WriterLife::SendersGone;
        }
        drop(state);
        self.shared.writable.notify_all();
    }
}

/// Marks the end of the writer thread: its lanes are dropped, so a flush in
/// them is answered with the end, and every waiting sender wakes.
struct WriterEndedGuard {
    shared: Arc<Shared>,
}

impl Drop for WriterEndedGuard {
    fn drop(&mut self) {
        let mut state = self.shared.lock();
        state.life = WriterLife::WriterEnded;
        state.body.clear();
        state.control.clear();
        state.relay.clear();
        state.progress.clear();
        drop(state);
        self.shared.after_take();
    }
}

/// The body of the writer thread: writes with `write` what the lanes of
/// `shared` give, until every sender is gone. A failed write ends the process
/// through `exit`.
fn write_frames(
    shared: &Shared,
    exit: &ProcessExit,
    mut write: impl FnMut(&ChildFrame) -> io::Result<()>,
) {
    while let Some(next) = shared.wait_for_next() {
        match next {
            Next::Frame(frame) => {
                if write(&frame).is_err() {
                    exit.end(PARENT_GONE_EXIT_CODE);
                }
            }
            Next::Flush(written) => {
                // The flush caller may have stopped waiting.
                let _answered = written.send(());
            }
        }
    }
}

/// Ends the process of a child whose writer thread panicked with `payload`.
/// The writer is a part of the core of the child.
fn end_after_panic(payload: &(dyn Any + Send), exit: &ProcessExit) -> ! {
    let Panicked(cause) = Panicked::of_payload(payload);
    tracing::error!(
        exit_code = CORE_STOPPED_EXIT_CODE,
        "the frame writer of this child panicked ({cause}): the child can send nothing, so it \
         ends itself with exit code {CORE_STOPPED_EXIT_CODE}",
    );
    exit.end(CORE_STOPPED_EXIT_CODE)
}

/// The sender of child frames. One writer thread writes them in the order
/// of the module docs; a failed write means the parent is gone, and the
/// process ends through the writer's [`ProcessExit`] with the parent-gone
/// code. A panic of that thread ends the process with the core-stopped code.
#[derive(Clone)]
pub struct FrameWriter {
    shared: Arc<Shared>,
    /// The last clone to drop ends the writer thread.
    _senders: Arc<SendersGuard>,
}

impl FrameWriter {
    /// Start the writer thread on `socket`. `bound` is the most frames that the
    /// two lanes hold together; it is at least 1.
    pub fn start(socket: UnixStream, bound: usize, exit: ProcessExit) -> io::Result<Self> {
        Self::start_writing(bound, exit, move |frame| write_frame(&socket, frame))
    }

    /// [`Self::start`] for a thread that writes each frame with `write`.
    pub(super) fn start_writing(
        bound: usize,
        exit: ProcessExit,
        write: impl FnMut(&ChildFrame) -> io::Result<()> + Send + 'static,
    ) -> io::Result<Self> {
        let writer = Self::build(bound);
        let shared = Arc::clone(&writer.shared);
        thread::Builder::new()
            .name(WRITER_THREAD_NAME.to_owned())
            .spawn(move || {
                let _ended = WriterEndedGuard {
                    shared: Arc::clone(&shared),
                };
                let written =
                    catch_unwind(AssertUnwindSafe(|| write_frames(&shared, &exit, write)));
                if let Err(payload) = written {
                    end_after_panic(payload.as_ref(), &exit);
                }
            })?;
        Ok(writer)
    }

    fn build(bound: usize) -> Self {
        assert!(bound > 0, "a frame writer holds at least one frame");
        let shared = Arc::new(Shared {
            state: Mutex::new(WriterState {
                body: VecDeque::new(),
                control: VecDeque::new(),
                relay: VecDeque::new(),
                progress: BTreeMap::new(),
                isolated_progress: None,
                in_write: InWrite::Nothing,
                life: WriterLife::Open,
                bound,
            }),
            writable: Condvar::new(),
            room_for_thread: Condvar::new(),
            room_for_task: Notify::new(),
            queued: Notify::new(),
        });
        Self {
            _senders: Arc::new(SendersGuard {
                shared: Arc::clone(&shared),
            }),
            shared,
        }
    }

    /// Queue a frame from async code. Waits while the lanes hold `bound`
    /// frames. An `end_progress` and a `deadline_moved` frame take the path of
    /// [`Self::set_progress`] and never wait.
    pub async fn send(&self, frame: ChildFrame) {
        // The writer ends only when it exits the process; at a stop the
        // frame is no longer needed.
        let _queued = self.shared.queue_waiting(route(frame)).await;
    }

    /// Queue a frame from a thread that is not a runtime thread.
    pub(super) fn send_blocking(&self, frame: ChildFrame) {
        let _queued = self.shared.queue_blocking(route(frame));
    }

    /// Set the progress entry of the run of `progress`, in place of its
    /// entry. Never waits; the entry is outside the bound of the lanes.
    pub(super) fn set_progress(&self, progress: EndProgressFrame) -> ProgressSet {
        let set = self
            .shared
            .lock()
            .set_entry(RunEntry::EndProgress(progress));
        self.shared.after_queue();
        set
    }

    /// Set the entry of the run of an isolated child, in place of its
    /// entry. Never waits; the entry is outside the bound of the lanes. A
    /// frame that ends the run, queued later, removes the entry.
    pub(super) fn set_isolated_progress(&self, entry: IsolatedEndPathFrame) -> ProgressSet {
        let set = self.shared.lock().set_isolated_progress(entry);
        self.shared.after_queue();
        set
    }

    /// Wait until every frame queued before this call is written. Not
    /// bounded: the caller bounds the wait.
    pub async fn flush(&self) -> Flushed {
        let (written, answer) = oneshot::channel();
        let routed = Routed::Body {
            item: BodyItem::Flush(written),
            of: FrameOf::ChildWide,
        };
        match self.shared.queue_waiting(routed).await {
            Sent::Queued => {}
            Sent::WriterGone => return Flushed::WriterGone,
        }
        match answer.await {
            Ok(()) => Flushed::Written,
            Err(_writer_gone) => Flushed::WriterGone,
        }
    }

    /// A writer with no writer thread: its frames stay in the lanes until
    /// the reader takes them from [`QueuedFrames`], in the order the writer
    /// thread writes them. A send waits while `bound` frames are queued.
    pub(super) fn without_thread(bound: usize) -> (Self, QueuedFrames) {
        let writer = Self::build(bound);
        let queued = QueuedFrames {
            shared: Arc::clone(&writer.shared),
        };
        (writer, queued)
    }
}

/// The latch of an isolated run sets the entry of the run in the progress
/// slot, so the parent learns at once that the body returned.
impl LatchWatcher for FrameWriter {
    fn body_returned(&self, task_id: uuid::Uuid, work: EndWork) {
        // The slot of the one isolated run is never full, and a writer that is
        // gone ends the process.
        let _set = self.set_isolated_progress(IsolatedEndPathFrame { task_id, work });
    }
}

/// The lanes of a [`FrameWriter`] with no writer thread. Its drop is the end
/// of the writer: a send that waits, and each later send, drops its frame.
pub(super) struct QueuedFrames {
    shared: Arc<Shared>,
}

impl Drop for QueuedFrames {
    fn drop(&mut self) {
        drop(WriterEndedGuard {
            shared: Arc::clone(&self.shared),
        });
    }
}

/// A frame that the reader took and keeps "in write": while it lives, a
/// control frame of the frame's run goes to the body lane, as for a writer
/// thread that is in the middle of the frame.
pub(super) struct HeldWrite {
    shared: Arc<Shared>,
}

impl Drop for HeldWrite {
    fn drop(&mut self) {
        self.shared.lock().in_write = InWrite::Nothing;
    }
}

#[cfg(any(test, feature = "test-support"))]
impl QueuedFrames {
    /// How many frames are queued now: the two lanes and the progress slot.
    pub fn count(&self) -> usize {
        let state = self.shared.lock();
        state.body.len() + state.control.len() + state.relay.len() + state.progress.len()
    }

    /// How many frames wait in the body lane and the control lane together.
    pub(super) fn lane_count(&self) -> usize {
        let state = self.shared.lock();
        state.body.len() + state.control.len()
    }
}

impl QueuedFrames {
    /// Take the next frame in the order of the writer thread, and end its
    /// write at once. Cancel safe: a frame leaves the lanes only when this
    /// call gives it.
    pub async fn take(&mut self) -> ChildFrame {
        let (frame, held) = self.take_held().await;
        drop(held);
        frame
    }

    /// Take the next frame in the order of the writer thread, and keep it in
    /// write until the returned guard drops. A flush that waits before it is
    /// answered: each frame before the flush was taken.
    pub(super) async fn take_held(&mut self) -> (ChildFrame, HeldWrite) {
        loop {
            let queued = self.shared.queued.notified();
            tokio::pin!(queued);
            queued.as_mut().enable();
            let next = self.shared.lock().next();
            match next {
                Some(Next::Frame(frame)) => {
                    self.shared.after_take();
                    return (
                        frame,
                        HeldWrite {
                            shared: Arc::clone(&self.shared),
                        },
                    );
                }
                Some(Next::Flush(taken)) => {
                    // The flush caller may have stopped waiting.
                    let _answered = taken.send(());
                    self.shared.after_take();
                }
                None => queued.await,
            }
        }
    }
}
