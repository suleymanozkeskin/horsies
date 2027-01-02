//! The parent side of one child: its socket, its frames and its process.
//!
//! Verdict rules, in this order:
//! - A result is a complete frame, and nothing else.
//! - A death is the reaped exit, and nothing else.
//! - EOF is a hint: a helper forked by task code can hold the socket open
//!   after the child is gone.
//! - After a death, read what the child already wrote until the reader ends
//!   or [`DRAIN_DEADLINE`] passes. A complete frame wins.
//! - EOF with a live child: [`CHANNEL_LOST_GRACE`], then a kill.
//! - A bad frame kills that child. The task is lost, the worker is not.

use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

use super::exit::{ChildExit, ExitState, ReapedExit};
use super::notice_route::NoticeRoute;
use super::reception::Reception;
use super::relay::{
    Accepted, Admissions, AttemptRoute, ChannelRelay, RelayViolation, ReplyLine, ReplyNotSent,
};
use super::spawner::{wait_for_exit, ChildId, KillOutcome, SpawnedChild, SpawnerHandle};
use crate::worker::executor::protocol::{
    decode_child_frame, encode_parent_frame, encode_waited_parent_frame, AttemptReply,
    AttemptReplyFrame, ChildFrame, ChildFrameRefusal, EncodedFrame, FrameEncodeError,
    FrameOverBound, FrameReader, MalformedFrame, ParentFrame, ProcessId, RawFrame,
    ReceivedProtocol, RunLease, RunRef, DIRECT_BODY_BYTES,
};
use perennial_core_durable::host::running_body::end_path::EndWork;
use perennial_core_model::core::bounded_values::MAX_BODY_BYTES;
use perennial_core_model::core::reported_work::DispatchNumber;
use perennial_core_operations::operations::wire::frame_bounds::MAX_META_BYTES;

/// After an EOF, the wait for the child's exit before it is killed.
pub const CHANNEL_LOST_GRACE: Duration = Duration::from_millis(200);
/// After a death, the longest read of what the child wrote. Engine tuning:
/// a longer value tolerates a longer host delay of the reader and can save a
/// frame the child wrote, at the cost of a later loss verdict; a shorter value
/// reports a dead child whose socket a helper holds sooner. Every complete
/// frame the child wrote is in the socket buffer, but a reader that stalls
/// past this deadline still reports the attempt lost although it ended; the
/// attempt then follows its crash rule. The fault harness mirrors it as
/// `CHILD_DRAIN_DEADLINE_MS` (`faults/tier1/app/config.py`).
pub const DRAIN_DEADLINE: Duration = Duration::from_secs(5);
/// The end of the drain after the observed exit of a child: `DRAIN_DEADLINE`
/// from the first observation of the exit, fixed there. Reading the buffered
/// frames does not move it.
#[derive(Debug, Default)]
pub(super) struct DrainDeadline {
    at: Option<Instant>,
}

impl DrainDeadline {
    /// Notes the observation of the exit; later calls do nothing.
    pub fn observed(&mut self) {
        let _ = self.until();
    }

    /// The instant at which the drain ends. The first call fixes it from
    /// `Instant::now()`; every later call returns the same instant.
    pub fn until(&mut self) -> Instant {
        *self
            .at
            .get_or_insert_with(|| Instant::now() + DRAIN_DEADLINE)
    }
}
/// The longest wait for an exit after a `SIGKILL`.
pub const CHILD_KILL_WAIT: Duration = perennial_core_model::core::worker_liveness::CHILD_KILL_WAIT;
/// The longest wait for a child to exit after a stop frame.
pub const CHILD_STOP_TIMEOUT: Duration = Duration::from_secs(10);
/// A frame with a body up to this size goes to the socket in one write.
pub const JOINED_WRITE_BODY_BYTES: usize = 1 << 16;
/// The longest write of one frame. A child that takes none of a frame's
/// bytes for this long is frozen. A part of the frame can be on its socket
/// then, and the child would read the next frame as the rest of it. So every
/// writer of the socket of a child follows one rule: a write that passes this
/// bound kills the child. The writers are the slot of the child (each send,
/// also a notice: [`ChildChannel::send_notice`]), the renewal of its lease
/// ([`LeaseRenewal::WriteStalled`]) and the reply of a relayed call.
pub const FRAME_WRITE_BOUND: Duration = Duration::from_secs(30);

/// The write half of the socket of one child. The slot that owns the child
/// and the renewal of its run lease ([`RunLeaseLine`]) both write
/// frames to it; each holds the lock for one whole frame, so frames never
/// interleave.
pub type SharedWriter = Arc<tokio::sync::Mutex<OwnedWriteHalf>>;

/// Why a child ended without a result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LossCause {
    /// The child died by itself.
    ChildDied,
    /// The socket closed while the child lived.
    ChannelLost,
    /// The child sent a bad frame, a frame at the wrong time, or more
    /// frames than its mailbox holds.
    ProtocolViolation,
    /// The ready frame named another protocol version.
    ProtocolMismatch(ReceivedProtocol),
    /// The worker killed the child.
    KilledByParent,
    /// The slot of the child failed.
    SlotDefect,
    /// The spawner thread ended, so no exit can be seen.
    SpawnerStopped,
}

impl fmt::Display for LossCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ChildDied => f.write_str("child died"),
            Self::ChannelLost => f.write_str("channel to the child was lost"),
            Self::ProtocolViolation => f.write_str("child sent a bad frame"),
            Self::ProtocolMismatch(received) => {
                write!(f, "child speaks protocol {received}")
            }
            Self::KilledByParent => f.write_str("killed by the worker"),
            Self::SlotDefect => f.write_str("the worker slot failed"),
            Self::SpawnerStopped => f.write_str("the spawner stopped"),
        }
    }
}

/// Whether bytes of a frame that was not complete were at hand at the loss.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartialFrame {
    NoneAtHand,
    Discarded,
}

/// The child ended, or was ended, with no complete result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildLost {
    pub cause: LossCause,
    pub exit: ChildExit,
    pub partial: PartialFrame,
    pub pid: ProcessId,
}

impl fmt::Display for ChildLost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.cause, self.exit)?;
        match self.partial {
            PartialFrame::NoneAtHand => Ok(()),
            PartialFrame::Discarded => f.write_str(", partial result discarded"),
        }
    }
}

/// What a wait for the next frame gave.
#[derive(Debug, Clone, PartialEq)]
pub enum FrameWait {
    Frame(ChildFrame),
    Lost(ChildLost),
    /// The wait's bound passed with no frame and no loss.
    Expired,
}

/// A frame could not be sent. The channel may hold part of the frame, so
/// the caller kills the child.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SendFailure {
    #[error(transparent)]
    Encode(FrameEncodeError),
    #[error("the write of a frame failed: {0:?}")]
    Write(io::ErrorKind),
    #[error("the child took no frame within {}s", FRAME_WRITE_BOUND.as_secs())]
    TimedOut,
}

/// The frames that one seat of a child holds in the mailbox at most: the 4
/// frames of the stop and the end of its run, one `deadline_moved`, and one
/// progress frame of its end path (the inbox keeps one of each per run:
/// [`enqueue`]).
const MAILBOX_FRAMES_PER_SEAT: usize = 6;
/// The frames of the child as a whole that the mailbox holds besides those of
/// its seats.
const MAILBOX_FRAMES_PER_CHILD: usize = 2;

/// How many frames a child may write ahead of the parent: `seats * 6 + 2`.
/// A child past it is a protocol violation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MailboxBound(NonZeroUsize);

impl MailboxBound {
    pub fn for_seats(seats: NonZeroUsize) -> Self {
        let frames = seats
            .get()
            .saturating_mul(MAILBOX_FRAMES_PER_SEAT)
            .saturating_add(MAILBOX_FRAMES_PER_CHILD);
        Self(NonZeroUsize::MIN.saturating_add(frames - 1))
    }

    /// A bound of `frames` frames, for a child that runs no task (the
    /// handler child).
    pub fn frames(frames: NonZeroUsize) -> Self {
        Self(frames)
    }

    pub fn get(self) -> usize {
        self.0.get()
    }
}

/// Why the reader task of a channel ended.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ReaderEnd {
    /// The child end closed.
    Eof,
    /// A read failed.
    ReadFailed(io::ErrorKind),
    /// The child broke the protocol.
    Violation(Violation),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Violation {
    OverBound(FrameOverBound),
    Malformed(MalformedFrame),
    ProtocolMismatch(ReceivedProtocol),
    MailboxFull {
        bound: usize,
    },
    /// A call of the attempt relay that the child may not make.
    Relay(RelayViolation),
    /// A progress frame of the end path of a run whose count is not larger than
    /// the count of the frame queued before it.
    EndProgressNotGrowing {
        run: ProgressRun,
    },
}

impl Violation {
    fn loss_cause(&self) -> LossCause {
        match self {
            Self::ProtocolMismatch(received) => LossCause::ProtocolMismatch(*received),
            Self::OverBound(_)
            | Self::Malformed(_)
            | Self::MailboxFull { .. }
            | Self::Relay(_)
            | Self::EndProgressNotGrowing { .. } => LossCause::ProtocolViolation,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ReaderPhase {
    Reading,
    Ended(ReaderEnd),
}

/// What the reader task hands to the channel.
struct Inbox {
    frames: VecDeque<ChildFrame>,
    phase: ReaderPhase,
    bytes_received: u64,
    partial: PartialFrame,
    reception: Reception,
}

/// The run whose end path a progress frame counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ProgressRun {
    /// A run on a seat of a shared child (`end_progress`).
    Shared(RunRef),
    /// The run of a task in an isolated child (`isolated_end_path`).
    Isolated { task_id: Uuid },
}

/// What the inbox did with a decoded frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Enqueued {
    Queued,
    /// A progress frame, or a `deadline_moved`, that took the place of the queued
    /// one of its run: only the count, or the time that is left, changed.
    Merged,
    /// The inbox holds its bound; the frame was not queued.
    Full,
    /// A progress frame whose count is not larger than the count of the queued
    /// frame of its run; the frame was not queued.
    ProgressNotGrowing(ProgressRun),
}

/// How a frame names the run that it is about: by its dispatch in a shared
/// child, by its task in an isolated child, which runs one task at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FrameRun {
    Dispatch(DispatchNumber),
    Task(Uuid),
}

/// The run that a frame is about, when it is about one run.
fn run_of(frame: &ChildFrame) -> Option<FrameRun> {
    match frame {
        ChildFrame::SharedResult(result) => Some(FrameRun::Dispatch(result.run.dispatch)),
        ChildFrame::DeadlineFired(run)
        | ChildFrame::SecondCancel(run)
        | ChildFrame::CancelFired(run) => Some(FrameRun::Dispatch(run.dispatch)),
        ChildFrame::RunStuck(stuck) => Some(FrameRun::Dispatch(stuck.run.dispatch)),
        ChildFrame::LeftoverCancel(cancel) => Some(FrameRun::Dispatch(cancel.run.dispatch)),
        ChildFrame::LeftoverStuck(stuck) => Some(FrameRun::Dispatch(stuck.run.dispatch)),
        ChildFrame::EndProgress(progress) => Some(FrameRun::Dispatch(progress.run.dispatch)),
        ChildFrame::DeadlineMoved(moved) => Some(FrameRun::Dispatch(moved.run.dispatch)),
        ChildFrame::WakeUpEnded(ended) => ended.dispatch.map(FrameRun::Dispatch),
        ChildFrame::WakeUpEndNotWritten(not_written) => {
            not_written.dispatch.map(FrameRun::Dispatch)
        }
        ChildFrame::WakeUpCodeMissing(missing) => missing.dispatch.map(FrameRun::Dispatch),
        ChildFrame::WakeUpStuck(stuck) => stuck.dispatch.map(FrameRun::Dispatch),
        ChildFrame::Result(result) => Some(FrameRun::Task(result.task_id)),
        ChildFrame::BodyReturned(returned) => Some(FrameRun::Task(returned.task_id)),
        ChildFrame::LeftWorkEnded(ended) => Some(FrameRun::Task(ended.task_id)),
        ChildFrame::LeftWorkStuck(stuck) => Some(FrameRun::Task(stuck.task_id)),
        ChildFrame::RunCancelled(cancelled) => Some(FrameRun::Task(cancelled.task_id)),
        ChildFrame::IsolatedEndPath(end_path) => Some(FrameRun::Task(end_path.task_id)),
        ChildFrame::HostSeat(seat) => Some(match seat.occupant.dispatch() {
            Some(dispatch) => FrameRun::Dispatch(dispatch),
            None => FrameRun::Task(seat.occupant.task_id()),
        }),
        ChildFrame::Ready(_)
        | ChildFrame::BootFailed(_)
        | ChildFrame::LoopBlocked(_)
        | ChildFrame::NoticeEvents(_)
        | ChildFrame::FeedWritten
        | ChildFrame::AttemptCall(_)
        | ChildFrame::HandlerStats(_) => None,
    }
}

/// Queue `frame` at the back when the inbox is below its bound.
fn push_within_bound(
    frames: &mut VecDeque<ChildFrame>,
    frame: ChildFrame,
    bound: MailboxBound,
) -> Enqueued {
    match frames.len() >= bound.get() {
        true => Enqueued::Full,
        false => {
            frames.push_back(frame);
            Enqueued::Queued
        }
    }
}

/// Queue a decoded frame. A progress frame (`end_progress`, or
/// `isolated_end_path` of an isolated child) whose run has a progress frame as
/// its last queued frame takes the place of that frame, with the larger count:
/// the frame keeps its place, so the frames of the run keep their order, and a
/// run holds one progress frame at most. A count that is not larger is refused.
/// A `deadline_moved` takes the place of the one before it in the same way: a body
/// that waits sends it again and again, and only the last one counts.
/// Every other frame, and a progress frame behind another frame of its run, is
/// queued at the back while the inbox is below its bound.
pub(super) fn enqueue(
    frames: &mut VecDeque<ChildFrame>,
    frame: ChildFrame,
    bound: MailboxBound,
) -> Enqueued {
    let run = match &frame {
        ChildFrame::EndProgress(new) => FrameRun::Dispatch(new.run.dispatch),
        ChildFrame::DeadlineMoved(new) => FrameRun::Dispatch(new.run.dispatch),
        ChildFrame::IsolatedEndPath(new) => FrameRun::Task(new.task_id),
        ChildFrame::Ready(_)
        | ChildFrame::BootFailed(_)
        | ChildFrame::Result(_)
        | ChildFrame::BodyReturned(_)
        | ChildFrame::LeftWorkEnded(_)
        | ChildFrame::LeftWorkStuck(_)
        | ChildFrame::SharedResult(_)
        | ChildFrame::DeadlineFired(_)
        | ChildFrame::SecondCancel(_)
        | ChildFrame::CancelFired(_)
        | ChildFrame::RunCancelled(_)
        | ChildFrame::RunStuck(_)
        | ChildFrame::LeftoverCancel(_)
        | ChildFrame::LeftoverStuck(_)
        | ChildFrame::HostSeat(_)
        | ChildFrame::LoopBlocked(_)
        | ChildFrame::HandlerStats(_)
        | ChildFrame::NoticeEvents(_)
        | ChildFrame::FeedWritten
        | ChildFrame::WakeUpEnded(_)
        | ChildFrame::WakeUpEndNotWritten(_)
        | ChildFrame::WakeUpCodeMissing(_)
        | ChildFrame::WakeUpStuck(_)
        | ChildFrame::AttemptCall(_) => return push_within_bound(frames, frame, bound),
    };
    let last_of_run = frames
        .iter_mut()
        .rev()
        .find(|queued| run_of(queued) == Some(run));
    let merged = match (last_of_run, &frame) {
        (Some(ChildFrame::EndProgress(queued)), ChildFrame::EndProgress(new))
            if queued.run == new.run =>
        {
            let run = ProgressRun::Shared(new.run);
            Some(merge_count(&mut queued.work, new.work, run))
        }
        (Some(ChildFrame::IsolatedEndPath(queued)), ChildFrame::IsolatedEndPath(new)) => {
            let run = ProgressRun::Isolated {
                task_id: new.task_id,
            };
            Some(merge_count(&mut queued.work, new.work, run))
        }
        (Some(ChildFrame::DeadlineMoved(queued)), ChildFrame::DeadlineMoved(new))
            if queued.run == new.run =>
        {
            *queued = *new;
            Some(Enqueued::Merged)
        }
        (Some(_) | None, _) => None,
    };
    match merged {
        Some(enqueued) => enqueued,
        None => push_within_bound(frames, frame, bound),
    }
}

/// Gives the queued progress frame of `run`, whose count is `queued`, the count
/// `new` when it is larger.
fn merge_count(queued: &mut EndWork, new: EndWork, run: ProgressRun) -> Enqueued {
    match new > *queued {
        true => {
            *queued = new;
            Enqueued::Merged
        }
        false => Enqueued::ProgressNotGrowing(run),
    }
}

struct InboxShared {
    inbox: Mutex<Inbox>,
    notify: Notify,
}

impl InboxShared {
    fn lock(&self) -> MutexGuard<'_, Inbox> {
        // A poisoned lock means a panic while the inbox was held; its
        // frames and counts are still valid values.
        self.inbox.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn end(&self, end: ReaderEnd, reader: &FrameReader) {
        {
            let mut inbox = self.lock();
            inbox.phase = ReaderPhase::Ended(end);
            inbox.bytes_received = reader.bytes_received();
            inbox.partial = partial_of(reader);
        }
        self.notify.notify_one();
    }
}

fn partial_of(reader: &FrameReader) -> PartialFrame {
    match reader.has_partial_frame() {
        true => PartialFrame::Discarded,
        false => PartialFrame::NoneAtHand,
    }
}

/// Read frames until EOF, a failed read or a violation, and hand each to
/// the inbox. Each pass of the outer loop is one read of the socket.
/// Decodes `raw`. A body above [`DIRECT_BODY_BYTES`] is decoded on a blocking
/// thread: the check of its text reads each byte, and the runtime of the worker
/// must not wait for it. The next frame of the child waits for this one.
async fn decode_off_the_runtime(raw: RawFrame) -> Result<ChildFrame, ChildFrameRefusal> {
    match raw.body.len() > DIRECT_BODY_BYTES {
        false => decode_child_frame(&raw.meta, raw.body),
        true => {
            let decoding =
                tokio::task::spawn_blocking(move || decode_child_frame(&raw.meta, raw.body));
            match decoding.await {
                Ok(decoded) => decoded,
                Err(ended) => std::panic::resume_unwind(ended.into_panic()),
            }
        }
    }
}

async fn read_frames(
    mut stream: OwnedReadHalf,
    shared: Arc<InboxShared>,
    bound: MailboxBound,
    notices: NoticeRoute,
    relay: ChannelRelay<WriterLine>,
    #[cfg(any(test, feature = "test-support"))] reader_gate: Option<
        tokio::sync::oneshot::Receiver<()>,
    >,
) {
    #[cfg(any(test, feature = "test-support"))]
    if let Some(gate) = reader_gate {
        let _released = gate.await;
    }
    let mut reader = FrameReader::new();
    let mut last_read_at = Instant::now();
    loop {
        loop {
            let raw = match reader.next_frame() {
                Ok(Some(raw)) => raw,
                Ok(None) => break,
                Err(over) => {
                    return shared.end(ReaderEnd::Violation(Violation::OverBound(over)), &reader)
                }
            };
            let frame = match decode_off_the_runtime(raw).await {
                Ok(frame) => frame,
                Err(ChildFrameRefusal::Malformed(malformed)) => {
                    return shared.end(
                        ReaderEnd::Violation(Violation::Malformed(malformed)),
                        &reader,
                    )
                }
                Err(ChildFrameRefusal::ProtocolMismatch(mismatch)) => {
                    return shared.end(
                        ReaderEnd::Violation(Violation::ProtocolMismatch(mismatch.received)),
                        &reader,
                    )
                }
            };
            let frame = match frame {
                ChildFrame::NoticeEvents(batch) => {
                    // The notices are best effort and never wait: they take
                    // no place in the inbox of the frames about runs.
                    shared.lock().reception.note_frame(Instant::now());
                    notices.deliver(batch);
                    continue;
                }
                ChildFrame::FeedWritten => {
                    shared.lock().reception.note_frame(Instant::now());
                    notices.ring_feed();
                    continue;
                }
                ChildFrame::AttemptCall(call) => {
                    // The calls of a body take no place in the inbox of the
                    // frames about runs: they never wait for each other.
                    shared.lock().reception.note_frame(Instant::now());
                    match relay.accept(call) {
                        Accepted::Started | Accepted::NotAdmitted => continue,
                        Accepted::Violation(violation) => {
                            return shared
                                .end(ReaderEnd::Violation(Violation::Relay(violation)), &reader)
                        }
                    }
                }
                other @ (ChildFrame::Ready(_)
                | ChildFrame::BootFailed(_)
                | ChildFrame::Result(_)
                | ChildFrame::BodyReturned(_)
                | ChildFrame::LeftWorkEnded(_)
                | ChildFrame::LeftWorkStuck(_)
                | ChildFrame::SharedResult(_)
                | ChildFrame::DeadlineFired(_)
                | ChildFrame::SecondCancel(_)
                | ChildFrame::CancelFired(_)
                | ChildFrame::RunCancelled(_)
                | ChildFrame::RunStuck(_)
                | ChildFrame::LeftoverCancel(_)
                | ChildFrame::LeftoverStuck(_)
                | ChildFrame::EndProgress(_)
                | ChildFrame::IsolatedEndPath(_)
                | ChildFrame::HostSeat(_)
                | ChildFrame::DeadlineMoved(_)
                | ChildFrame::LoopBlocked(_)
                | ChildFrame::HandlerStats(_)
                | ChildFrame::WakeUpCodeMissing(_)
                | ChildFrame::WakeUpStuck(_)) => other,
                ended @ (ChildFrame::WakeUpEnded(_) | ChildFrame::WakeUpEndNotWritten(_)) => {
                    // The last commit of a wake-up may have no frame of its own.
                    notices.ring_feed();
                    ended
                }
            };
            let enqueued = {
                let mut inbox = shared.lock();
                inbox.reception.note_frame(Instant::now());
                enqueue(&mut inbox.frames, frame, bound)
            };
            match enqueued {
                Enqueued::Queued | Enqueued::Merged => shared.notify.notify_one(),
                Enqueued::Full => {
                    return shared.end(
                        ReaderEnd::Violation(Violation::MailboxFull { bound: bound.get() }),
                        &reader,
                    )
                }
                Enqueued::ProgressNotGrowing(run) => {
                    return shared.end(
                        ReaderEnd::Violation(Violation::EndProgressNotGrowing { run }),
                        &reader,
                    )
                }
            }
        }
        if reader.has_partial_frame() {
            shared.lock().reception.note_partial_left(last_read_at);
        }
        match stream.read(reader.read_space()).await {
            Ok(0) => return shared.end(ReaderEnd::Eof, &reader),
            Ok(count) => {
                reader.arrived(count);
                last_read_at = Instant::now();
                let mut inbox = shared.lock();
                inbox.bytes_received = reader.bytes_received();
                inbox.partial = partial_of(&reader);
                inbox.reception.note_bytes(last_read_at);
            }
            Err(error) =>
            {
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "io::ErrorKind is non-exhaustive; every other read error ends the channel"
                )]
                match error.kind() {
                    io::ErrorKind::Interrupted => {}
                    kind => return shared.end(ReaderEnd::ReadFailed(kind), &reader),
                }
            }
        }
        // New bytes are a change for a drain after a death.
        shared.notify.notify_one();
    }
}

/// What one look at the channel found.
enum Observed {
    Frame(ChildFrame),
    Exited,
    ChannelEnded(ReaderEnd),
    Nothing,
}

/// Write `encoded` to `writer`: a body up to [`JOINED_WRITE_BODY_BYTES`]
/// in one write with its header, a larger one in a write of its own, so it
/// is not copied.
async fn write_frame(writer: &mut OwnedWriteHalf, encoded: &EncodedFrame<'_>) -> io::Result<()> {
    match encoded.body_len() <= JOINED_WRITE_BODY_BYTES {
        true => writer.write_all(&encoded.to_bytes()).await,
        false => {
            writer.write_all(encoded.head()).await?;
            for slice in encoded.body_slices() {
                writer.write_all(slice).await?;
            }
            Ok(())
        }
    }
}

/// The most bytes that a reply frame may hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ReplyBound {
    /// The most bytes of the metadata of the frame.
    pub(super) meta_bytes: usize,
    /// The most bytes of the body of the frame.
    pub(super) body_bytes: usize,
}

impl ReplyBound {
    /// The bounds of the frame protocol.
    pub(super) const PROTOCOL: ReplyBound = ReplyBound {
        meta_bytes: MAX_META_BYTES as usize,
        body_bytes: MAX_BODY_BYTES as usize,
    };

    /// Whether `encoded` is inside both bounds. Pure.
    fn admits(self, encoded: &EncodedFrame<'_>) -> bool {
        let head = encoded.head();
        let meta_bytes = match head.first_chunk::<4>() {
            Some(length) => u32::from_be_bytes(*length) as usize,
            None => return false,
        };
        meta_bytes <= self.meta_bytes && encoded.body_len() <= self.body_bytes
    }
}

/// The frame that the parent writes for the reply `frame`: the reply itself
/// when it fits `bound`, else the reply `parent_defect`, which has no body and
/// always fits. A reply that does not fit is logged: the child never waits for
/// ever for the answer of its call.
pub(super) fn frame_that_fits(frame: AttemptReplyFrame, bound: ReplyBound) -> ParentFrame {
    let call_id = frame.call_id;
    let reply = ParentFrame::AttemptReply(frame);
    let fits = match encode_parent_frame(&reply) {
        Ok(encoded) => bound.admits(&encoded),
        Err(_over_a_protocol_bound) => false,
    };
    match fits {
        true => reply,
        false => {
            tracing::error!(
                call_id = call_id.get(),
                "the reply of a relayed call does not fit a frame; the child gets a parent defect",
            );
            ParentFrame::AttemptReply(AttemptReplyFrame::new(call_id, &AttemptReply::ParentDefect))
        }
    }
}

/// The line on which the relay of a channel writes its replies: the writer of
/// the child's socket, held weakly, so a reply never keeps the socket open, and
/// the kill of a child that does not take a reply.
#[derive(Clone)]
pub(super) struct WriterLine {
    writer: Weak<tokio::sync::Mutex<OwnedWriteHalf>>,
    child: ChildId,
    pid: ProcessId,
    spawner: SpawnerHandle,
}

impl WriterLine {
    /// The line on `writer` to the child `child` of `spawner`, whose process is
    /// `pid`.
    pub fn new(
        writer: &SharedWriter,
        child: ChildId,
        pid: ProcessId,
        spawner: SpawnerHandle,
    ) -> Self {
        Self {
            writer: Arc::downgrade(writer),
            child,
            pid,
            spawner,
        }
    }

    /// Writes `frame`, once the writers that asked for the socket before it
    /// wrote their frames. The write is bounded by `write_bound`; the wait for
    /// the socket is not, because a reply that is not written leaves its call
    /// in the child without an end. The wait ends: each writer holds the socket
    /// for one frame of bounded time, and a write that stalls kills the child,
    /// after which every write fails at once.
    ///
    /// A child that does not take the frame in time is killed: a part of the
    /// frame can be on its socket.
    pub(super) async fn write_reply(
        &self,
        frame: AttemptReplyFrame,
        write_bound: Duration,
    ) -> Result<(), ReplyNotSent> {
        let Some(writer) = self.writer.upgrade() else {
            return Err(ReplyNotSent::ChannelGone);
        };
        let chosen = frame_that_fits(frame, ReplyBound::PROTOCOL);
        let encoded = encode_parent_frame(&chosen)
            .map_err(|error| ReplyNotSent::WriteFailed(error.to_string()))?;
        let mut held = writer.lock().await;
        match tokio::time::timeout(write_bound, write_frame(&mut held, &encoded)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(ReplyNotSent::WriteFailed(error.to_string())),
            Err(_elapsed) => {
                self.kill_stalled_child();
                Err(ReplyNotSent::Stalled)
            }
        }
    }

    /// Kills the child, which did not take a reply within the write bound. The
    /// slot reads the loss as a death of the child, as for a run frame that it
    /// does not take.
    fn kill_stalled_child(&self) {
        tracing::error!(
            pid = self.pid.get(),
            "a child did not take the reply of a relayed call in time; killing it",
        );
        match self.spawner.request_kill(self.child) {
            // The answer only feeds a log; the slot sees the loss.
            Ok(_answer) => {}
            Err(refused) => tracing::error!(
                pid = self.pid.get(),
                refused = ?refused,
                "cannot kill a child that did not take the reply of a relayed call",
            ),
        }
    }
}

impl ReplyLine for WriterLine {
    fn send(
        &self,
        frame: AttemptReplyFrame,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), ReplyNotSent>> + Send + '_>>
    {
        Box::pin(self.write_reply(frame, FRAME_WRITE_BOUND))
    }
}

/// Whether the worker killed this child on purpose.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KillMark {
    NotKilled,
    KilledByParent,
}

/// The mark of a kill by the worker, shared by the channel of one child and
/// the runner heartbeat watchdog. The watchdog marks a child before it kills
/// it, so the slot reads the loss as a kill by the worker (Python
/// `register_kill_mark`, `run_kill_mark`).
#[derive(Debug, Clone, Default)]
pub struct WorkerKillMark(Arc<AtomicBool>);

impl WorkerKillMark {
    /// Record that the worker kills this child.
    pub fn mark(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    pub fn read(&self) -> KillMark {
        match self.0.load(Ordering::SeqCst) {
            true => KillMark::KilledByParent,
            false => KillMark::NotKilled,
        }
    }
}

/// The cause of a loss at the end of a closed channel, from the parent's
/// kill mark, what the kill found and the exit waited for after it.
///
/// The parent's kill mark outranks the rest. Without it, a kill outcome of
/// an already reaped child, or an exit code with no signal, says that the
/// child died by itself. The spawner can publish that death only after the
/// grace wait passed; the loss is still a death, not a lost channel.
pub(super) fn channel_lost_cause(mark: KillMark, kill: KillOutcome, exit: ChildExit) -> LossCause {
    match (mark, kill, exit) {
        (KillMark::KilledByParent, _, _) => LossCause::KilledByParent,
        (
            KillMark::NotKilled,
            KillOutcome::SentToReapedSession | KillOutcome::SessionGone | KillOutcome::PidReused,
            _,
        )
        | (KillMark::NotKilled, _, ChildExit::Reaped(ReapedExit::ExitedWith(_))) => {
            LossCause::ChildDied
        }
        (KillMark::NotKilled, _, _) => LossCause::ChannelLost,
    }
}

/// Whether a channel still kills its child when it is dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DropKill {
    Armed,
    Disarmed,
}

/// Kills the session of the child when its channel is dropped before it
/// was disposed of: the slot task that held it panicked or was aborted
/// (Python `_clear_slot`). [`ChildChannel::dispose`] disarms it, so a child
/// that exits by itself after the stop frame keeps the background
/// processes it started on purpose.
struct KillOnDrop {
    child: ChildId,
    pid: ProcessId,
    spawner: SpawnerHandle,
    state: DropKill,
}

impl KillOnDrop {
    fn disarm(mut self) {
        self.state = DropKill::Disarmed;
    }
}

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        match self.state {
            DropKill::Disarmed => {}
            DropKill::Armed => {
                // The answer is not awaited: the spawner kills the session
                // of the child, reaped or not, and the reader ends at the
                // EOF that follows.
                match self.spawner.request_kill(self.child) {
                    Ok(_answer) => {}
                    // The spawner ends after it reaped its children.
                    Err(KillOutcome::SpawnerStopped) => tracing::debug!(
                        pid = self.pid.get(),
                        "a dropped child channel asked for no kill: the spawner stopped",
                    ),
                    Err(refused) => tracing::error!(
                        pid = self.pid.get(),
                        refused = ?refused,
                        "a dropped child channel could not ask for the kill of its child",
                    ),
                }
            }
        }
    }
}

/// The parent side of one child.
pub struct ChildChannel {
    id: ChildId,
    pid: ProcessId,
    writer: SharedWriter,
    /// The runs of this child whose calls the parent runs.
    admissions: Admissions,
    shared: Arc<InboxShared>,
    reader_task: JoinHandle<()>,
    exit: watch::Receiver<ExitState>,
    drain_deadline: DrainDeadline,
    /// When the slot first saw that the channel closed while the child lived:
    /// [`CHANNEL_LOST_GRACE`] counts from it, so a wait that is dropped and
    /// started again does not start the grace again.
    closed_seen_at: Option<Instant>,
    spawner: SpawnerHandle,
    kill_mark: WorkerKillMark,
    drop_kill: KillOnDrop,
    /// The longest wait for the exit after a `SIGKILL`.
    kill_wait: Duration,
    /// A test gate that holds the kill of a closed channel after the grace
    /// for its exit passed.
    #[cfg(any(test, feature = "test-support"))]
    past_grace_gate: Option<tokio::sync::oneshot::Receiver<()>>,
}

impl ChildChannel {
    #[cfg(any(test, feature = "test-support"))]
    /// Take a spawned child: its socket moves onto the core runtime and a
    /// reader task starts. Must run inside the core runtime. `kill_wait` is
    /// the longest wait for its exit after a `SIGKILL`
    /// ([`CHILD_KILL_WAIT`] in a worker).
    ///
    /// `Err`: the socket could not join the runtime. The child is then
    /// killed by the caller; this call does not signal it.
    pub fn attach(
        spawned: SpawnedChild,
        spawner: SpawnerHandle,
        bound: MailboxBound,
        kill_wait: Duration,
    ) -> io::Result<Self> {
        Self::attach_routing(
            spawned,
            spawner,
            bound,
            kill_wait,
            (NoticeRoute::Dropped, AttemptRoute::NotServed),
        )
    }

    /// As [`ChildChannel::attach`], with the `notice_events` frames of the
    /// child going to the first route and its `attempt_call` frames to the
    /// second.
    pub fn attach_routing(
        spawned: SpawnedChild,
        spawner: SpawnerHandle,
        bound: MailboxBound,
        kill_wait: Duration,
        routes: (NoticeRoute, AttemptRoute),
    ) -> io::Result<Self> {
        Self::attach_inner(
            spawned,
            spawner,
            bound,
            kill_wait,
            routes,
            #[cfg(any(test, feature = "test-support"))]
            (None, None),
        )
    }

    /// As [`ChildChannel::attach`], except the reader task waits on `gate`
    /// before reading any byte from the child's socket. Test builds only.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn attach_with_reader_gate_for_test(
        spawned: SpawnedChild,
        spawner: SpawnerHandle,
        bound: MailboxBound,
        kill_wait: Duration,
        gate: tokio::sync::oneshot::Receiver<()>,
    ) -> io::Result<Self> {
        Self::attach_inner(
            spawned,
            spawner,
            bound,
            kill_wait,
            (NoticeRoute::Dropped, AttemptRoute::NotServed),
            (Some(gate), None),
        )
    }

    /// As [`ChildChannel::attach`], except the kill of a closed channel
    /// waits on `gate` after the grace for the exit passed. Test builds only.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn attach_with_past_grace_gate_for_test(
        spawned: SpawnedChild,
        spawner: SpawnerHandle,
        bound: MailboxBound,
        kill_wait: Duration,
        gate: tokio::sync::oneshot::Receiver<()>,
    ) -> io::Result<Self> {
        Self::attach_inner(
            spawned,
            spawner,
            bound,
            kill_wait,
            (NoticeRoute::Dropped, AttemptRoute::NotServed),
            (None, Some(gate)),
        )
    }

    fn attach_inner(
        spawned: SpawnedChild,
        spawner: SpawnerHandle,
        bound: MailboxBound,
        kill_wait: Duration,
        (notices, attempts): (NoticeRoute, AttemptRoute),
        #[cfg(any(test, feature = "test-support"))] gates: (
            Option<tokio::sync::oneshot::Receiver<()>>,
            Option<tokio::sync::oneshot::Receiver<()>>,
        ),
    ) -> io::Result<Self> {
        #[cfg(any(test, feature = "test-support"))]
        let (reader_gate, past_grace_gate) = gates;
        spawned.socket.set_nonblocking(true)?;
        let stream = tokio::net::UnixStream::from_std(spawned.socket)?;
        let (read_half, writer) = stream.into_split();
        let shared = Arc::new(InboxShared {
            inbox: Mutex::new(Inbox {
                frames: VecDeque::new(),
                phase: ReaderPhase::Reading,
                bytes_received: 0,
                partial: PartialFrame::NoneAtHand,
                reception: Reception::starting(Instant::now()),
            }),
            notify: Notify::new(),
        });
        let writer = Arc::new(tokio::sync::Mutex::new(writer));
        let admissions = Admissions::default();
        let line = WriterLine::new(&writer, spawned.id, spawned.pid, spawner.clone());
        let relay = ChannelRelay::new(attempts, admissions.clone(), line, spawned.pid.get());
        let reader_task = tokio::spawn(read_frames(
            read_half,
            Arc::clone(&shared),
            bound,
            notices,
            relay,
            #[cfg(any(test, feature = "test-support"))]
            reader_gate,
        ));
        let drop_kill = KillOnDrop {
            child: spawned.id,
            pid: spawned.pid,
            spawner: spawner.clone(),
            state: DropKill::Armed,
        };
        Ok(Self {
            id: spawned.id,
            pid: spawned.pid,
            writer,
            admissions,
            shared,
            reader_task,
            exit: spawned.exit,
            drain_deadline: DrainDeadline::default(),
            closed_seen_at: None,
            spawner,
            kill_mark: WorkerKillMark::default(),
            drop_kill,
            kill_wait,
            #[cfg(any(test, feature = "test-support"))]
            past_grace_gate,
        })
    }

    pub fn id(&self) -> ChildId {
        self.id
    }

    pub fn pid(&self) -> ProcessId {
        self.pid
    }

    /// The runs of this child whose attempt calls the parent runs: the slot
    /// admits each run it sends.
    pub fn admissions(&self) -> Admissions {
        self.admissions.clone()
    }

    /// The longest wait for the exit of this child after a `SIGKILL`.
    pub fn kill_wait(&self) -> Duration {
        self.kill_wait
    }

    /// The kill mark of this child, for the runner heartbeat registry.
    pub fn kill_mark(&self) -> WorkerKillMark {
        self.kill_mark.clone()
    }

    /// The line on which the runner beats renew the run lease of this
    /// child while it holds a run. It does not keep the socket open: once
    /// the channel is disposed of, a renewal finds the child gone.
    pub fn run_lease_line(&self) -> RunLeaseLine {
        RunLeaseLine {
            writer: Arc::downgrade(&self.writer),
        }
    }

    /// The process state of the child, for the runner heartbeat: it beats
    /// only children that run.
    pub fn exit_watch(&self) -> watch::Receiver<ExitState> {
        self.exit.clone()
    }

    pub fn has_exited(&self) -> bool {
        *self.exit.borrow() != ExitState::Running
    }

    /// How the reception of frames stands now: the count of complete frames
    /// and the partial frame, if one is being read.
    pub fn reception(&self) -> Reception {
        self.shared.lock().reception
    }

    /// Whether the reader ended: EOF, a failed read, or a violation. A child
    /// whose channel closed can never report a result.
    pub fn channel_closed(&self) -> bool {
        matches!(self.shared.lock().phase, ReaderPhase::Ended(_))
    }

    /// Wait until the reader ended ([`Self::channel_closed`]). It takes no
    /// frame. For a slot whose child runs nothing: no other wait reads the
    /// channel then.
    pub async fn closed(&self) {
        loop {
            let notified = self.shared.notify.notified();
            if self.channel_closed() {
                return;
            }
            notified.await;
        }
    }

    /// Send one frame, bounded by [`FRAME_WRITE_BOUND`]. A body up to
    /// [`JOINED_WRITE_BODY_BYTES`] goes in one write with its header; a
    /// larger one in a write of its own, so it is not copied.
    ///
    /// The run lease that a frame carries counts from this call: the time that
    /// the frame waits for the socket is taken from it. So the wait never makes
    /// the lease of the child reach past the window of the worker, as in a
    /// renewal ([`RunLeaseLine::renew`]).
    pub async fn send(&mut self, frame: &ParentFrame) -> Result<(), SendFailure> {
        let asked_at = Instant::now();
        let written = async {
            let mut writer = self.writer.lock().await;
            let encoded = encode_waited_parent_frame(frame, asked_at.elapsed())
                .map_err(SendFailure::Encode)?;
            write_frame(&mut writer, &encoded)
                .await
                .map_err(|error| SendFailure::Write(error.kind()))
        };
        match tokio::time::timeout(FRAME_WRITE_BOUND, written).await {
            Ok(sent) => sent,
            Err(_elapsed) => Err(SendFailure::TimedOut),
        }
    }

    /// Send a frame that asks something of a child while it runs its
    /// occupant: a cancel at the stop of the worker, or a linger signal. A child
    /// that closed its socket is no failure here: the next wait gives the
    /// frames that it wrote before, then its loss.
    ///
    /// Errors: [`SendFailure::TimedOut`] and [`SendFailure::Encode`], never
    /// [`SendFailure::Write`]. The caller kills the child after each, as after
    /// a run frame that was not sent.
    pub async fn send_notice(&mut self, frame: &ParentFrame) -> Result<(), SendFailure> {
        match self.send(frame).await {
            Ok(()) => Ok(()),
            Err(SendFailure::Write(kind)) => {
                tracing::debug!(
                    pid = self.pid.get(),
                    error = ?kind,
                    "a notice did not reach a child: its socket is closed ({kind:?})",
                );
                Ok(())
            }
            Err(failure @ (SendFailure::TimedOut | SendFailure::Encode(_))) => Err(failure),
        }
    }

    /// Send one frame and wait for the socket with no time bound: a child
    /// that reads slowly is not killed for it. For the handler child, whose
    /// events may wait. A send that is dropped before it returns may leave
    /// part of the frame on the socket; the caller then kills the child.
    ///
    /// Errors: [`SendFailure::Encode`], [`SendFailure::Write`]. Never
    /// [`SendFailure::TimedOut`].
    pub async fn send_unbounded(&mut self, frame: &ParentFrame) -> Result<(), SendFailure> {
        let encoded = encode_parent_frame(frame).map_err(SendFailure::Encode)?;
        let mut writer = self.writer.lock().await;
        write_frame(&mut writer, &encoded)
            .await
            .map_err(|error| SendFailure::Write(error.kind()))
    }

    fn observe(&mut self) -> Observed {
        let mut inbox = self.shared.lock();
        let frame = inbox.frames.pop_front();
        let exited = *self.exit.borrow() != ExitState::Running;
        if exited {
            self.drain_deadline.observed();
        }
        match (frame, exited, &inbox.phase) {
            (Some(frame), _, _) => Observed::Frame(frame),
            (None, true, _) => Observed::Exited,
            (None, false, ReaderPhase::Ended(end)) => Observed::ChannelEnded(end.clone()),
            (None, false, ReaderPhase::Reading) => Observed::Nothing,
        }
    }

    /// The next frame that is in the inbox now. It waits for nothing, and it
    /// gives no verdict. For a wait that another event ended: a frame that came
    /// before the event is not lost.
    pub fn frame_at_hand(&mut self) -> Option<ChildFrame> {
        self.shared.lock().frames.pop_front()
    }

    /// Wait for the next frame, or for a verdict that none will come.
    /// `None` waits until a frame or a loss. One waiter at a time: the slot
    /// task that owns this child.
    ///
    /// The end of `bound` gets one more look at the child: the wait can be
    /// polled after both a frame and the end of the bound came, and the frame
    /// wins.
    pub async fn await_frame(&mut self, bound: Option<Duration>) -> FrameWait {
        let until = bound.map(|bound| Instant::now() + bound);
        let mut bound_passed = false;
        loop {
            match self.observe() {
                Observed::Frame(frame) => return FrameWait::Frame(frame),
                Observed::Exited => return self.verdict_after_exit().await,
                Observed::ChannelEnded(end) => return self.channel_lost(end).await,
                Observed::Nothing if bound_passed => return FrameWait::Expired,
                Observed::Nothing => {}
            }
            let shared = Arc::clone(&self.shared);
            let notified = shared.notify.notified();
            let expired = async {
                match until {
                    Some(until) => tokio::time::sleep_until(until).await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                () = notified => {}
                changed = self.exit.changed() => {
                    if changed.is_err() {
                        return FrameWait::Lost(self.lost(LossCause::SpawnerStopped, ChildExit::ExitUnknown));
                    }
                }
                () = expired => bound_passed = true,
            }
        }
    }

    /// The child is reaped: read what it already wrote, then decide. The
    /// read ends when the reader ends or [`DRAIN_DEADLINE`] passes. It never
    /// ends on a quiet socket: the reader task can be delayed while a
    /// complete frame waits in the socket buffer.
    async fn verdict_after_exit(&mut self) -> FrameWait {
        let until = self.drain_deadline.until();
        loop {
            let shared = Arc::clone(&self.shared);
            let notified = shared.notify.notified();
            tokio::pin!(notified);
            // Register the waiter before the inbox is read, so a frame or
            // the reader end that arrives after the read wakes this wait.
            let _ = notified.as_mut().enable();
            let reader_ended = {
                let mut inbox = self.shared.lock();
                match inbox.frames.pop_front() {
                    Some(frame) => return FrameWait::Frame(frame),
                    None => matches!(inbox.phase, ReaderPhase::Ended(_)),
                }
            };
            // The reader ended: every byte the child wrote is in.
            if reader_ended || Instant::now() >= until {
                let exit = self.current_exit();
                return FrameWait::Lost(self.lost(self.loss_cause(exit), exit));
            }
            // A timeout ends the wait at the deadline; the next pass returns
            // the loss.
            let _ = tokio::time::timeout_at(until, notified).await;
        }
    }

    /// The reader ended while the child was not reaped.
    async fn channel_lost(&mut self, end: ReaderEnd) -> FrameWait {
        match end {
            ReaderEnd::Violation(violation) => {
                tracing::error!(
                    pid = self.pid.get(),
                    violation = ?violation,
                    "a child broke the frame protocol; killing it"
                );
                let _ = self.kill_group().await;
                let exit = self.wait_exit(self.kill_wait).await;
                FrameWait::Lost(self.lost(violation.loss_cause(), exit))
            }
            ReaderEnd::Eof | ReaderEnd::ReadFailed(_) => {
                let seen_at = *self.closed_seen_at.get_or_insert_with(Instant::now);
                let grace =
                    (seen_at + CHANNEL_LOST_GRACE).saturating_duration_since(Instant::now());
                let _ = self.wait_exit(grace).await;
                if self.has_exited() {
                    self.drain_deadline.observed();
                    return self.verdict_after_exit().await;
                }
                #[cfg(any(test, feature = "test-support"))]
                if let Some(gate) = self.past_grace_gate.take() {
                    let _released = gate.await;
                }
                // The kill outcome is read before the exit wait: it says
                // whether the child was already reaped when the kill ran.
                // Then the exit wait returns the reaped exit.
                let kill = self.kill_group().await;
                let exit = self.wait_exit(self.kill_wait).await;
                let cause = channel_lost_cause(self.kill_mark.read(), kill, exit);
                FrameWait::Lost(self.lost(cause, exit))
            }
        }
    }

    /// The loss cause, read in this order: a violation, a kill by the
    /// parent, a channel lost with a live child, a death. `exit` is the
    /// same child exit that the reported loss carries.
    fn loss_cause(&self, exit: ChildExit) -> LossCause {
        let phase = self.shared.lock().phase.clone();
        match (phase, self.kill_mark.read(), exit) {
            (ReaderPhase::Ended(ReaderEnd::Violation(violation)), _, _) => violation.loss_cause(),
            (_, KillMark::KilledByParent, _) => LossCause::KilledByParent,
            (
                ReaderPhase::Ended(ReaderEnd::Eof | ReaderEnd::ReadFailed(_)),
                KillMark::NotKilled,
                ChildExit::ExitUnknown,
            ) => LossCause::ChannelLost,
            (_, KillMark::NotKilled, _) => LossCause::ChildDied,
        }
    }

    fn current_exit(&self) -> ChildExit {
        self.exit.borrow().exit_seen()
    }

    fn lost(&self, cause: LossCause, exit: ChildExit) -> ChildLost {
        ChildLost {
            cause,
            exit,
            partial: self.shared.lock().partial,
            pid: self.pid,
        }
    }

    /// Describe this child's end for a cause the caller knows.
    pub fn lost_for(&self, cause: LossCause) -> ChildLost {
        self.lost(cause, self.current_exit())
    }

    /// `SIGKILL` to the child's session. The caller releases the runner
    /// beats of the child's tasks first.
    pub async fn kill_group(&self) -> KillOutcome {
        self.spawner.kill_session(self.id).await
    }

    /// Kill on the caller's request, and report the loss as such.
    pub async fn kill_for_caller(&mut self) -> KillOutcome {
        self.kill_mark.mark();
        self.kill_group().await
    }

    /// Wait up to `bound` for the exit. Sends no signal.
    pub async fn wait_exit(&mut self, bound: Duration) -> ChildExit {
        wait_for_exit(&mut self.exit, bound).await
    }

    /// Kill a child that sent a valid frame at the wrong time, and wait for
    /// it.
    pub async fn discard_violating_child(&mut self) -> ChildLost {
        let _ = self.kill_group().await;
        let exit = self.wait_exit(self.kill_wait).await;
        self.lost(LossCause::ProtocolViolation, exit)
    }

    /// Ask a child with no task to exit. A child that exits by itself keeps
    /// any background process that a task started on purpose, so only a
    /// child that ignores the stop frame for [`CHILD_STOP_TIMEOUT`] is
    /// killed. Then the channel is closed.
    pub async fn retire(mut self) -> ChildExit {
        let sent = self.send(&ParentFrame::Stop).await;
        let exit = match sent {
            Ok(()) => self.wait_exit(CHILD_STOP_TIMEOUT).await,
            Err(_) => ChildExit::ExitUnknown,
        };
        if exit == ChildExit::ExitUnknown {
            tracing::warn!(
                pid = self.pid.get(),
                "a child did not exit {}s after the stop frame; killing it",
                CHILD_STOP_TIMEOUT.as_secs()
            );
            let _ = self.kill_group().await;
        }
        self.dispose().await
    }

    /// Wait for a child that said it ends itself once its last frame is
    /// written (its core stopped, or its start hook failed). No stop frame is
    /// sent: the child is already ending. A child that has not exited after
    /// [`CHILD_STOP_TIMEOUT`] is killed. Then the session of the child is
    /// killed and the channel closed, as for a child that ended by itself
    /// ([`Self::dispose_lost`]).
    pub async fn await_own_end(mut self) -> ChildExit {
        let exit = self.wait_exit(CHILD_STOP_TIMEOUT).await;
        if exit == ChildExit::ExitUnknown {
            tracing::warn!(
                pid = self.pid.get(),
                "a child that said it ends itself did not exit within {}s; killing it",
                CHILD_STOP_TIMEOUT.as_secs()
            );
        }
        self.dispose_lost().await
    }

    /// Close the socket and wait for the exit, bounded. A process that has
    /// not ended by then stays registered with the spawner, which reaps it
    /// whenever it ends.
    pub async fn dispose(self) -> ChildExit {
        let Self {
            pid,
            writer,
            reader_task,
            exit: mut exit_state,
            drop_kill,
            kill_wait,
            ..
        } = self;
        drop_kill.disarm();
        reader_task.abort();
        drop(writer);
        let exit = wait_for_exit(&mut exit_state, kill_wait).await;
        if exit == ChildExit::ExitUnknown {
            tracing::error!(
                pid = pid.get(),
                "a child did not end {}s after SIGKILL",
                kill_wait.as_secs_f64()
            );
        }
        exit
    }

    /// Kill a lost child with any subprocesses it left, then dispose of it.
    pub async fn dispose_lost(self) -> ChildExit {
        let _ = self.kill_group().await;
        self.dispose().await
    }

    /// The write half of the socket, for a test that holds it while a frame is
    /// sent.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn writer_for_test(&self) -> SharedWriter {
        Arc::clone(&self.writer)
    }

    /// Write raw bytes to the child, for tests of the reader rules.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn send_raw(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.writer.lock().await.write_all(bytes).await
    }
}

/// How one renewal of a run lease on a [`RunLeaseLine`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseRenewal {
    /// The whole `run_lease` frame is written.
    Sent,
    /// The slot of the child held the socket past the wait of the renewal
    /// ([`line_wait_bound`]): nothing of the renewal was written.
    LineBusy,
    /// The channel of the child was disposed of: nothing was written.
    ChildGone,
    /// The write failed: the child closed its socket. The slot sees the
    /// loss of the child.
    WriteFailed(io::ErrorKind),
    /// The frame was not written within the write bound of the renewal
    /// ([`FRAME_WRITE_BOUND`] in the worker): part of the frame may be on
    /// the socket, so the caller kills the child.
    WriteStalled,
}

/// The longest wait of a renewal for the socket of its child: the time
/// that the lease of the renewal, computed at the start of the wait, has
/// left, and at most [`FRAME_WRITE_BOUND`]. A renewal that gets the socket
/// after that lease ended has no value: the child's own lease, which an
/// earlier coverage set, ended no later, and the child ended itself. Pure.
fn line_wait_bound(lease: RunLease) -> Duration {
    match lease.remaining() {
        Some(left) => left.min(FRAME_WRITE_BOUND),
        None => FRAME_WRITE_BOUND,
    }
}

/// The renewal line of the run lease of one child: a weak hold on the
/// write half of its socket.
#[derive(Clone)]
pub struct RunLeaseLine {
    writer: Weak<tokio::sync::Mutex<OwnedWriteHalf>>,
}

impl RunLeaseLine {
    /// Write a `run_lease` frame to the child: one whole frame, after any
    /// frame that the slot writes now. `lease_now` gives the lease at the
    /// call: once before the wait for the socket, which it bounds
    /// ([`line_wait_bound`]), and once the socket is held, for the frame,
    /// so a wait for the socket never makes the lease reach past the
    /// parent's window. The write is bounded by `write_bound`. It does not
    /// kill the child; the caller acts on [`LeaseRenewal::WriteStalled`].
    pub async fn renew(
        &self,
        lease_now: impl Fn() -> RunLease,
        write_bound: Duration,
    ) -> LeaseRenewal {
        let Some(writer) = self.writer.upgrade() else {
            return LeaseRenewal::ChildGone;
        };
        let wait = line_wait_bound(lease_now());
        let Ok(mut held) = tokio::time::timeout(wait, writer.lock()).await else {
            return LeaseRenewal::LineBusy;
        };
        let frame = ParentFrame::RunLease(lease_now());
        let encoded = encode_parent_frame(&frame)
            .expect("a run_lease frame is far below every bound of the header");
        match tokio::time::timeout(write_bound, write_frame(&mut held, &encoded)).await {
            Ok(Ok(())) => LeaseRenewal::Sent,
            Ok(Err(error)) => LeaseRenewal::WriteFailed(error.kind()),
            Err(_) => LeaseRenewal::WriteStalled,
        }
    }

    /// A line with no child behind it: every renewal finds the child gone.
    /// For registry tests whose children have no channel.
    #[cfg(any(test, feature = "test-support"))]
    pub fn detached() -> Self {
        Self {
            writer: Weak::new(),
        }
    }

    /// A line on the write half `writer`, for tests that read the renewal
    /// on the other end of a socket pair. The caller keeps `writer`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn on(writer: &SharedWriter) -> Self {
        Self {
            writer: Arc::downgrade(writer),
        }
    }
}

/// A shared write half of `stream`, for tests of [`RunLeaseLine`].
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn test_shared_writer(stream: tokio::net::UnixStream) -> SharedWriter {
    let (_read_half, writer) = stream.into_split();
    Arc::new(tokio::sync::Mutex::new(writer))
}
