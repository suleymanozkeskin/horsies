//! The frame link of a child whose host program reads the parent's frames
//! itself: the Python child. A native thread reads the socket, records the
//! run lease of each run frame and of each `run_lease` frame at its
//! receipt, and hands the frames to the host in order; the runs held and
//! the lease watch are native too. So no step of the run lease waits for
//! the host's runtime: a Python body that holds the GIL cannot delay the
//! receipt of a lease, the watch, or the exit.
//!
//! - Before the init frame, every frame is handed on. The init frame of a
//!   task child makes the link keep `run_lease` frames: it records them
//!   and hands them to no one. The init frame of the handler child makes it
//!   hand every frame on: that child holds no run, and its host refuses a
//!   lease frame.
//! - The host counts the runs it holds ([`HostFrameLink::begin_run`],
//!   [`HostFrameLink::end_run`]) and starts the watch once, before its
//!   ready frame ([`HostFrameLink::start_lease_watch`]). The watch ends the
//!   process with `RUN_LEASE_ENDED_EXIT_CODE` when the lease ended while
//!   a run is held, and writes its cause to the standard error: the host's
//!   log may need the runtime that a body holds. It waits for that line at
//!   most 100 ms, then ends the process at once, with no exit handler.
//! - At the end of the socket, a failed read, a frame over the bounds or a
//!   refused frame, the link hands that end on and reads no more: the host
//!   decides the exit, as it did when it read the socket itself.
//! - The link holds at most a bound of frames for the host: the protocol
//!   bound for a task child ([`HOST_LINK_FRAME_BOUND`]), and a small one for
//!   the handler child ([`HANDLER_LINK_FRAME_BOUND`]). At the bound the link
//!   reads no more, so the socket holds the parent back until the host takes
//!   a frame.

use std::io::{self, Read};
use std::num::NonZeroUsize;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use super::host_link_queue::{LinkQueue, TakeTimedOut, Taken};
use super::link::{frame_lease, FrameLease, ReadEnd};
use super::run_lease::{start_lease_watch, HeldRuns, LeaseEndLog, RunLeaseClock};
use crate::worker::executor::protocol::{
    decode_parent_frame, ChildKind, FrameOverBound, FrameReader, ParentFrame, ParentFrameRefusal,
    RawFrame,
};
use perennial_core_model::core::child_start::MAX_SEATS_PER_SHARED_ASYNC_CHILD;

const HOST_LINK_THREAD_NAME: &str = "perennial-child-link";

/// The frames the link holds for the host at most, before the init frame
/// and in a task child: the mailbox bound of the largest shared child
/// (`4 × seats + 2`, the bound of the core child host's serve loop) and the
/// init frame. A parent that keeps the protocol sends at most
/// `2 × seats + 1` frames ahead of the host (one run frame per seat, one
/// stop per run, one `stop`), so the link of a task child never waits on a
/// full queue, and the renewals it reads are recorded at their receipt;
/// renewals never enter the queue.
pub const HOST_LINK_FRAME_BOUND: usize = 4 * MAX_SEATS_PER_SHARED_ASYNC_CHILD as usize + 3;

/// The frames the link holds for the host at most in the handler child,
/// which records no lease: one. With the one frame that the link thread
/// holds while it waits, that is two `events` frames of at most
/// `MAX_EVENTS_PER_FRAME × MAX_EVENT_WIRE_BYTES` (16.5 MiB) of events each,
/// and the read buffer (at most `READ_BUFFER_BOUND`, about 7.3 MiB): about
/// 40 MiB. The events that wait in the event queue of the worker parent are
/// a separate bound (`EVENT_QUEUE_BYTE_BOUND`, 64 MiB of wire form); the
/// handler child holds only this link's share.
/// Past that the socket holds the parent back, as when the host read the
/// socket itself.
pub(super) const HANDLER_LINK_FRAME_BOUND: usize = 1;

/// What the link hands to the host, in the order of the socket.
#[derive(Debug)]
pub enum HostLinkItem {
    /// A whole parent frame. A task child never gets a `run_lease` frame
    /// after its init frame: the link recorded it. Boxed: a parent frame is
    /// much larger than the other variants.
    Frame(Box<ParentFrame>),
    /// A header over the bounds: the socket cannot be read on.
    OverBound(FrameOverBound),
    /// A frame that does not decode, or an init frame of another protocol
    /// version: the socket cannot be read on.
    Refused(ParentFrameRefusal),
    /// The link reads no more.
    Ended(HostLinkEnd),
}

/// Why the link reads no more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostLinkEnd {
    /// The parent closed the socket.
    Eof,
    /// A read of the socket failed.
    ReadFailed,
    /// The link handed its end (one of the other items that end it) on
    /// before: no item follows.
    AfterEnd,
}

/// No item came within the bound of [`HostFrameLink::next_item_within`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("no parent frame came within {0:?}")]
pub struct NoItemWithin(pub Duration);

/// What the link does with the run lease of a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LinkIntake {
    /// No init frame yet: every frame is handed on.
    BeforeInit,
    /// A task child: leases are recorded; a `run_lease` frame is not
    /// handed on.
    Record,
    /// The handler child: every frame is handed on.
    HandOnAll,
}

impl LinkIntake {
    /// The frames that the link holds for the host at most with this
    /// intake. Pure.
    fn frame_bound(self) -> NonZeroUsize {
        let frames = match self {
            Self::BeforeInit | Self::Record => HOST_LINK_FRAME_BOUND,
            Self::HandOnAll => HANDLER_LINK_FRAME_BOUND,
        };
        NonZeroUsize::new(frames).expect("each link bound is at least one frame")
    }

    /// The intake after the init frame of `kind`. Pure.
    fn of_kind(kind: &ChildKind) -> Self {
        match kind {
            ChildKind::Isolated(_) | ChildKind::SharedAsync(_) | ChildKind::SharedThread(_) => {
                Self::Record
            }
            ChildKind::Handler => Self::HandOnAll,
        }
    }
}

/// The link of one child. Safe to share between threads: any thread takes
/// items ([`HostFrameLink::next_item`]) and counts runs. Dropping it lets
/// the link thread end.
pub struct HostFrameLink {
    items: Arc<LinkQueue<HostLinkItem>>,
    clock: RunLeaseClock,
    held: HeldRuns,
}

impl Drop for HostFrameLink {
    fn drop(&mut self) {
        self.items.end_taking();
    }
}

/// Marks the end of the putter of `queue` when the link thread ends, also
/// by a panic.
struct PutterEnd(Arc<LinkQueue<HostLinkItem>>);

impl Drop for PutterEnd {
    fn drop(&mut self) {
        self.0.end_putting();
    }
}

/// A count of runs that would go below zero: the host ended a run it never
/// began.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the host ended a run of the run lease count while it held none")]
pub struct NoRunHeld;

/// Start the link on `socket`, the child's end of the channel from the
/// worker parent; the link reads it from now on, and the host only writes
/// to it.
///
/// Errors: the OS refused the thread.
pub fn start_host_frame_link(socket: UnixStream) -> io::Result<HostFrameLink> {
    let items = Arc::new(LinkQueue::new(LinkIntake::BeforeInit.frame_bound()));
    let putter = PutterEnd(Arc::clone(&items));
    let clock = RunLeaseClock::new();
    let recorder = clock.clone();
    let _reader = thread::Builder::new()
        .name(HOST_LINK_THREAD_NAME.to_owned())
        .spawn(move || read_into(&socket, &recorder, &putter))?;
    Ok(HostFrameLink {
        items,
        clock,
        held: HeldRuns::default(),
    })
}

/// The body of the link thread: read each frame of `socket`, record its
/// lease in `clock` per the intake, and put it in the queue of `putter`
/// (bounded per the intake), until the end of the socket, a refusal, or a
/// host that dropped its link.
fn read_into(socket: &UnixStream, clock: &RunLeaseClock, putter: &PutterEnd) {
    let mut reader = FrameReader::new();
    let mut intake = LinkIntake::BeforeInit;
    loop {
        let item = match read_next_frame(socket, &mut reader) {
            Err(ReadEnd::Eof) => HostLinkItem::Ended(HostLinkEnd::Eof),
            Err(ReadEnd::Failed) => HostLinkItem::Ended(HostLinkEnd::ReadFailed),
            Err(ReadEnd::OverBound(over)) => HostLinkItem::OverBound(over),
            Ok(raw) => {
                let received_at = Instant::now();
                match decode_parent_frame(&raw.meta, raw.body) {
                    Err(refusal) => HostLinkItem::Refused(refusal),
                    Ok(frame) => {
                        let before = intake;
                        let handed_on = take_frame(&mut intake, clock, frame, received_at);
                        if intake != before {
                            putter.0.set_bound(intake.frame_bound());
                        }
                        match handed_on {
                            Some(frame) => HostLinkItem::Frame(Box::new(frame)),
                            None => continue,
                        }
                    }
                }
            }
        };
        let ends = !matches!(item, HostLinkItem::Frame(_));
        if putter.0.put(item).is_err() || ends {
            // The host dropped its link, or the socket cannot be read on.
            return;
        }
    }
}

/// Read exactly the next frame from `socket`. The host shares the open file
/// of the socket and may set it non-blocking (a timeout of the Python
/// socket): a read that would block waits until the socket is readable.
/// Each pass reads at least one byte, waits, or ends, so the loop ends
/// within the frame's bytes.
fn read_next_frame(socket: &UnixStream, reader: &mut FrameReader) -> Result<RawFrame, ReadEnd> {
    let mut stream = socket;
    loop {
        match reader.next_frame() {
            Ok(Some(raw)) => return Ok(raw),
            Ok(None) => {}
            Err(over) => return Err(ReadEnd::OverBound(over)),
        }
        match stream.read(reader.read_space()) {
            Ok(0) => return Err(ReadEnd::Eof),
            Ok(count) => reader.arrived(count),
            Err(error) =>
            {
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "io::ErrorKind is non-exhaustive; every other read error ends the link"
                )]
                match error.kind() {
                    io::ErrorKind::Interrupted => {}
                    io::ErrorKind::WouldBlock => wait_readable(socket)?,
                    _ => return Err(ReadEnd::Failed),
                }
            }
        }
    }
}

/// Wait until `socket` is readable or closed, with no bound: the link
/// waits for the parent as a blocking read would.
fn wait_readable(socket: &UnixStream) -> Result<(), ReadEnd> {
    let mut wanted = libc::pollfd {
        fd: socket.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: `wanted` is one valid `pollfd` that lives for the call, and
    // the count passed is 1. A negative timeout waits with no bound.
    let ready = unsafe { libc::poll(&mut wanted, 1, -1) };
    match ready {
        -1 =>
        {
            #[allow(
                clippy::wildcard_enum_match_arm,
                reason = "io::ErrorKind is non-exhaustive; every other poll error ends the link"
            )]
            match io::Error::last_os_error().kind() {
                io::ErrorKind::Interrupted => Ok(()),
                _ => Err(ReadEnd::Failed),
            }
        }
        _ => Ok(()),
    }
}

/// Record the lease of `frame`, received at `received_at`, per `intake`,
/// and give the frame when the host gets it. An init frame sets the intake.
fn take_frame(
    intake: &mut LinkIntake,
    clock: &RunLeaseClock,
    frame: ParentFrame,
    received_at: Instant,
) -> Option<ParentFrame> {
    if let ParentFrame::Init(init) = &frame {
        *intake = LinkIntake::of_kind(&init.child_kind);
    }
    match (*intake, frame_lease(&frame)) {
        (LinkIntake::Record, FrameLease::Renewal(lease)) => {
            clock.receive(lease, received_at);
            None
        }
        (LinkIntake::Record, FrameLease::OfRun(lease)) => {
            clock.receive(lease, received_at);
            Some(frame)
        }
        (LinkIntake::Record, FrameLease::NoLease)
        | (LinkIntake::BeforeInit | LinkIntake::HandOnAll, _) => Some(frame),
    }
}

impl HostFrameLink {
    /// The next item, in the order of the socket; blocks until one is
    /// there. After the item that ended the link, [`HostLinkEnd::AfterEnd`].
    pub fn next_item(&self) -> HostLinkItem {
        match self.items.take() {
            Taken::Item(item) => item,
            Taken::PutterEnded => HostLinkItem::Ended(HostLinkEnd::AfterEnd),
        }
    }

    /// [`HostFrameLink::next_item`], bounded by `bound`.
    ///
    /// Errors: no item came within `bound`; the next call can still take
    /// it.
    pub fn next_item_within(&self, bound: Duration) -> Result<HostLinkItem, NoItemWithin> {
        match self.items.take_within(bound) {
            Ok(Taken::Item(item)) => Ok(item),
            Ok(Taken::PutterEnded) => Ok(HostLinkItem::Ended(HostLinkEnd::AfterEnd)),
            Err(TakeTimedOut) => Err(NoItemWithin(bound)),
        }
    }

    /// The host took a run: it counts for the run lease until
    /// [`HostFrameLink::end_run`].
    pub fn begin_run(&self) {
        let _held_before = self.held.counter().fetch_add(1, Ordering::AcqRel);
    }

    /// The run of an earlier [`HostFrameLink::begin_run`] ended.
    ///
    /// Errors: no run is held; the count stays at zero.
    pub fn end_run(&self) -> Result<(), NoRunHeld> {
        match self
            .held
            .counter()
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                held.checked_sub(1)
            }) {
            Ok(_held_before) => Ok(()),
            Err(_zero) => Err(NoRunHeld),
        }
    }

    /// The runs that the host holds now.
    pub fn runs_held(&self) -> usize {
        self.held.count()
    }

    /// The lease that the link recorded last, for tests of the receipt.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn lease_state(&self) -> super::run_lease::LeaseState {
        self.clock.read()
    }

    /// The items that wait for the host now, for tests of the bound.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn queued_items(&self) -> usize {
        self.items.queued()
    }

    /// Start the lease watch: it ends the process with
    /// `RUN_LEASE_ENDED_EXIT_CODE` once the lease ended while a run is
    /// held, after it wrote the cause to the standard error (at most 100 ms;
    /// a line that blocks is left). The exit runs no exit handler and
    /// flushes no buffer. Call it once: each call starts one more watch.
    ///
    /// Errors: the OS refused the thread.
    pub fn start_lease_watch(&self) -> io::Result<()> {
        start_lease_watch(
            self.clock.clone(),
            self.held.clone(),
            LeaseEndLog::StandardError,
        )
    }
}
