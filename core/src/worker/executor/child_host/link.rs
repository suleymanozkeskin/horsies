//! The child's side of its socket: blocking frame reads, the control thread
//! that owns them, and the write of one frame. The writer thread that sends
//! every child frame is in `frame_writer`.
//!
//! The control thread of a task child also records each run lease when
//! it reads its frame ([`LeaseIntake`]): the receipt is the start of the
//! lease, whatever the serve loop does.
//!
//! The control thread owns the socket reads, so the end of the parent shows
//! whatever the task code does: at EOF or a failed read the child exits at
//! once with the parent-gone code; nothing can save its result, and a run
//! that went on could overlap a retry of the same task. Both threads end
//! the process through the [`ProcessExit`] of the child app.

use std::io::{self, Read};
use std::os::unix::net::UnixStream;
use std::thread;

#[cfg(test)]
pub(super) use super::frame_writer::QueuedFrames;
pub(super) use super::frame_writer::{Flushed, FrameWriter};
use std::time::Instant;

use tokio::sync::mpsc;

use super::relay::ReplyIntake;
use super::run_lease::RunLeaseClock;
use crate::process_exit::ProcessExit;
use crate::worker::executor::protocol::{
    decode_parent_frame, encode_child_frame, ChildFrame, FrameOverBound, FrameReader, ParentFrame,
    RawFrame, RunLease, BAD_PARENT_FRAME_EXIT_CODE, PARENT_GONE_EXIT_CODE,
};

const CONTROL_THREAD_NAME: &str = "perennial-child-control";

/// Why a blocking frame read ended without a frame.
#[derive(Debug)]
pub(super) enum ReadEnd {
    Eof,
    /// The read failed. Every caller treats it as the end of the parent, so
    /// the I/O error is not kept.
    Failed,
    OverBound(FrameOverBound),
}

/// Read exactly the next frame from `stream`. Each pass reads at least one
/// byte or ends, so the loop ends within the frame's bytes.
pub(super) fn read_frame<R: Read>(
    stream: &mut R,
    reader: &mut FrameReader,
) -> Result<RawFrame, ReadEnd> {
    loop {
        match reader.next_frame() {
            Ok(Some(raw)) => return Ok(raw),
            Ok(None) => {}
            Err(over) => return Err(ReadEnd::OverBound(over)),
        }
        match stream.read(reader.read_space()) {
            Ok(0) => return Err(ReadEnd::Eof),
            Ok(count) => reader.arrived(count),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(_error) => return Err(ReadEnd::Failed),
        }
    }
}

/// Write one child frame. A frame that cannot be encoded is a defect of the
/// child host, which bounds every result body before it builds the frame.
pub(super) fn write_frame(socket: &UnixStream, frame: &ChildFrame) -> io::Result<()> {
    let encoded =
        encode_child_frame(frame).expect("the child host bounds every frame before it is sent");
    encoded.write_to(socket)
}

/// What the control thread does with the run lease of a frame.
#[derive(Clone)]
pub(super) enum LeaseIntake {
    /// A task child: the lease of each run frame is recorded in the clock
    /// before the run is handed on; a `run_lease` frame is recorded and
    /// not handed on.
    Record(RunLeaseClock),
    /// The handler child: it holds no run, so every frame is handed on and
    /// its serve loop refuses a lease frame.
    HandOnAll,
}

/// The run lease that a parent frame carries.
pub(super) enum FrameLease {
    /// The first lease of a run, in its run frame.
    OfRun(RunLease),
    /// A `run_lease` frame: the renewed lease.
    Renewal(RunLease),
    NoLease,
}

/// The run lease of `frame`. Pure.
pub(super) fn frame_lease(frame: &ParentFrame) -> FrameLease {
    match frame {
        ParentFrame::Run { run_lease, .. }
        | ParentFrame::SharedRun { run_lease, .. }
        | ParentFrame::RunWakeUp { run_lease, .. }
        | ParentFrame::SharedRunWakeUp { run_lease, .. } => FrameLease::OfRun(*run_lease),
        ParentFrame::RunLease(lease) => FrameLease::Renewal(*lease),
        ParentFrame::Init(_)
        | ParentFrame::WakeUpLingerWake { .. }
        | ParentFrame::SuspendLingerNow { .. }
        | ParentFrame::CancelWakeUp { .. }
        | ParentFrame::CancelRun { .. }
        | ParentFrame::Events(_)
        | ParentFrame::AttemptReply(_)
        | ParentFrame::WorkerEndedSpan(_)
        | ParentFrame::Stop => FrameLease::NoLease,
    }
}

/// Whether the serve loop gets a frame after its lease was taken.
enum AfterLease {
    /// Boxed: a parent frame is much larger than the other variant.
    HandOn(Box<ParentFrame>),
    /// A renewal that the clock recorded: the serve loop never sees it.
    Recorded,
}

/// Record the run lease of `frame`, received at `received_at`, per
/// `intake`, and say whether the serve loop gets the frame.
fn take_lease(intake: &LeaseIntake, frame: ParentFrame, received_at: Instant) -> AfterLease {
    match (intake, frame_lease(&frame)) {
        (LeaseIntake::Record(clock), FrameLease::Renewal(lease)) => {
            clock.receive(lease, received_at);
            AfterLease::Recorded
        }
        (LeaseIntake::Record(clock), FrameLease::OfRun(lease)) => {
            clock.receive(lease, received_at);
            AfterLease::HandOn(Box::new(frame))
        }
        (LeaseIntake::Record(_), FrameLease::NoLease) | (LeaseIntake::HandOnAll, _) => {
            AfterLease::HandOn(Box::new(frame))
        }
    }
}

/// Start the control thread: it reads the parent's frames, takes their
/// run leases per `lease`, gives each `attempt_reply` frame to `replies`, and
/// hands each other frame to the serve loop, at most `bound` ahead. At EOF or a failed read it ends the process
/// through `exit` with the parent-gone code; at a bad frame with the
/// bad-frame code.
pub(super) fn start_control_thread(
    socket: UnixStream,
    mut reader: FrameReader,
    bound: usize,
    exit: ProcessExit,
    lease: LeaseIntake,
    replies: ReplyIntake,
) -> io::Result<mpsc::Receiver<ParentFrame>> {
    let (frames, receiver) = mpsc::channel(bound);
    thread::Builder::new()
        .name(CONTROL_THREAD_NAME.to_owned())
        .spawn(move || {
            let mut stream = &socket;
            loop {
                let raw = match read_frame(&mut stream, &mut reader) {
                    Ok(raw) => raw,
                    Err(ReadEnd::Eof | ReadEnd::Failed) => {
                        replies.end_link();
                        exit.end(PARENT_GONE_EXIT_CODE)
                    }
                    Err(ReadEnd::OverBound(over)) => {
                        tracing::error!(
                            error = %over,
                            "Parent sent a frame over the bounds: {over}",
                        );
                        exit.end(BAD_PARENT_FRAME_EXIT_CODE)
                    }
                };
                match decode_parent_frame(&raw.meta, raw.body) {
                    Ok(ParentFrame::AttemptReply(reply)) => match &replies {
                        ReplyIntake::To(relay) => relay.deliver(reply),
                        ReplyIntake::NotServed => {
                            tracing::error!(
                                "Parent sent an attempt reply to a child that makes no relayed call"
                            );
                            exit.end(BAD_PARENT_FRAME_EXIT_CODE)
                        }
                    },
                    Ok(frame) => match take_lease(&lease, frame, Instant::now()) {
                        AfterLease::Recorded => {}
                        AfterLease::HandOn(frame) => {
                            if frames.blocking_send(*frame).is_err() {
                                // The serve loop ended; the process is exiting.
                                return;
                            }
                        }
                    },
                    Err(refusal) => {
                        tracing::error!(error = %refusal, "Parent sent a bad frame: {refusal}");
                        exit.end(BAD_PARENT_FRAME_EXIT_CODE)
                    }
                }
            }
        })?;
    Ok(receiver)
}
