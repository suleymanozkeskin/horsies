//! The word of a child to its worker about the start of a seat of the host.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub(crate) use crate::host::running_body::host_seat::run_on_host_seat;
pub(super) use crate::host::running_body::host_seat::{
    take_host_seat, HostSeatStage, TakenHostSeat,
};
use crate::worker::executor::child_host::link::FrameWriter;
use crate::worker::executor::protocol::{
    AttemptOccupant, ChildFrame, HostSeatFrame, HostSeatReport,
};

/// Tells the worker through `writer` how the start of the seat of `occupant`
/// stands. Blocks the calling thread until the frame is queued.
pub(super) fn tell_the_worker(
    writer: &FrameWriter,
    occupant: AttemptOccupant,
    report: HostSeatReport,
) {
    writer.send_blocking(ChildFrame::HostSeat(HostSeatFrame { occupant, report }));
}
