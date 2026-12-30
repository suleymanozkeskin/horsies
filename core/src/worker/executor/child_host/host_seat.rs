//! The word of a child to its worker about the start of a seat of the host.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::worker::executor::child_host::frame_writer::FrameWriter;
use crate::worker::executor::protocol::{AttemptOccupant, ChildFrame, HostSeatFrame};
use perennial_core_durable::host::running_body::host_seat::HostSeatReport;

/// Tells the worker through `writer` how the start of the seat of `occupant`
/// stands. Blocks the calling thread until the frame is queued.
pub(super) fn tell_the_worker(
    writer: &FrameWriter,
    occupant: AttemptOccupant,
    report: HostSeatReport,
) {
    writer.send_blocking(ChildFrame::HostSeat(HostSeatFrame { occupant, report }));
}
