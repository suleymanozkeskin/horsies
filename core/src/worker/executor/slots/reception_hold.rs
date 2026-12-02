//! The hold of a due backstop for the frames that a child is writing. Pure.
//!
//! The parent reads one frame at a time, and a child writes one frame at a
//! time. A frame without a returned value (a progress frame, `deadline_fired`,
//! `cancel_fired`, `second_cancel`, `run_stuck`) can wait in the writer of the
//! child behind one large result frame of another seat, and on the wire while
//! the parent reads that frame. A backstop that comes due in that time would
//! kill a child that works.
//!
//! A due backstop that would kill gets one hold per due time: the frame in
//! reception at the first check, then one gap. A later frame does not extend
//! the hold, so a stream of frames of other seats cannot keep a frozen run
//! alive. Every next check time of a hold is later than the time of the check
//! that set it, so the slot never checks in a loop.
//!
//! | # | Hold | What the channel shows | Next hold | Next check |
//! |---|---|---|---|---|
//! | H1 | `NotHeld` | `InFrame`, a byte within [`RECEPTION_STALL`] | `HeldForFrame` of the next frame | min(now + gap, last byte + stall) |
//! | H2 | `NotHeld` | `Idle`, and last frame end + gap after now | `HeldForGap` | last frame end + gap |
//! | H3 | `NotHeld` | anything else | none | today's step |
//! | H4 | `HeldForFrame` | frame not complete, a byte within the stall | unchanged | min(now + gap, last byte + stall) |
//! | H5 | `HeldForFrame` | frame not complete, no byte for the stall | none | today's step |
//! | H6 | `HeldForFrame` | frame complete | `HeldForGap` | now + gap |
//! | H7 | `HeldForGap` | now before `until` | unchanged | `until` |
//! | H8 | `HeldForGap` | now at or after `until` | none | today's step |
//!
//! H9 (a re-arm, a reported due step or a new backstop clears the hold) is
//! in [`super::seat_runs::Backstop`].

use std::time::Duration;

use tokio::time::Instant;

use super::seat_runs::SHARED_BACKSTOP_MARGIN;
use crate::worker::executor::protocol::END_PROGRESS_INTERVAL;
use crate::worker::executor::supervisor::{Reception, ReceptionState};

/// The time that the writer of a child needs, once a frame ends, to write the
/// control frames and the progress entries that it holds: they are small, and
/// the writer writes them before its next result frame.
pub const RECEPTION_GAP: Duration = END_PROGRESS_INTERVAL;
/// A frame whose bytes stop for this long is a stalled child.
pub const RECEPTION_STALL: Duration = SHARED_BACKSTOP_MARGIN;

/// Whether a due backstop waits for the frame of the child that is arriving.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceptionHold {
    NotHeld,
    /// The frame with this count (the count of complete frames, then one) was
    /// in reception at the first check.
    HeldForFrame {
        frame: u64,
        next_check: Instant,
    },
    /// The frame ended; the child gets one gap, up to `until`, to write the
    /// frames behind it.
    HeldForGap {
        until: Instant,
    },
}

/// What a check of a hold decides for a backstop that would kill.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldVerdict {
    /// Keep the backstop, with this hold; check again at its next check time.
    Hold(ReceptionHold),
    /// The hold is spent, or none applies: today's step of the backstop.
    Spent,
}

impl ReceptionHold {
    /// When the slot checks the backstop again: the next check time of a
    /// held backstop, else `due`, the due time of the backstop itself.
    pub fn check_time(self, due: Instant) -> Instant {
        match self {
            Self::NotHeld => due,
            Self::HeldForFrame { next_check, .. } => next_check,
            Self::HeldForGap { until } => until,
        }
    }
}

/// Whether the last byte of a frame in reception came less than
/// [`RECEPTION_STALL`] before `now` (H1, H4: a strict comparison, so the
/// next check time of a hold is always later than `now`).
fn byte_within_stall(last_byte_at: Instant, now: Instant) -> bool {
    now < last_byte_at + RECEPTION_STALL
}

/// The next check time of a hold on a frame in reception: one gap from
/// `now`, or the end of the stall, whichever comes first.
fn next_check_in_frame(last_byte_at: Instant, now: Instant) -> Instant {
    (now + RECEPTION_GAP).min(last_byte_at + RECEPTION_STALL)
}

/// Check the hold of a due backstop that would kill the child, against what
/// the channel shows at `now`.
pub fn hold_check(hold: ReceptionHold, reception: Reception, now: Instant) -> HoldVerdict {
    match (hold, reception.state) {
        (ReceptionHold::NotHeld, ReceptionState::InFrame { last_byte_at })
            if byte_within_stall(last_byte_at, now) =>
        {
            HoldVerdict::Hold(ReceptionHold::HeldForFrame {
                frame: reception.frames_done.saturating_add(1),
                next_check: next_check_in_frame(last_byte_at, now),
            })
        }
        (ReceptionHold::NotHeld, ReceptionState::Idle { last_frame_end })
            if last_frame_end + RECEPTION_GAP > now =>
        {
            HoldVerdict::Hold(ReceptionHold::HeldForGap {
                until: last_frame_end + RECEPTION_GAP,
            })
        }
        (ReceptionHold::NotHeld, ReceptionState::InFrame { .. } | ReceptionState::Idle { .. }) => {
            HoldVerdict::Spent
        }
        (ReceptionHold::HeldForFrame { frame, .. }, _) if reception.frames_done >= frame => {
            HoldVerdict::Hold(ReceptionHold::HeldForGap {
                until: now + RECEPTION_GAP,
            })
        }
        (ReceptionHold::HeldForFrame { frame, .. }, ReceptionState::InFrame { last_byte_at })
            if byte_within_stall(last_byte_at, now) =>
        {
            HoldVerdict::Hold(ReceptionHold::HeldForFrame {
                frame,
                next_check: next_check_in_frame(last_byte_at, now),
            })
        }
        // No byte for the stall (H5). An idle channel with the frame not
        // complete cannot happen: the reader counts a frame and ends its
        // reception in one step. It fails closed, as a stall does.
        (
            ReceptionHold::HeldForFrame { .. },
            ReceptionState::InFrame { .. } | ReceptionState::Idle { .. },
        ) => HoldVerdict::Spent,
        (ReceptionHold::HeldForGap { until }, _) if now < until => {
            HoldVerdict::Hold(ReceptionHold::HeldForGap { until })
        }
        (ReceptionHold::HeldForGap { .. }, _) => HoldVerdict::Spent,
    }
}
