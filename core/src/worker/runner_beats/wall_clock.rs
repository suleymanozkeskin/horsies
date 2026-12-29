//! A jump of the wall clock against the monotonic clock.
//!
//! A machine that stood still can wake with a monotonic clock that did not
//! count the pause: a virtual machine that its host paused. The system sets the
//! wall clock right some time later, and that jump is then the only sign of the
//! pause. The watchdog asks for a beat at such a jump, so a worker that was
//! declared dead in the pause learns it at once and not at its next beat.
//!
//! A jump says nothing certain about a pause, because an operator can set the
//! clock too. So it counts for no silence of the worker and stops nothing: the
//! answer of the beat decides.

use std::time::{Duration, Instant, SystemTime};

/// The two clocks, read together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WallReading {
    pub(crate) monotonic: Instant,
    pub(crate) wall: SystemTime,
}

impl WallReading {
    /// The clocks of the system now.
    fn of_the_system() -> Self {
        Self {
            monotonic: Instant::now(),
            wall: SystemTime::now(),
        }
    }
}

/// What the wall clock did between two readings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WallClockSeen {
    /// It ran beside the monotonic clock, or it was set back.
    NoJumpAhead,
    /// It ran `gap` further than the monotonic clock.
    JumpedAhead { gap: Duration },
}

/// Compares two readings. A jump ahead has a gap of `gap_floor` or more. Pure.
fn wall_clock_seen(
    previous: WallReading,
    current: WallReading,
    gap_floor: Duration,
) -> WallClockSeen {
    let monotonic = current
        .monotonic
        .saturating_duration_since(previous.monotonic);
    // A wall clock that was set back has no time since the earlier reading.
    let wall = current
        .wall
        .duration_since(previous.wall)
        .unwrap_or(Duration::ZERO);
    let gap = wall.saturating_sub(monotonic);
    match !gap.is_zero() && gap >= gap_floor {
        true => WallClockSeen::JumpedAhead { gap },
        false => WallClockSeen::NoJumpAhead,
    }
}

/// The watch of the wall clock, one reading for each tick of the watchdog.
pub(crate) struct WallClockWatch {
    read: Box<dyn FnMut() -> WallReading + Send>,
    last: WallReading,
    gap_floor: Duration,
}

impl WallClockWatch {
    /// A watch of the clocks of the system.
    pub(crate) fn system(gap_floor: Duration) -> Self {
        Self::of_reader(Box::new(WallReading::of_the_system), gap_floor)
    }

    /// A watch of the clocks that `read` gives.
    pub(crate) fn of_reader(
        mut read: Box<dyn FnMut() -> WallReading + Send>,
        gap_floor: Duration,
    ) -> Self {
        let last = read();
        Self {
            read,
            last,
            gap_floor,
        }
    }

    /// Reads the clocks and compares them with the reading before.
    pub(crate) fn tick(&mut self) -> WallClockSeen {
        let current = (self.read)();
        let seen = wall_clock_seen(self.last, current, self.gap_floor);
        self.last = current;
        seen
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FLOOR: Duration = Duration::from_millis(100);
    const TICK: Duration = Duration::from_millis(100);

    fn seen_after(wall_moves: impl Fn(SystemTime) -> SystemTime) -> WallClockSeen {
        let first = WallReading::of_the_system();
        let next = WallReading {
            monotonic: first.monotonic + TICK,
            wall: wall_moves(first.wall),
        };
        wall_clock_seen(first, next, FLOOR)
    }

    #[test]
    fn a_wall_clock_that_ran_ahead_of_the_monotonic_clock_jumped() {
        let pause = Duration::from_secs(300);
        assert_eq!(
            seen_after(|wall| wall + TICK + pause),
            WallClockSeen::JumpedAhead { gap: pause }
        );
    }

    #[test]
    fn a_wall_clock_beside_the_monotonic_clock_or_set_back_did_not_jump() {
        assert_eq!(seen_after(|wall| wall + TICK), WallClockSeen::NoJumpAhead);
        assert_eq!(
            seen_after(|wall| wall + TICK + FLOOR / 2),
            WallClockSeen::NoJumpAhead
        );
        assert_eq!(
            seen_after(|wall| wall - Duration::from_secs(60)),
            WallClockSeen::NoJumpAhead
        );
    }

    #[test]
    fn a_jump_is_seen_at_one_tick_only() {
        let first = WallReading::of_the_system();
        let mut reads = 0_u32;
        let mut watch = WallClockWatch::of_reader(
            Box::new(move || {
                reads += 1;
                let jump = if reads >= 3 {
                    Duration::from_secs(9)
                } else {
                    Duration::ZERO
                };
                WallReading {
                    monotonic: first.monotonic + TICK * reads,
                    wall: first.wall + TICK * reads + jump,
                }
            }),
            FLOOR,
        );
        let ticks = [watch.tick(), watch.tick(), watch.tick()];
        let jumped = WallClockSeen::JumpedAhead {
            gap: Duration::from_secs(9),
        };
        assert_eq!(
            ticks,
            [
                WallClockSeen::NoJumpAhead,
                jumped,
                WallClockSeen::NoJumpAhead
            ]
        );
    }
}
