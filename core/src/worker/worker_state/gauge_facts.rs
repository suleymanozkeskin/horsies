//! Pure gauge and summary derivations from typed worker state snapshots and
//! child process facts.

use super::{ChildMode, ChildProcessFact, ChildState, WorkerStateRow, WorkerStateSnapshot};
use crate::worker::executor::protocol::ProcessId;

/// Counts partitioned by the three execution modes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClassCounts {
    pub isolated: u32,
    pub shared_async: u32,
    pub shared_thread: u32,
}

impl ClassCounts {
    /// Returns the count for `mode`.
    pub const fn of(&self, mode: ChildMode) -> u32 {
        match mode {
            ChildMode::Isolated => self.isolated,
            ChildMode::SharedAsync => self.shared_async,
            ChildMode::SharedThread => self.shared_thread,
        }
    }

    /// Returns counts with `count` added to `mode` (saturating at `u32::MAX`).
    pub const fn plus(self, mode: ChildMode, count: u32) -> Self {
        match mode {
            ChildMode::Isolated => Self {
                isolated: self.isolated.saturating_add(count),
                ..self
            },
            ChildMode::SharedAsync => Self {
                shared_async: self.shared_async.saturating_add(count),
                ..self
            },
            ChildMode::SharedThread => Self {
                shared_thread: self.shared_thread.saturating_add(count),
                ..self
            },
        }
    }

    /// Total across all three execution modes.
    pub const fn total(self) -> u32 {
        self.isolated
            .saturating_add(self.shared_async)
            .saturating_add(self.shared_thread)
    }
}

/// Counts of child processes by lifecycle state (solo-at-once model).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChildStateCounts {
    pub serving: u32,
    pub draining: u32,
    pub killed: u32,
}

/// Resident memory of the worker parent process at one snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParentRss {
    /// Resident set size in bytes.
    Bytes(u64),
    /// The process table returned no reading for the worker process.
    Unreadable,
}

/// A child process whose RSS reading was unreadable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnreadableChild {
    pub slot: usize,
    pub mode: ChildMode,
    pub pid: ProcessId,
}

/// One child process RSS observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildRssReading {
    pub slot: usize,
    pub mode: ChildMode,
    pub pid: ProcessId,
    /// Resident memory in bytes, or `None` when unreadable.
    pub rss_bytes: Option<u64>,
}

/// Aggregated resident memory of all child processes at one snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChildrenRss {
    /// One or more child processes reported readable RSS values.
    Summed {
        bytes: u64,
        unreadable: Vec<UnreadableChild>,
    },
    /// No child process reported a readable RSS value.
    NoReadableChild { unreadable: Vec<UnreadableChild> },
}

impl ChildrenRss {
    /// Sum of readable child RSS bytes, or `None` when no child was readable.
    pub fn total_bytes(&self) -> Option<i64> {
        match self {
            Self::Summed { bytes, .. } => i64::try_from(*bytes).ok(),
            Self::NoReadableChild { .. } => None,
        }
    }

    /// Children whose last RSS reading was unreadable, in input order.
    pub fn unreadable(&self) -> &[UnreadableChild] {
        match self {
            Self::Summed { unreadable, .. } | Self::NoReadableChild { unreadable } => unreadable,
        }
    }
}

/// Aggregates child RSS readings without counting unreadable readings as 0.
pub fn children_rss_of(readings: &[ChildRssReading]) -> ChildrenRss {
    let mut unreadable = Vec::new();
    let mut summed_bytes: u64 = 0;
    let mut readable_count: usize = 0;

    for reading in readings {
        match reading.rss_bytes {
            Some(bytes) => {
                summed_bytes = summed_bytes.saturating_add(bytes);
                readable_count += 1;
            }
            None => unreadable.push(UnreadableChild {
                slot: reading.slot,
                mode: reading.mode,
                pid: reading.pid,
            }),
        }
    }

    if readable_count == 0 {
        ChildrenRss::NoReadableChild { unreadable }
    } else {
        ChildrenRss::Summed {
            bytes: summed_bytes,
            unreadable,
        }
    }
}

/// Declared seat counts of a worker snapshot by execution mode.
pub fn seats_of_snapshot(snapshot: &WorkerStateSnapshot) -> ClassCounts {
    ClassCounts {
        isolated: u32::try_from(snapshot.seats_isolated).unwrap_or(0),
        shared_async: u32::try_from(snapshot.seats_shared_async).unwrap_or(0),
        shared_thread: u32::try_from(snapshot.seats_shared_thread).unwrap_or(0),
    }
}

/// Declared seat counts of a decoded worker snapshot row by execution mode.
pub fn seats_of_row(row: &WorkerStateRow) -> ClassCounts {
    ClassCounts {
        isolated: u32::try_from(row.seats_isolated).unwrap_or(0),
        shared_async: u32::try_from(row.seats_shared_async).unwrap_or(0),
        shared_thread: u32::try_from(row.seats_shared_thread).unwrap_or(0),
    }
}

/// Active seat occupant counts summed across child process facts by mode.
pub fn occupants_by_mode(children: &[ChildProcessFact]) -> ClassCounts {
    children.iter().fold(ClassCounts::default(), |acc, child| {
        let count = u32::try_from(child.occupants).unwrap_or(0);
        acc.plus(child.mode, count)
    })
}

/// Stuck seat occupant counts summed across child process facts by mode.
pub fn stuck_by_mode(children: &[ChildProcessFact]) -> ClassCounts {
    children.iter().fold(ClassCounts::default(), |acc, child| {
        let count = u32::try_from(child.stuck).unwrap_or(0);
        acc.plus(child.mode, count)
    })
}

/// Child process counts grouped by lifecycle state (`Serving`, `Draining`, `Killed`).
pub fn child_counts_by_state(children: &[ChildProcessFact]) -> ChildStateCounts {
    let mut counts = ChildStateCounts::default();
    for child in children {
        match child.state {
            ChildState::Serving => counts.serving = counts.serving.saturating_add(1),
            ChildState::Draining => counts.draining = counts.draining.saturating_add(1),
            ChildState::Killed => counts.killed = counts.killed.saturating_add(1),
        }
    }
    counts
}

#[cfg(test)]
mod tests {
    use super::*;

    fn child_rss(
        slot: usize,
        mode: ChildMode,
        pid: u32,
        rss_bytes: Option<u64>,
    ) -> ChildRssReading {
        ChildRssReading {
            slot,
            mode,
            pid: ProcessId::new(pid).unwrap(),
            rss_bytes,
        }
    }

    #[test]
    fn children_rss_sums_readable_and_tracks_unreadable() {
        let readings = [
            child_rss(0, ChildMode::Isolated, 101, Some(100_000_000)),
            child_rss(1, ChildMode::SharedAsync, 102, None),
            child_rss(2, ChildMode::SharedThread, 103, Some(50_000_000)),
        ];

        let summary = children_rss_of(&readings);
        assert_eq!(summary.total_bytes(), Some(150_000_000));
        assert_eq!(
            summary.unreadable(),
            &[UnreadableChild {
                slot: 1,
                mode: ChildMode::SharedAsync,
                pid: ProcessId::new(102).unwrap(),
            }]
        );
    }

    #[test]
    fn no_readable_children_yields_none_total() {
        let readings = [child_rss(0, ChildMode::Isolated, 101, None)];
        let summary = children_rss_of(&readings);
        assert_eq!(summary.total_bytes(), None);
        assert_eq!(summary.unreadable().len(), 1);
        assert_eq!(children_rss_of(&[]).total_bytes(), None);
    }

    #[test]
    fn occupants_stuck_and_states_aggregate_by_mode_and_state() {
        let children = [
            ChildProcessFact {
                pid: 1001,
                mode: ChildMode::Isolated,
                state: ChildState::Serving,
                occupants: 1,
                stuck: 0,
            },
            ChildProcessFact {
                pid: 1002,
                mode: ChildMode::SharedAsync,
                state: ChildState::Draining,
                occupants: 12,
                stuck: 2,
            },
            ChildProcessFact {
                pid: 1003,
                mode: ChildMode::SharedThread,
                state: ChildState::Killed,
                occupants: 4,
                stuck: 4,
            },
        ];

        assert_eq!(
            occupants_by_mode(&children),
            ClassCounts {
                isolated: 1,
                shared_async: 12,
                shared_thread: 4,
            }
        );
        assert_eq!(
            stuck_by_mode(&children),
            ClassCounts {
                isolated: 0,
                shared_async: 2,
                shared_thread: 4,
            }
        );
        assert_eq!(
            child_counts_by_state(&children),
            ChildStateCounts {
                serving: 1,
                draining: 1,
                killed: 1,
            }
        );
    }
}
