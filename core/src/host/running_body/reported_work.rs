//! What a child reports of the work of a run: which run it is, what is left of
//! it, and the memory of the process.

use std::num::NonZeroU64;
use std::time::Duration;

use super::bounded_values::BoundedText;

/// A report of work left on a task loop names at most this many tasks.
pub const MAX_LEFTOVER_TASK_NAMES: usize = 10;
/// Each name in such a report has at most this many characters.
pub const MAX_LEFTOVER_NAME_CHARS: usize = 200;
/// The source line that a blocked loop ran.
pub const MAX_BLOCKED_WHERE_CHARS: usize = 500;

/// The name of one task left on a task loop.
pub type LeftoverName = BoundedText<MAX_LEFTOVER_NAME_CHARS>;

/// The source line that a blocked loop ran.
pub type BlockedWhere = BoundedText<MAX_BLOCKED_WHERE_CHARS>;

/// The number of one run in a shared child, from 1. Every frame about the
/// run carries it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DispatchNumber(NonZeroU64);

impl DispatchNumber {
    pub fn new(value: u64) -> Option<Self> {
        NonZeroU64::new(value).map(Self)
    }

    pub fn get(self) -> u64 {
        self.0.get()
    }
}

/// The resident set size of a child, in MiB: finite and not negative.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub struct RssMb(f64);

impl RssMb {
    pub fn new(value: f64) -> Option<Self> {
        match value.is_finite() && value >= 0.0 {
            true => Some(Self(value)),
            false => None,
        }
    }

    pub fn get(self) -> f64 {
        self.0
    }

    /// The RSS in bytes (`self.0 * 1_048_576.0`). Exact for every whole byte
    /// count up to 2^53 bytes (8 PiB) because `1_048_576` is a power of two.
    pub fn bytes(self) -> f64 {
        self.0 * 1_048_576.0
    }
}

/// What a child read as its resident set size. An unreadable size never
/// recycles a child.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum RssReading {
    Mb(RssMb),
    Unreadable,
}

impl RssReading {
    /// The `rss_mb` field: the size, or `null`.
    pub(crate) fn wire(self) -> Option<f64> {
        match self {
            Self::Mb(rss) => Some(rss.get()),
            Self::Unreadable => None,
        }
    }
}

/// The names of a report do not match its count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the report names {names} tasks; it must name {expected}")]
pub struct NameCountMismatch {
    pub names: usize,
    pub expected: usize,
}

/// The number of names a report of `count` tasks carries.
fn expected_names(count: u64) -> usize {
    match usize::try_from(count) {
        Ok(count) => count.min(MAX_LEFTOVER_TASK_NAMES),
        Err(_) => MAX_LEFTOVER_TASK_NAMES,
    }
}

/// At least one asyncio task that is not done is on a task loop: work that a
/// task started and did not await. `names` names `min(count, 10)` of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoopHoldsTasks {
    count: NonZeroU64,
    names: Vec<LeftoverName>,
}

impl LoopHoldsTasks {
    pub fn new(count: NonZeroU64, names: Vec<LeftoverName>) -> Result<Self, NameCountMismatch> {
        let expected = expected_names(count.get());
        match names.len() == expected {
            true => Ok(Self { count, names }),
            false => Err(NameCountMismatch {
                names: names.len(),
                expected,
            }),
        }
    }

    pub fn count(&self) -> NonZeroU64 {
        self.count
    }

    pub fn names(&self) -> &[LeftoverName] {
        &self.names
    }
}

/// Why a stuck report is not valid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum StuckWorkInvalid {
    #[error("a stuck report names no live task and no live executor item")]
    NothingAlive,
    #[error(transparent)]
    NameCount(NameCountMismatch),
}

/// The work of a run that did not stop after its cancel rounds: `tasks`
/// asyncio tasks and `executor_items` default-executor items, at least one
/// in all. `names` names `min(tasks, 10)` of the tasks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StuckWork {
    tasks: u64,
    executor_items: u64,
    names: Vec<LeftoverName>,
}

impl StuckWork {
    pub fn new(
        tasks: u64,
        executor_items: u64,
        names: Vec<LeftoverName>,
    ) -> Result<Self, StuckWorkInvalid> {
        let expected = expected_names(tasks);
        match ((tasks, executor_items), names.len() == expected) {
            ((0, 0), _) => Err(StuckWorkInvalid::NothingAlive),
            (_, false) => Err(StuckWorkInvalid::NameCount(NameCountMismatch {
                names: names.len(),
                expected,
            })),
            (_, true) => Ok(Self {
                tasks,
                executor_items,
                names,
            }),
        }
    }

    pub fn tasks(&self) -> u64 {
        self.tasks
    }

    pub fn executor_items(&self) -> u64 {
        self.executor_items
    }

    pub fn names(&self) -> &[LeftoverName] {
        &self.names
    }
}

/// After `second_cancel` or `leftover_cancel`, the wait before the stuck
/// report: two more cancel rounds 0.1 s apart and one interval (Python
/// `STUCK_REPORT_DELAY_S`, `EXTRA_CANCEL_ROUNDS`, `CANCEL_ROUND_INTERVAL_S`).
pub const STUCK_REPORT_DELAY: Duration = Duration::from_millis(300);
