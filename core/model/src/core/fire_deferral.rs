//! Why the scheduler deferred a fire time.

use std::fmt;

/// Why a fire time of a schedule waits. Nothing is lost: the schedule stays due at the
/// fire time, and a later tick fires it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FireDeferralCause {
    /// The day of the fire time is not over, and its id range is not open yet.
    IdRangeNotOpen,
    /// The day of the fire time is over and has no id range, and the worker could not
    /// make one: a statement failed, or the connection was lost.
    DayStorageNotMade,
    /// The day of the fire time is over and has no id range yet: another worker makes
    /// it at this moment.
    DayStorageMadeByAnotherWorker,
}

impl FireDeferralCause {
    /// Every cause.
    pub const ALL: [Self; 3] = [
        Self::IdRangeNotOpen,
        Self::DayStorageNotMade,
        Self::DayStorageMadeByAnotherWorker,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::IdRangeNotOpen => "ID_RANGE_NOT_OPEN",
            Self::DayStorageNotMade => "DAY_STORAGE_NOT_MADE",
            Self::DayStorageMadeByAnotherWorker => "DAY_STORAGE_MADE_BY_ANOTHER_WORKER",
        }
    }

    /// The cause in the words of a log line.
    pub const fn in_words(self) -> &'static str {
        match self {
            Self::IdRangeNotOpen => "its id range is not open yet",
            Self::DayStorageNotMade => "the storage of its day could not be made",
            Self::DayStorageMadeByAnotherWorker => {
                "another worker makes the storage of its day at this moment"
            }
        }
    }
}

impl fmt::Display for FireDeferralCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
