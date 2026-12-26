//! 0.9.0 task read models, monotonic retention-loss absence classification,
//! and keyset pagination types.

pub mod detail;
pub mod pages;
pub mod result;

#[cfg(test)]
mod tests;

pub(crate) use detail::absence_of_ranges;
pub use detail::{
    classify_covering_ranges, DecodedValue, LiveAttemptFacts, RangeAbsenceObservation,
    TaskAbsenceReason, TaskAttemptEntryStatus, TaskReadOutcome, TaskRunAttemptEntry, TaskRunDetail,
    TaskRunEndRecord, TaskRunLifecycleState, TaskRunRecord,
};
pub use detail::{RunKeyText, RunQueue, RunQueueShapeError};
pub use pages::{
    validate_page_size, PageRequestError, TaskListCursor, TaskListEntry, TaskListPage,
    TaskListPageRequest,
};
pub use result::{
    TaskAttemptsRead, TaskEndRead, TaskInputRead, TaskOutputRead, TaskPublishedValueRead,
};
