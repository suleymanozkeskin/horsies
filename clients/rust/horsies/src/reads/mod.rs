//! Reads on the app, as the Python app offers them: the reads by task id,
//! the health reads, and the schema install of the app.
//!
//! In a worker child a read goes through the child's producer handle, as a
//! send does; anywhere else through the app's handle.

mod by_task_id;
mod health;

pub use by_task_id::StoredResult;
pub use health::{MinResponses, PingTarget, WorkerHistoryLimit};

/// How the schema install of the app ended (`Horsies::install_schema`).
pub use horsies_core::handle::SchemaInstall;

/// The values that the health reads return, and their failure.
pub use horsies_core::{
    BoundedTaskList, BudgetLoad, ClearableBootCause, DatabaseErrorCode, DatabaseOperationError,
    DatabaseOperationFailedCode, DatabasePing, DownSlot, DownSlots, ExecutionClassBudget,
    ExecutionClassBudgets, ExecutionClassCoverage, ExecutionClassReport, ExpiredTaskRow,
    PendingStream, SlotHealth, SnapshotProfile, StaleMinutes, StaleTaskRow, StaleThresholdRefusal,
    StreamCoverage, StreamCoverageState, StreamWait, WorkerExecutionClassLoad, WorkerPong,
    WorkerStateSnapshot, MAX_STALE_THRESHOLD_MINUTES, TASK_LIST_BOUND,
};
