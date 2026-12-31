//! What the code of an app declares: its queues, run limits, tasks, workflows,
//! schedules, retention classes and cluster settings. The check builds these
//! types and a worker registers them. They read no database and name no
//! database error.

mod app;
mod cluster;
mod deadline;
mod queue;
mod retention;
mod run_limit;
mod schedule;
mod stored_code;
mod task;
mod wait_edges;
mod workflow;

pub use app::{AppCodec, AppDefinitions};
pub use cluster::{
    ClusterCapDeclaration, ClusterSettingsDeclaration, StoredValueLimitDeclaration, SuspectedTasks,
    BATCHES_AT_ONCE_MAXIMUM, MAX_CLUSTER_WINDOW_DAYS, STORED_VALUE_MIN_BYTES,
};
pub(crate) use deadline::stored_length_micros;
pub use deadline::{
    EndHookDeadline, StoredDeadlineError, StoredLengthError, WorkflowRunDeadline,
    DEADLINE_LENGTH_MAXIMUM,
};
pub use queue::{QueueDeclaration, MAX_PRIORITY, MIN_PRIORITY};
pub use retention::{
    RetentionClassDeclaration, RetentionClassId, RetentionFamily, RetentionKind,
    RetentionPeriodOutOfRange, FIRST_ID_OF_LONG_PERIODS, RETENTION_LEAVES_PER_PERIOD,
    RETENTION_PERIOD_MAXIMUM,
};
pub use run_limit::{
    PlaceReuse, PlaceReuseStart, RunLimitBinding, RunLimitDeclaration, RunLimitScope,
    RunLimitWhenFull, RUN_LIMIT_MAXIMUM,
};
pub use schedule::{
    CodeScheduleDeclaration, CodeSchedules, ScheduleSetDeclaration, ScheduleTargetSpec,
};
pub use stored_code::UnknownStoredCode;
pub use task::{TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement};
pub use wait_edges::wait_edges_of;
pub use wait_edges::{WaitEdgeKind, WaitEdgeSpec, WaitTarget};
#[cfg(any(test, feature = "test-support"))]
pub use workflow::{test_durable_body, TEST_DURABLE_SEGMENT_STEPS};
pub use workflow::{
    HookTargetSpec, SegmentStepLimit, SegmentStepLimitOutOfRange, SignalDeclaration,
    WorkflowDeclaration, WorkflowForm, WorkflowVersionBody, WorkflowVersionDeclaration,
    MAX_SIGNAL_BUFFER_LIMIT, RESERVED_END_REQUEST_SIGNAL,
};
