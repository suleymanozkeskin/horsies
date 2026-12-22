//! Result, input, attempt-history, output-chunk, and published-value read
//! answers for 0.9.0 task runs.

use uuid::Uuid;

use crate::broker::output_chunks::OutputChunkRow;
use crate::broker::published_values::TaskPublishedValue;
use crate::core::value_codec::CodecRoot;

use super::detail::{DecodedValue, LiveAttemptFacts, TaskRunAttemptEntry, TaskRunEndRecord};

/// Result of reading a task run's stored input bytes from its `horsies_task_runs`
/// partition leaf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskInputRead {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub codec_root: CodecRoot,
    pub input: DecodedValue,
}

/// Result of probing a task run's terminal end status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskEndRead {
    /// The run is open: an entry of `horsies_attempt_queue`, or the task run of
    /// an inline or a database step, which runs inside a wake-up.
    Pending {
        retention_class_id: i16,
        state: LiveAttemptFacts,
    },
    /// Run has a committed terminal end row in `horsies_task_run_ends`.
    Ended(Box<TaskRunEndRecord>),
}

/// Ordered attempt history for a task run. A drain release of an attempt
/// comes before the superseded, live, or final entry of that attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskAttemptsRead {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub attempts: Vec<TaskRunAttemptEntry>,
}

/// Output chunk page read for a task run attempt with retention-loss awareness.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOutputRead {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub chunks: Vec<OutputChunkRow>,
    pub has_more: bool,
    pub attempt_ended: bool,
}

/// One named published value read for a task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskPublishedValueRead {
    Found(TaskPublishedValue),
    NotPublishedYet,
}

/// All published values read for a task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskPublishedValuesRead {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub values: Vec<TaskPublishedValue>,
}
