//! The tasks of an app.

use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{RetentionKind, RunLimitBinding, UnknownStoredCode};
use crate::core::task::ExecutionMode;

/// Kind of a registered task name (`perennial_task_names.kind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum TaskKind {
    Queued = 1,
    DatabaseStep = 2,
}

impl TaskKind {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    pub fn from_i16(code: i16) -> Result<Self, UnknownStoredCode> {
        match code {
            1 => Ok(Self::Queued),
            2 => Ok(Self::DatabaseStep),
            other => Err(UnknownStoredCode {
                column: "task kind",
                code: other,
            }),
        }
    }
}

/// Encoded task options paired with their 128-bit deduplication digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOptionsSpec {
    pub digest: Uuid,
    pub encoded: Vec<u8>,
}

impl TaskOptionsSpec {
    pub fn new(digest: Uuid, encoded: Vec<u8>) -> Self {
        Self { digest, encoded }
    }

    /// The stored options of the task options that a client declares: the
    /// boundary parser of a task's options. The text is the stored form that
    /// the worker reads (the retry policy, the timeout, the execution class,
    /// the cancel grace).
    ///
    /// Errors: every refusal of the declaration, in the order of
    /// [`crate::core::task::declared_options::check_declared_options`]. Pure.
    pub fn of_declared(
        declared: crate::core::task::declared_options::DeclaredTaskOptions,
    ) -> Result<Self, Vec<crate::core::task::declared_options::DeclaredOptionRefusal>> {
        let options = crate::core::task::declared_options::check_declared_options(declared)?;
        Ok(Self::from_encoded(
            options.stored_options_text().into_bytes(),
        ))
    }

    /// The stored options of the options that a client declares for a
    /// database step task: no execution class and no cancel grace.
    ///
    /// Errors: every refusal of the declaration, in the order of
    /// [`crate::core::task::declared_options::check_declared_database_step_options`].
    /// Pure.
    pub fn of_declared_database_step(
        declared: &crate::core::task::declared_options::DeclaredDatabaseStepOptions,
    ) -> Result<Self, Vec<crate::core::task::declared_options::DeclaredOptionRefusal>> {
        let options =
            crate::core::task::declared_options::check_declared_database_step_options(declared)?;
        Ok(Self::from_encoded(
            options.stored_options_text().into_bytes(),
        ))
    }

    /// Derives a deterministic 128-bit digest from the encoded option bytes.
    pub fn from_encoded(encoded: Vec<u8>) -> Self {
        let hash = Sha256::digest(&encoded);
        let mut bytes = [0_u8; 16];
        bytes.copy_from_slice(&hash[..16]);
        Self {
            digest: Uuid::from_bytes(bytes),
            encoded,
        }
    }
}

/// Where a task runs and what it carries, by its kind. A queued task has a
/// queue and an execution mode and may be bound to a run limit; a database
/// step task has none of them, so the states of a queued task with no queue
/// and of a database step task with a queue, a mode or a run limit cannot be
/// written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskPlacement {
    /// A task that a worker claims from a queue (`TaskKind::Queued`).
    Queued {
        queue_name: String,
        execution_mode: ExecutionMode,
        run_limit: Option<RunLimitBinding>,
        /// The task's resolved retention (its own value, or the app's
        /// `default_retention` as checked), or `None` when not set.
        retention: Option<RetentionKind>,
    },
    /// A task that runs inside the transaction of its workflow's wake-up
    /// (`TaskKind::DatabaseStep`).
    DatabaseStep,
}

/// Task declaration for `perennial_task_names`, `perennial_task_options`,
/// `perennial_claim_routes`, and `perennial_value_names`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskDeclaration {
    pub name: String,
    pub placement: TaskPlacement,
    pub options: TaskOptionsSpec,
    pub published_value_names: Vec<String>,
}

impl TaskDeclaration {
    /// The kind of the task, as `perennial_task_names.kind` stores it.
    pub const fn kind(&self) -> TaskKind {
        match self.placement {
            TaskPlacement::Queued { .. } => TaskKind::Queued,
            TaskPlacement::DatabaseStep => TaskKind::DatabaseStep,
        }
    }

    /// The queue of a queued task; none for a database step task.
    pub fn queue_name(&self) -> Option<&str> {
        match &self.placement {
            TaskPlacement::Queued { queue_name, .. } => Some(queue_name),
            TaskPlacement::DatabaseStep => None,
        }
    }

    /// The execution mode of a queued task; none for a database step task.
    pub const fn execution_mode(&self) -> Option<ExecutionMode> {
        match &self.placement {
            TaskPlacement::Queued { execution_mode, .. } => Some(*execution_mode),
            TaskPlacement::DatabaseStep => None,
        }
    }

    /// The run limit binding of a queued task; none for a task with no
    /// limit and for a database step task.
    pub const fn run_limit(&self) -> Option<&RunLimitBinding> {
        match &self.placement {
            TaskPlacement::Queued { run_limit, .. } => run_limit.as_ref(),
            TaskPlacement::DatabaseStep => None,
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl TaskDeclaration {
    /// Sets the run limit of a queued task. Panics for a database step task,
    /// which has none: a test that asks for it has a bug.
    pub(crate) fn set_run_limit(&mut self, binding: Option<RunLimitBinding>) {
        match &mut self.placement {
            TaskPlacement::Queued { run_limit, .. } => *run_limit = binding,
            TaskPlacement::DatabaseStep => panic!("a database step task has no run limit"),
        }
    }

    /// Sets the queue of a queued task. Panics for a database step task.
    pub(crate) fn set_queue_name(&mut self, queue: &str) {
        match &mut self.placement {
            TaskPlacement::Queued { queue_name, .. } => *queue_name = queue.to_owned(),
            TaskPlacement::DatabaseStep => panic!("a database step task has no queue"),
        }
    }

    /// Sets the execution mode of a queued task. Panics for a database step
    /// task.
    pub(crate) fn set_execution_mode(&mut self, mode: ExecutionMode) {
        match &mut self.placement {
            TaskPlacement::Queued { execution_mode, .. } => *execution_mode = mode,
            TaskPlacement::DatabaseStep => panic!("a database step task has no execution mode"),
        }
    }
}
