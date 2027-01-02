//! The public attempts of a task run: the answer of `attempts`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::feed::event::TaskRunEndCause;
use crate::history::reads::detail::{DecodedValue, TaskAttemptEntryStatus, TaskRunAttemptEntry};
use crate::history::reads::TaskAttemptsRead;
use perennial_core_model::catalog::{AttemptEndedBy, BuiltInCode, ChildProcessExitKind, EndedBy};

/// One attempt of a task run. The stored entry also holds the claim
/// generation, the registry id of the error code and (in the read) the
/// retention class id: they are not facts of the public attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicTaskAttempt {
    pub attempt: i16,
    pub status: TaskAttemptEntryStatus,
    pub claims: i16,
    pub worker_id: Option<i32>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub began_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    pub retry_due_at: Option<DateTime<Utc>>,
    pub ended_by: Option<EndedBy>,
    /// The built-in code of the seat end of the attempt. A body that ended, and
    /// a stop that the body saw, have none.
    pub ended_how: Option<BuiltInCode>,
    pub exit_kind: Option<ChildProcessExitKind>,
    pub exit_value: Option<i32>,
    pub cause: TaskRunEndCause,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub error_data: Option<DecodedValue>,
}

/// The attempts of a task run, in attempt order: the answer of `attempts`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicTaskAttempts {
    pub task_run_id: Uuid,
    pub attempts: Vec<PublicTaskAttempt>,
}

impl From<&TaskRunAttemptEntry> for PublicTaskAttempt {
    fn from(entry: &TaskRunAttemptEntry) -> Self {
        Self {
            attempt: entry.attempt,
            status: entry.status,
            claims: entry.claims,
            worker_id: entry.worker_id,
            claimed_at: entry.claimed_at,
            began_at: entry.began_at,
            ended_at: entry.ended_at,
            retry_due_at: entry.retry_due_at,
            ended_by: entry.ended_by.map(AttemptEndedBy::ended_by),
            ended_how: entry
                .ended_how
                .and_then(perennial_core_model::catalog::SeatEndCode::attempt_built_in_code),
            exit_kind: entry.exit_kind,
            exit_value: entry.exit_value,
            cause: entry.cause.clone(),
            error_code: entry.error_code.clone(),
            error_message: entry.error_message.clone(),
            error_data: entry.error_data.clone(),
        }
    }
}

impl From<&TaskAttemptsRead> for PublicTaskAttempts {
    fn from(read: &TaskAttemptsRead) -> Self {
        Self {
            task_run_id: read.task_run_id,
            attempts: read.attempts.iter().map(PublicTaskAttempt::from).collect(),
        }
    }
}
