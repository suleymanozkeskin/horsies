use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

use crate::core::{Execution, ExecutionClass, ResultSlot, TaskInfo, TaskStatus};

use crate::broker::error::BrokerError;
use crate::broker::result_types::StoredEnvelopeText;
use crate::catalog::{AttemptEndedBy, ChildProcessExitKind, RunEndKind, SeatEndCode};

/// Row of `horsies_task_run_ends` matching the 0.9.0 baseline schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunEndRow {
    pub task_run_id: Uuid,
    pub xact_id: i64,
    pub ended_at: DateTime<Utc>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub began_at: Option<DateTime<Utc>>,
    pub claim_generation: Option<i64>,
    pub worker_id: Option<i32>,
    pub error_code_id: Option<i32>,
    pub exit_value: Option<i32>,
    pub task_name_id: i32,
    pub final_attempt: Option<i16>,
    pub claims: Option<i16>,
    pub ended_how: Option<SeatEndCode>,
    pub exit_kind: Option<ChildProcessExitKind>,
    pub outcome: RunEndKind,
    pub ended_by: AttemptEndedBy,
    pub retention_class_id: i16,
    pub origin: i16,
    pub error_message: Option<String>,
    pub result: Option<Vec<u8>>,
    pub error_data: Option<Vec<u8>>,
}

/// Row of `horsies_task_run_superseded_attempts` matching the 0.9.0 baseline schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupersededAttemptRow {
    pub task_run_id: Uuid,
    pub claimed_at: DateTime<Utc>,
    pub began_at: DateTime<Utc>,
    pub ended_at: DateTime<Utc>,
    pub retry_due_at: DateTime<Utc>,
    pub claim_generation: i64,
    pub worker_id: i32,
    pub error_code_id: i32,
    pub exit_value: Option<i32>,
    pub attempt: i16,
    pub claims: i16,
    pub ended_how: SeatEndCode,
    pub exit_kind: Option<ChildProcessExitKind>,
    pub ended_by: AttemptEndedBy,
    pub retention_class_id: i16,
    pub error_message: Option<String>,
    pub error_data: Option<Vec<u8>>,
}

/// Columns fetched for task info.
#[derive(Debug)]
pub struct TaskInfoRow {
    pub id: Uuid,
    pub task_name: String,
    pub status: String,
    pub queue_name: String,
    pub priority: i32,
    pub retry_count: i32,
    pub max_retries: i32,
    pub next_retry_at: Option<DateTime<Utc>>,
    pub sent_at: Option<DateTime<Utc>>,
    pub enqueued_at: DateTime<Utc>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub failed_at: Option<DateTime<Utc>>,
    pub worker_hostname: Option<String>,
    pub worker_pid: Option<i32>,
    pub worker_process_name: Option<String>,
    pub error_code: Option<String>,
    pub failed_reason: Option<String>,
    /// The live row's `execution` column.
    pub execution: String,
}

impl TaskInfoRow {
    /// Convert into the core `TaskInfo` type.
    ///
    /// The task is live, so its info reports the stored execution class. A
    /// stored class outside the three class names is refused with
    /// `BrokerError::InvalidExecutionClass`; the column's CHECK holds the
    /// domain, so that refusal means the row was written past it. The live
    /// table stores no result (`0001_tables.sql`): the result of a terminal
    /// task is in its history row, so a read that asked for the result gets
    /// `ResultSlot::NotStored`, and a read that did not gets
    /// `ResultSlot::NotRequested`.
    pub fn into_task_info(
        self,
        include_result: bool,
    ) -> Result<TaskInfo<StoredEnvelopeText>, BrokerError> {
        let status = parse_task_status(&self.status)?;
        let execution = Execution::from_stored(&self.execution)
            .ok_or_else(|| BrokerError::InvalidExecutionClass(self.execution.clone()))?;
        Ok(TaskInfo {
            task_id: self.id,
            task_name: self.task_name,
            status,
            // Column horsies_tasks.queue_name.
            queue: self.queue_name,
            priority: self.priority,
            retry_count: self.retry_count as u32,
            max_retries: self.max_retries as u32,
            next_retry_at: self.next_retry_at,
            sent_at: self.sent_at,
            // Column horsies_tasks.enqueued_at: the time the row became due.
            due_at: self.enqueued_at,
            claimed_at: self.claimed_at,
            started_at: self.started_at,
            completed_at: self.completed_at,
            failed_at: self.failed_at,
            worker_hostname: self.worker_hostname,
            worker_pid: self.worker_pid.map(|p| p as u32),
            worker_process_name: self.worker_process_name,
            error_code: self.error_code,
            failed_reason: self.failed_reason,
            result: match include_result {
                true => ResultSlot::NotStored,
                false => ResultSlot::NotRequested,
            },
            attempts: None,
            execution: ExecutionClass::Live(execution),
        })
    }
}

/// Parse a status string from the database into `TaskStatus`.
pub fn parse_task_status(s: &str) -> Result<TaskStatus, BrokerError> {
    match s {
        "PENDING" => Ok(TaskStatus::Pending),
        "CLAIMED" => Ok(TaskStatus::Claimed),
        "RUNNING" => Ok(TaskStatus::Running),
        "COMPLETED" => Ok(TaskStatus::Completed),
        "FAILED" => Ok(TaskStatus::Failed),
        "CANCELLED" => Ok(TaskStatus::Cancelled),
        "EXPIRED" => Ok(TaskStatus::Expired),
        _ => Err(BrokerError::InvalidStatus(s.to_owned())),
    }
}

// ---------------------------------------------------------------------------
// Task attempt row types
// ---------------------------------------------------------------------------

/// Row returned by SELECT_TASK_ATTEMPTS_SQL.
#[derive(Debug, Clone, Serialize)]
pub struct TaskAttemptRow {
    pub task_id: Uuid,
    pub attempt: i32,
    pub outcome: String,
    pub will_retry: bool,
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub failed_reason: Option<String>,
    pub worker_id: Option<String>,
    pub worker_hostname: Option<String>,
    pub worker_pid: Option<i32>,
    pub worker_process_name: Option<String>,
}

// ---------------------------------------------------------------------------
// Monitoring / observability row types
// ---------------------------------------------------------------------------

/// Row returned by the stale-tasks monitoring query.
///
/// Represents a RUNNING task whose worker has not sent a heartbeat within
/// the configured threshold, indicating the worker may have crashed.
/// `started_at` is set: the query selects only rows that started before the
/// threshold. `last_heartbeat_at` is the latest runner beat sent at or after
/// `started_at`, and `None` for a task with no such beat: the start writes
/// no beat, and a beat of an earlier attempt does not count.
#[derive(Debug, Clone, Serialize)]
pub struct StaleTaskRow {
    pub task_id: Uuid,
    pub task_name: String,
    pub worker_hostname: Option<String>,
    pub worker_pid: Option<i32>,
    pub worker_process_name: Option<String>,
    pub started_at: DateTime<Utc>,
    pub last_heartbeat_at: Option<DateTime<Utc>>,
}

/// Row returned by the expired-tasks monitoring query.
///
/// Represents a PENDING task whose `good_until` deadline has passed,
/// meaning it will never be claimed by a worker.
#[derive(Debug, Clone, Serialize)]
pub struct ExpiredTaskRow {
    pub task_id: Uuid,
    pub task_name: String,
    pub queue: String,
    pub priority: i32,
    pub sent_at: DateTime<Utc>,
    pub enqueued_at: DateTime<Utc>,
    pub good_until: DateTime<Utc>,
    /// How long ago `good_until` passed, on the database clock, exact to the
    /// microsecond.
    pub expired_for: std::time::Duration,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_all_status_variants() {
        assert_eq!(parse_task_status("PENDING").unwrap(), TaskStatus::Pending);
        assert_eq!(parse_task_status("CLAIMED").unwrap(), TaskStatus::Claimed);
        assert_eq!(parse_task_status("RUNNING").unwrap(), TaskStatus::Running);
        assert_eq!(
            parse_task_status("COMPLETED").unwrap(),
            TaskStatus::Completed
        );
        assert_eq!(parse_task_status("FAILED").unwrap(), TaskStatus::Failed);
        assert_eq!(
            parse_task_status("CANCELLED").unwrap(),
            TaskStatus::Cancelled
        );
        assert_eq!(parse_task_status("EXPIRED").unwrap(), TaskStatus::Expired);
    }

    #[test]
    fn parse_invalid_status() {
        assert!(parse_task_status("UNKNOWN").is_err());
        assert!(parse_task_status("pending").is_err());
        assert!(parse_task_status("").is_err());
    }

    fn task_info_row(execution: &str) -> TaskInfoRow {
        TaskInfoRow {
            id: Uuid::nil(),
            task_name: "row_task".to_owned(),
            status: "PENDING".to_owned(),
            queue_name: "default".to_owned(),
            priority: 100,
            retry_count: 0,
            max_retries: 0,
            next_retry_at: None,
            sent_at: None,
            enqueued_at: Utc::now(),
            claimed_at: None,
            started_at: None,
            completed_at: None,
            failed_at: None,
            worker_hostname: None,
            worker_pid: None,
            worker_process_name: None,
            error_code: None,
            failed_reason: None,
            execution: execution.to_owned(),
        }
    }

    #[test]
    fn live_task_info_reports_the_stored_execution_class() {
        for (stored, execution) in [
            ("ISOLATED", Execution::Isolated),
            ("SHARED_ASYNC", Execution::SharedAsync),
            ("SHARED_THREAD", Execution::SharedThread),
        ] {
            let info = task_info_row(stored).into_task_info(false).unwrap();
            assert_eq!(info.execution, ExecutionClass::Live(execution));
        }
    }

    #[test]
    fn live_task_info_without_the_result_flag_is_not_requested() {
        let info = task_info_row("ISOLATED").into_task_info(false).unwrap();
        assert_eq!(info.result, ResultSlot::NotRequested);
    }

    #[test]
    fn live_task_info_with_the_result_flag_is_not_stored() {
        let info = task_info_row("ISOLATED").into_task_info(true).unwrap();
        assert_eq!(info.result, ResultSlot::NotStored);
    }

    #[test]
    fn live_task_info_refuses_an_unknown_execution_class() {
        let refused = task_info_row("PARALLEL").into_task_info(false).unwrap_err();
        assert!(
            matches!(&refused, BrokerError::InvalidExecutionClass(value) if value == "PARALLEL"),
            "{refused:?}"
        );
    }
}
