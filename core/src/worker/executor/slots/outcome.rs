//! The hand-off from an [`AttemptEnd`] to the 0.9.0 attempt-end and
//! claim-release writers.
//!
//! Each end produced by an isolated or shared slot maps to either:
//! - `horsies_release_attempt` for [`AttemptEnd::NotDispatched`];
//! - `horsies_end_task_run` for [`AttemptEnd::Result`],
//!   [`AttemptEnd::WorkerFailure`], [`AttemptEnd::TimedOut`],
//!   [`AttemptEnd::KilledForLoop`], and [`AttemptEnd::Crashed`];
//! - no database write for [`AttemptEnd::EndUnknown`],
//!   [`AttemptEnd::Cancelled`], and [`AttemptEnd::ClaimLost`].
//!
//! All terminal and retry writes go exclusively through
//! `horsies_end_task_run`; this module never inserts into
//! `horsies_task_run_ends` or `horsies_task_run_superseded_attempts` directly.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};

use super::dispatch::{
    AttemptEnd, ClaimedTask, LoopKillCode, NotRunCause, RetryPlacement, Settlement, TerminalState,
    WrittenEnd,
};
use crate::broker::claims::{release_attempt, ReleaseAttemptOutcome};
use crate::broker::core_rows::{checkout_batch, column, one_row, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::pools::OpenPools;
use crate::catalog::BuiltInCode;
use crate::core::config::payload::{enforce_payload_policy, PayloadKind, PayloadPolicy};
use crate::core::task::result::{read_task_result_text, TaskResultText};
use crate::db::{CorePool, ParameterType, TypedStatement};
use crate::worker::retry::{admit_retry, RetryAdmission};

/// Fallback text when a child reports a worker failure without detail.
const WORKER_FAILURE_FALLBACK: &str = "Worker failure";

/// Sends of a `TASK_TIMEOUT` write before crash-recovery fallback takes over.
pub const TIMEOUT_WRITE_SENDS: NonZeroU32 = match NonZeroU32::new(4) {
    Some(sends) => sends,
    None => panic!("4 is not zero"),
};

/// Prefix stored on a retried crash-recovery write.
pub const CRASH_RECOVERY_RETRY_PREFIX: &str = "Retry after future-stage finalize error: ";

/// Sends of an unstarted claim release, the first included.
pub const RELEASE_SENDS: u32 = 3;

/// `ended_by` code for a worker-reported end (`horsies_task_run_ends.ended_by = 1`).
const ENDED_BY_WORKER: i16 = 1;
/// `outcome` code for completed (`horsies_task_run_ends.outcome = 1`).
const OUTCOME_COMPLETED: i16 = 1;
/// `outcome` code for failed (`horsies_task_run_ends.outcome = 2`).
const OUTCOME_FAILED: i16 = 2;

/// `ended_how` code for an attempt whose body returned a value or task error.
const ENDED_HOW_RETURNED: i16 = 19;
/// `ended_how` code for a task that hit its time limit.
const ENDED_HOW_TIMEOUT: i16 = 9;
/// `ended_how` code for a task that held a blocked event loop.
const ENDED_HOW_BLOCKED_LOOP: i16 = 13;
/// `ended_how` code for a neighbour killed alongside a blocked event loop.
const ENDED_HOW_NEIGHBOUR_BLOCKED_LOOP: i16 = 12;
/// `ended_how` code for a child process crash.
const ENDED_HOW_CRASHED: i16 = 8;

/// `exit_kind` code for termination by OS signal (e.g. `SIGKILL`).
const EXIT_KIND_SIGNAL: i16 = 1;
/// `exit_kind` code for an unseen child exit.
const EXIT_KIND_UNSEEN: i16 = 5;
/// Signal number recorded for a worker kill (`SIGKILL`).
const SIGKILL_VALUE: i32 = 9;

static CALL_END_TASK_RUN: TypedStatement = TypedStatement::new(
    "slots_outcome_end_task_run",
    "SELECT write_status, ended_at, next_attempt, retry_due_at \
     FROM horsies_end_task_run(\
         p_task_run_id => $1::uuid, \
         p_retention_class_id => $2::int2, \
         p_ended_by => $3::int2, \
         p_outcome => $4::int2, \
         p_worker_id => $5::int4, \
         p_claim_generation => $6::int8, \
         p_attempt => $7::int2, \
         p_ended_how => $8::int2, \
         p_exit_kind => $9::int2, \
         p_exit_value => $10::int4, \
         p_error_code => $11::text, \
         p_error_message => $12::text, \
         p_result => $13::bytea, \
         p_error_data => $14::bytea, \
         p_retry => $15::bool, \
         p_retry_delay => make_interval(secs => $16::float8), \
         p_retry_route_id => $17::int4\
     )",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Text,
        ParameterType::Text,
        ParameterType::Bytea,
        ParameterType::Bytea,
        ParameterType::Bool,
        ParameterType::Float8,
        ParameterType::Int4,
    ],
);

/// The stage of an outcome write, for log lines and retry metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteStage {
    /// The write of an end reported by the child.
    PhaseOne,
    /// The `TASK_TIMEOUT` write of an attempt that reached its deadline.
    TimeoutWrite,
    /// The write of a child the worker killed or lost.
    CrashRecovery,
    /// The release of an unstarted attempt.
    UnstartedRelease,
}

impl WriteStage {
    /// Telemetry label for this write stage.
    pub(crate) fn label(self) -> crate::telemetry::labels::WriteStage {
        match self {
            Self::PhaseOne => crate::telemetry::labels::WriteStage::PhaseOne,
            Self::TimeoutWrite => crate::telemetry::labels::WriteStage::TimeoutWrite,
            Self::CrashRecovery => crate::telemetry::labels::WriteStage::CrashRecovery,
            Self::UnstartedRelease => crate::telemetry::labels::WriteStage::UnstartedRelease,
        }
    }
}

/// Decoded classification of an [`AttemptEnd`] prior to database settlement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadEnd {
    /// The attempt never reached a child and should be released back to the queue.
    NotDispatched(NotRunCause),
    /// The task returned a valid `Ok(value)` result envelope (stored bytes).
    Completed { result_bytes: Vec<u8> },
    /// The attempt failed with a structured code, message, and optional retry admission.
    Failed {
        ended_how: i16,
        exit_kind: Option<i16>,
        exit_value: Option<i32>,
        error_code: String,
        error_message: String,
        error_data: Option<Vec<u8>>,
        retry_delay: Option<Duration>,
        retry_placement: RetryPlacement,
    },
    /// The child exit was not seen; leave the row for lease/reaper recovery.
    EndUnknown,
    /// The run was cancelled; the stopper already owns the terminal state.
    Cancelled,
    /// The claim was lost while running; no worker write is owed.
    ClaimLost,
}

/// Read an [`AttemptEnd`] once into a [`ReadEnd`] ready for 0.9.0 settlement,
/// enforcing [`PayloadPolicy`] and evaluating retry admission from `task.options`.
pub fn read_attempt_end(task: &ClaimedTask, end: AttemptEnd, policy: &PayloadPolicy) -> ReadEnd {
    match end {
        AttemptEnd::NotDispatched(cause) => ReadEnd::NotDispatched(cause),
        AttemptEnd::EndUnknown { .. } => ReadEnd::EndUnknown,
        AttemptEnd::Cancelled(_) => ReadEnd::Cancelled,
        AttemptEnd::ClaimLost(_) => ReadEnd::ClaimLost,
        AttemptEnd::Result { envelope, .. } => {
            let text = envelope.to_text();
            decode_result_envelope(task, text.as_ref(), policy)
        }
        AttemptEnd::WorkerFailure { detail, .. } => {
            let message = if detail.as_str().is_empty() {
                WORKER_FAILURE_FALLBACK.to_owned()
            } else {
                detail.as_str().to_owned()
            };
            ReadEnd::Failed {
                ended_how: ENDED_HOW_RETURNED,
                exit_kind: None,
                exit_value: None,
                error_code: BuiltInCode::AttemptLostSeatDefect.as_str().to_owned(),
                error_message: message,
                error_data: None,
                retry_delay: None,
                retry_placement: RetryPlacement::SameClass,
            }
        }
        AttemptEnd::TimedOut { timeout, retry, .. } => {
            let code = BuiltInCode::TaskTimeout.as_str().to_owned();
            let retry_delay = compute_retry_delay(task, Some(&code));
            ReadEnd::Failed {
                ended_how: ENDED_HOW_TIMEOUT,
                exit_kind: None,
                exit_value: None,
                error_code: code,
                error_message: format!("Task timed out after {} ms", timeout.get()),
                error_data: None,
                retry_delay,
                retry_placement: retry,
            }
        }
        AttemptEnd::KilledForLoop {
            code,
            retry,
            reason,
        } => {
            let (ended_how, error_code) = match code {
                LoopKillCode::TaskBlockedLoop => (
                    ENDED_HOW_BLOCKED_LOOP,
                    BuiltInCode::TaskBlockedEventLoop.as_str().to_owned(),
                ),
                LoopKillCode::NeighbourBlockedLoop => (
                    ENDED_HOW_NEIGHBOUR_BLOCKED_LOOP,
                    BuiltInCode::NeighbourBlockedLoop.as_str().to_owned(),
                ),
            };
            let retry_delay = compute_retry_delay(task, Some(&error_code));
            ReadEnd::Failed {
                ended_how,
                exit_kind: Some(EXIT_KIND_SIGNAL),
                exit_value: Some(SIGKILL_VALUE),
                error_code,
                error_message: reason.as_str().to_owned(),
                error_data: None,
                retry_delay,
                retry_placement: retry,
            }
        }
        AttemptEnd::Crashed { reason } => {
            let code = BuiltInCode::AttemptCrashedItsChildProcess
                .as_str()
                .to_owned();
            let retry_delay = compute_retry_delay(task, Some(&code));
            ReadEnd::Failed {
                ended_how: ENDED_HOW_CRASHED,
                exit_kind: Some(EXIT_KIND_UNSEEN),
                exit_value: None,
                error_code: code,
                error_message: reason.as_str().to_owned(),
                error_data: None,
                retry_delay,
                retry_placement: RetryPlacement::SameClass,
            }
        }
    }
}

fn decode_result_envelope(task: &ClaimedTask, text: &str, policy: &PayloadPolicy) -> ReadEnd {
    match read_task_result_text(text) {
        Ok(TaskResultText::Ok(ok_json)) => {
            let ok_bytes = ok_json.get().as_bytes();
            if let Some(exceeded) =
                enforce_payload_policy(policy, &task.task_name, PayloadKind::Result, ok_bytes.len())
            {
                return ReadEnd::Failed {
                    ended_how: ENDED_HOW_RETURNED,
                    exit_kind: None,
                    exit_value: None,
                    error_code: BuiltInCode::ResultTooLarge.as_str().to_owned(),
                    error_message: format!(
                        "Task result payload ({exceeded} bytes) exceeds reject limit"
                    ),
                    error_data: None,
                    retry_delay: None,
                    retry_placement: RetryPlacement::SameClass,
                };
            }
            ReadEnd::Completed {
                result_bytes: ok_bytes.to_vec(),
            }
        }
        Ok(TaskResultText::Err(err)) => {
            let error_code = err.error_code.to_string();
            let retry_delay = compute_retry_delay(task, Some(&error_code));
            let error_data = err.data.as_ref().and_then(|v| serde_json::to_vec(v).ok());
            ReadEnd::Failed {
                ended_how: ENDED_HOW_RETURNED,
                exit_kind: None,
                exit_value: None,
                error_code,
                error_message: err.message.unwrap_or_default(),
                error_data,
                retry_delay,
                retry_placement: RetryPlacement::SameClass,
            }
        }
        Err(refusal) => ReadEnd::Failed {
            ended_how: ENDED_HOW_RETURNED,
            exit_kind: None,
            exit_value: None,
            error_code: BuiltInCode::ReturnNotATaskResult.as_str().to_owned(),
            error_message: format!("Undecodable task result envelope: {refusal}"),
            error_data: None,
            retry_delay: None,
            retry_placement: RetryPlacement::SameClass,
        },
    }
}

fn compute_retry_delay(task: &ClaimedTask, error_code: Option<&str>) -> Option<Duration> {
    let admission = admit_retry(
        task.retry.retry_count,
        task.retry.max_retries,
        task.options.retry(),
        error_code,
    );
    match admission {
        RetryAdmission::Admitted(rule) => {
            let next_attempt = u32::try_from(task.retry.retry_count)
                .unwrap_or(0)
                .saturating_add(1);
            let secs = rule.delay_seconds(next_attempt);
            if secs.is_finite() && secs > 0.0 {
                Some(Duration::from_secs_f64(secs))
            } else {
                Some(Duration::from_secs(1))
            }
        }
        RetryAdmission::RetriesSpent | RetryAdmission::NoPolicy | RetryAdmission::CodeNotListed => {
            None
        }
    }
}

/// Settles attempt ends against the 0.9.0 database using
/// `horsies_end_task_run` and `horsies_release_attempt`.
#[derive(Clone)]
pub struct OutcomeWriter {
    pool: Arc<CorePool>,
    log: StatementLog,
    worker_id: i32,
    payload: PayloadPolicy,
    notice_pump: Option<Arc<OpenPools>>,
}

impl OutcomeWriter {
    /// Creates an outcome writer bound to `worker_id` and `pool`.
    pub fn new(
        pool: Arc<CorePool>,
        log: StatementLog,
        worker_id: i32,
        payload: PayloadPolicy,
        notice_pump: Option<Arc<OpenPools>>,
    ) -> Self {
        Self {
            pool,
            log,
            worker_id,
            payload,
            notice_pump,
        }
    }

    /// Reads `end` once into a [`ReadEnd`] under this writer's payload policy.
    pub fn read_end(&self, task: &ClaimedTask, end: AttemptEnd) -> ReadEnd {
        read_attempt_end(task, end, &self.payload)
    }

    /// Reads and settles one attempt end via `horsies_release_attempt` or
    /// `horsies_end_task_run`.
    pub async fn settle(&self, task: &ClaimedTask, end: AttemptEnd) -> Settlement {
        let read = self.read_end(task, end);
        self.write_end(task, read).await
    }

    /// Writes a pre-read attempt end to PostgreSQL.
    pub async fn write_end(&self, task: &ClaimedTask, read: ReadEnd) -> Settlement {
        match read {
            ReadEnd::EndUnknown => Settlement::LeftToRecovery,
            ReadEnd::Cancelled => Settlement::RecordedByCancel,
            ReadEnd::ClaimLost => Settlement::NotHeld,
            ReadEnd::NotDispatched(_) => self.release_not_dispatched(task).await,
            ReadEnd::Completed { result_bytes } => self.write_completed(task, &result_bytes).await,
            ReadEnd::Failed {
                ended_how,
                exit_kind,
                exit_value,
                error_code,
                error_message,
                error_data,
                retry_delay,
                retry_placement: _,
            } => {
                self.write_failed(
                    task,
                    ended_how,
                    exit_kind,
                    exit_value,
                    &error_code,
                    &error_message,
                    error_data.as_deref(),
                    retry_delay,
                )
                .await
            }
        }
    }

    async fn release_not_dispatched(&self, task: &ClaimedTask) -> Settlement {
        match release_attempt(
            &self.pool,
            self.log,
            task.task_id,
            self.worker_id,
            task.claim_generation,
            None,
            self.notice_pump.as_ref(),
        )
        .await
        {
            Ok(ReleaseAttemptOutcome::Released) => Settlement::Written(WrittenEnd::ClaimReleased),
            Ok(
                ReleaseAttemptOutcome::LostClaim
                | ReleaseAttemptOutcome::TaskAbsent
                | ReleaseAttemptOutcome::SourceStateConflict,
            ) => Settlement::NotHeld,
            Err(err) => {
                tracing::warn!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    error = %err,
                    "release_attempt failed for undispatched task: {err}",
                );
                Settlement::WriteFailed
            }
        }
    }

    async fn write_completed(&self, task: &ClaimedTask, result_bytes: &[u8]) -> Settlement {
        let Ok(attempt_i16) = i16::try_from(task.retry.attempt().get()) else {
            return Settlement::WriteFailed;
        };
        let none_i16: Option<i16> = None;
        let none_i32: Option<i32> = None;
        let none_str: Option<&str> = None;
        let none_bytes: Option<&[u8]> = None;
        let some_result: Option<&[u8]> = Some(result_bytes);
        let retry = false;
        let delay_secs: Option<f64> = None;

        match self
            .call_end_task_run(
                task,
                OUTCOME_COMPLETED,
                attempt_i16,
                ENDED_HOW_RETURNED,
                none_i16,
                none_i32,
                none_str,
                none_str,
                some_result,
                none_bytes,
                retry,
                delay_secs,
                none_i32,
            )
            .await
        {
            Ok(EndCallRow {
                write_status,
                next_attempt: _,
                retry_due_at: _,
            }) => match write_status.as_str() {
                "APPLIED" | "ALREADY_APPLIED" => {
                    Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
                }
                _ => Settlement::NotHeld,
            },
            Err(err) => {
                tracing::warn!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    error = %err,
                    "horsies_end_task_run failed for completed attempt: {err}",
                );
                Settlement::WriteFailed
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn write_failed(
        &self,
        task: &ClaimedTask,
        ended_how: i16,
        exit_kind: Option<i16>,
        exit_value: Option<i32>,
        error_code: &str,
        error_message: &str,
        error_data: Option<&[u8]>,
        retry_delay: Option<Duration>,
    ) -> Settlement {
        let Ok(attempt_i16) = i16::try_from(task.retry.attempt().get()) else {
            return Settlement::WriteFailed;
        };
        let retry = retry_delay.is_some();
        let delay_secs = retry_delay.map(|d| d.as_secs_f64());
        let none_bytes: Option<&[u8]> = None;
        let none_route: Option<i32> = None;

        match self
            .call_end_task_run(
                task,
                OUTCOME_FAILED,
                attempt_i16,
                ended_how,
                exit_kind,
                exit_value,
                Some(error_code),
                Some(error_message),
                none_bytes,
                error_data,
                retry,
                delay_secs,
                none_route,
            )
            .await
        {
            Ok(EndCallRow {
                write_status,
                next_attempt,
                retry_due_at,
            }) => match write_status.as_str() {
                "APPLIED" | "ALREADY_APPLIED" => {
                    if let (Some(next), Some(due)) = (next_attempt, retry_due_at) {
                        let retry_count = i32::from(next).saturating_sub(1);
                        Settlement::Written(WrittenEnd::RetryScheduled {
                            retry_count,
                            next_retry_at: due,
                        })
                    } else {
                        Settlement::Written(WrittenEnd::Terminal(TerminalState::Failed))
                    }
                }
                _ => Settlement::NotHeld,
            },
            Err(err) => {
                tracing::warn!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    error = %err,
                    "horsies_end_task_run failed for failed attempt: {err}",
                );
                Settlement::WriteFailed
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn call_end_task_run(
        &self,
        task: &ClaimedTask,
        outcome: i16,
        attempt: i16,
        ended_how: i16,
        exit_kind: Option<i16>,
        exit_value: Option<i32>,
        error_code: Option<&str>,
        error_message: Option<&str>,
        result: Option<&[u8]>,
        error_data: Option<&[u8]>,
        retry: bool,
        retry_delay_secs: Option<f64>,
        retry_route_id: Option<i32>,
    ) -> Result<EndCallRow, BrokerError> {
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &CALL_END_TASK_RUN, deadline).await?;
        let stmt = CALL_END_TASK_RUN
            .bind()
            .value(&task.task_id)
            .value(&task.retention_class_id)
            .value(&ENDED_BY_WORKER)
            .value(&outcome)
            .value(&self.worker_id)
            .value(&task.claim_generation)
            .value(&attempt)
            .value(&ended_how)
            .value(&exit_kind)
            .value(&exit_value)
            .value(&error_code)
            .value(&error_message)
            .value(&result)
            .value(&error_data)
            .value(&retry)
            .value(&retry_delay_secs)
            .value(&retry_route_id)
            .finish();
        let rows = query_on(&mut conn, self.log, &stmt, deadline).await?;
        let row = one_row(rows, &CALL_END_TASK_RUN)?;
        Ok(EndCallRow {
            write_status: column(&row, &CALL_END_TASK_RUN, "write_status")?,
            next_attempt: column(&row, &CALL_END_TASK_RUN, "next_attempt")?,
            retry_due_at: column(&row, &CALL_END_TASK_RUN, "retry_due_at")?,
        })
    }
}

struct EndCallRow {
    write_status: String,
    next_attempt: Option<i16>,
    retry_due_at: Option<DateTime<Utc>>,
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::events::{AttemptStart, RunTrace};
    use crate::telemetry::trace_carrier::StoredTraceId;
    use crate::worker::executor::protocol::{
        FailureDetail, ResultEnvelopeText, TaskOrigin, TaskTimeoutMs,
    };
    use crate::worker::executor::slots::dispatch::{
        ExecutionClass, RetryFacts, TimeoutCancel, TimeoutSeen,
    };
    use crate::worker::retry::StoredOptions;
    use uuid::Uuid;

    fn sample_task() -> ClaimedTask {
        ClaimedTask {
            task_id: Uuid::new_v4(),
            task_name: "demo.task".to_owned(),
            queue_name: "default".to_owned(),
            claimed_at: Utc::now(),
            claim_generation: 1,
            begun_at: Utc::now(),
            retention_class_id: 1,
            origin: 1,
            execution: ExecutionClass::Isolated,
            task_origin: TaskOrigin::Plain,
            retry: RetryFacts {
                retry_count: 0,
                max_retries: 0,
            },
            options: crate::worker::retry::read_stored_options(None),
            trace: RunTrace::NoCarrier,
            trace_id: StoredTraceId::NoTraceId,
        }
    }

    #[test]
    fn reads_ok_result_envelope_into_completed_bytes() {
        let task = sample_task();
        let envelope =
            ResultEnvelopeText::new(r#"{"__h_task_result__":true,"ok":42,"err":null}"#.to_owned());
        let read = read_attempt_end(
            &task,
            AttemptEnd::Result {
                envelope,
                start: AttemptStart::Reported {
                    started_at: task.begun_at,
                },
            },
            &PayloadPolicy::default(),
        );
        assert_eq!(
            read,
            ReadEnd::Completed {
                result_bytes: b"42".to_vec(),
            }
        );
    }

    #[test]
    fn reads_timeout_and_crash_ends_into_failed_records() {
        let task = sample_task();
        let timeout_read = read_attempt_end(
            &task,
            AttemptEnd::TimedOut {
                timeout: TaskTimeoutMs::new(1_500).unwrap(),
                retry: RetryPlacement::Isolated,
                cancel: TimeoutCancel::NoSignal,
                seen: TimeoutSeen::AtKill,
            },
            &PayloadPolicy::default(),
        );
        match timeout_read {
            ReadEnd::Failed {
                ended_how,
                error_code,
                retry_placement,
                ..
            } => {
                assert_eq!(ended_how, ENDED_HOW_TIMEOUT);
                assert_eq!(error_code, "TASK_TIMEOUT");
                assert_eq!(retry_placement, RetryPlacement::Isolated);
            }
            other => panic!("expected Failed, got {other:?}"),
        }

        let crash_read = read_attempt_end(
            &task,
            AttemptEnd::Crashed {
                reason: FailureDetail::cut("child died"),
            },
            &PayloadPolicy::default(),
        );
        match crash_read {
            ReadEnd::Failed {
                ended_how,
                exit_kind,
                error_code,
                ..
            } => {
                assert_eq!(ended_how, ENDED_HOW_CRASHED);
                assert_eq!(exit_kind, Some(EXIT_KIND_UNSEEN));
                assert_eq!(error_code, "ATTEMPT_CRASHED_ITS_CHILD_PROCESS");
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }
}
