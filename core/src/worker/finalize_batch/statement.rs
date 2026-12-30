//! Database writer implementation for [`crate::worker::finalize_batch::FinalizeBatcher`].
//!
//! Delegates exclusively to [`perennial_core_store::broker::terminalization::end_task_run_batch_on`]
//! (`perennial_end_task_run_batch`), ensuring zero direct writes to `perennial_task_run_ends`
//! or `perennial_task_run_superseded_attempts` and preserving all lock ordering,
//! `ValueCodec` framing, leaf isolation, and replication-wait guarantees.

use std::sync::Arc;
use std::time::Duration;

use perennial_core_db::db::{
    CorePool, NotSentCause, RefusalCause, StatementFailure, Transience, WorkDeadline,
};
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::{is_retryable_statement_failure, BrokerError};
use perennial_core_store::broker::owed_notices::NoticePump;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::broker::terminalization::{
    end_task_run_batch_on, EndBatchOptions, EndTaskRunBatchOutcome, HeldLocks,
    TerminalizationError, ERROR_CODE_NOT_REGISTERED_SQLSTATE,
};

use super::{BatchLocks, EndBatch, EndBatchWriteError, EndBatchWriter, RowFault};

/// PostgreSQL SQLSTATE `53200` (`out_of_memory`), classified retryable for
/// batched end transactions so transient server memory pressure retries safely.
const SQLSTATE_OUT_OF_MEMORY: &str = "53200";

/// The tables that hold what an attempt end says. A refused constraint of one
/// of them, or of a leaf of it (its name starts with the name of its table),
/// is about the content of a row of the batch.
const TABLES_OF_END_CONTENT: [&str; 3] = [
    "perennial_task_run_ends",
    "perennial_task_run_superseded_attempts",
    "perennial_workflow_run_step_outcomes",
];

/// Concrete [`EndBatchWriter`] backed by a [`CorePool`] and `perennial_end_task_run`.
#[derive(Clone)]
pub struct CoreEndBatchWriter {
    pool: Arc<CorePool>,
    log: StatementLog,
    codec: Option<Arc<dyn ValueCodec>>,
    options: EndBatchOptions,
    notice_pump: Arc<OpenPools>,
}

/// How long one batch of ends waits at most, in all, for the locks of workflow runs and of limit keys
/// that other transactions hold. Engine tuning. A longer wait delays the other ends of the batch more
/// when a lock is held for long; a shorter one gives an end back, and sends it again after a wait,
/// also for a lock that is held for a moment. The value changes only when an end is written: an end
/// that is given back is not written and stays held by the worker, which sends it again until it is
/// written, and the fence of its claim writes it once.
pub const HELD_LOCK_WAIT: Duration = Duration::from_secs(1);

/// The part of the deadline of a batch that it may spend on held locks: one half. Engine tuning: with
/// a smaller part a batch with a short deadline gives an end back sooner, with a larger one less time
/// is left to write the others. The end of the wait must come before the deadline: the server would
/// cancel the whole batch, and none of its ends would be written by this send.
const HELD_LOCK_PART_OF_DEADLINE: u32 = 2;

/// What a batch with `locks` and the time `left` does at a held lock. Pure.
fn held_locks_of(locks: BatchLocks, left: Duration) -> HeldLocks {
    HeldLocks::AnswerAfter(match locks {
        BatchLocks::WaitShortly => HELD_LOCK_WAIT.min(left / HELD_LOCK_PART_OF_DEADLINE),
        BatchLocks::OnlyTry => Duration::ZERO,
    })
}

impl CoreEndBatchWriter {
    /// Creates a new [`CoreEndBatchWriter`]. Each batch decides itself what it does at a held lock
    /// ([`BatchLocks`]), whatever `options` says of held locks.
    pub fn new(
        pool: Arc<CorePool>,
        log: StatementLog,
        codec: Option<Arc<dyn ValueCodec>>,
        options: EndBatchOptions,
        notice_pump: Arc<OpenPools>,
    ) -> Self {
        Self {
            pool,
            log,
            codec,
            options,
            notice_pump,
        }
    }
}

impl EndBatchWriter for CoreEndBatchWriter {
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline {
        self.pool.end_write_deadline_within(span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        let mut conn = self
            .pool
            .checkout_before(self.options.checkout_class, deadline)
            .await
            .map_err(|cause| {
                let failure = StatementFailure::NotSent {
                    statement: "terminalization_call_end_task_run",
                    cause: NotSentCause::Checkout(cause),
                };
                classify_statement_failure(&failure)
            })?;

        // The checkout can have used a part of the deadline.
        let left = deadline.left().unwrap_or(Duration::ZERO);
        let options = EndBatchOptions {
            held_locks: held_locks_of(batch.locks(), left),
            ..self.options
        };
        let outcome = end_task_run_batch_on(
            &self.pool,
            &mut conn,
            self.log,
            self.codec.as_deref(),
            batch.items(),
            options,
            deadline,
        )
        .await
        .map_err(classify_terminalization_error)?;

        if outcome.emitted_notices {
            NoticePump::poke(&self.notice_pump);
        }

        Ok(outcome)
    }
}

/// Maps a [`TerminalizationError`] to a retry-classified [`EndBatchWriteError`].
/// A value refused by the app's value codec is the fault of one row. The seven
/// engine invariants (`MissingFence`, `FenceTaskRunIdMismatch`, `MissingSeatEnd`,
/// `ExitFacts`, `InvalidErrorCode`, `RetryDelayOverflow`, `SuspectCountOutOfRange`)
/// cannot come from user input, a stored row, or a child frame: they are
/// programmer defects and crash loud with subject and cause instead of being
/// disguised as a database refusal.
pub(crate) fn classify_terminalization_error(err: TerminalizationError) -> EndBatchWriteError {
    match err {
        TerminalizationError::Broker(BrokerError::Statement(failure)) => {
            classify_statement_failure(&failure)
        }
        refused @ TerminalizationError::ValueCodec { .. } => EndBatchWriteError::RowUnstorable {
            fault: RowFault::ValueRefusedByCodec,
            detail: refused.to_string(),
        },
        defect @ (TerminalizationError::MissingFence { .. }
        | TerminalizationError::FenceTaskRunIdMismatch { .. }
        | TerminalizationError::MissingSeatEnd { .. }
        | TerminalizationError::ExitFacts { .. }
        | TerminalizationError::InvalidErrorCode { .. }
        | TerminalizationError::RetryDelayOverflow { .. }
        | TerminalizationError::SuspectCountOutOfRange { .. }) => {
            panic!("engine invariant violated while preparing an end batch: {defect}")
        }
        other @ (TerminalizationError::Broker(
            BrokerError::InvalidWorkflowNodeStatus
            | BrokerError::Serialization(_)
            | BrokerError::InvalidStatus(_)
            | BrokerError::InvalidExecutionClass(_)
            | BrokerError::ConnectionFailed(_)
            | BrokerError::InvalidConnectionSettings(_)
            | BrokerError::ClientFamilyMismatch { .. }
            | BrokerError::SchemaRefused(_)
            | BrokerError::InstallLock(_)
            | BrokerError::ListenerClosed
            | BrokerError::TerminalizationContract(_)
            | BrokerError::ReadContract(_)
            | BrokerError::ClaimContract(_)
            | BrokerError::EndingCauseMissing { .. }
            | BrokerError::EndNotEncoded(_)
            | BrokerError::PoolSettings(_)
            | BrokerError::RowDecode(_)
            | BrokerError::ProcessRuntime(_),
        )
        | TerminalizationError::BatchTooLarge { .. }
        | TerminalizationError::DuplicateTaskRunId { .. }
        | TerminalizationError::Decode { .. }) => EndBatchWriteError::Validation(other.to_string()),
    }
}

/// Maps a [`StatementFailure`] to [`EndBatchWriteError`], distinguishing
/// deadline cancellation (which triggers single-row split), SQLSTATE `53200`
/// and a refusal of the content of a row ([`row_fault_of`]).
pub(crate) fn classify_statement_failure(failure: &StatementFailure) -> EndBatchWriteError {
    match failure {
        StatementFailure::NotSent { cause, .. } => {
            let transience = if is_retryable_statement_failure(failure) {
                Transience::Transient
            } else {
                cause.transience()
            };
            EndBatchWriteError::NotSent {
                transience,
                detail: failure.to_string(),
                cause: failure.failure_cause(),
            }
        }
        StatementFailure::StatementRefused { cause, .. } => {
            if matches!(cause, RefusalCause::CancelledAfterBound { .. }) {
                return EndBatchWriteError::CancelledAtDeadline;
            }
            let server_error = cause.server_error();
            let sqlstate = server_error.code().code();
            if let Some(fault) = row_fault_of(sqlstate, server_error.table()) {
                return EndBatchWriteError::RowUnstorable {
                    fault,
                    detail: failure.to_string(),
                };
            }
            let transience =
                if sqlstate == SQLSTATE_OUT_OF_MEMORY || is_retryable_statement_failure(failure) {
                    Transience::Transient
                } else {
                    cause.transience()
                };
            EndBatchWriteError::Refused {
                transience,
                detail: failure.to_string(),
                sqlstate: Some(sqlstate.to_owned()),
                cause: failure.failure_cause(),
            }
        }
        StatementFailure::OutcomeUnknown { .. } => EndBatchWriteError::OutcomeUnknown {
            detail: failure.to_string(),
            cause: failure.failure_cause(),
        },
    }
}

/// What of a row a server refusal with `sqlstate` is about: an error code that
/// is not registered, a value that its type refuses (class 22), or a
/// constraint (class 23) of a table of the end content, which `table` names.
/// `None` for every other refusal: its cause is not the content of a row, for
/// example a missing permission or a count of the queue permits. Pure.
pub(super) fn row_fault_of(sqlstate: &str, table: Option<&str>) -> Option<RowFault> {
    let of_end_content = table.is_some_and(|table| {
        TABLES_OF_END_CONTENT
            .iter()
            .any(|name| table.starts_with(name))
    });
    match (sqlstate, sqlstate.get(..2)) {
        (ERROR_CODE_NOT_REGISTERED_SQLSTATE, _) => Some(RowFault::ErrorCodeNotRegistered),
        (_, Some("22")) => Some(RowFault::ContentRefused),
        (_, Some("23")) if of_end_content => Some(RowFault::ContentRefused),
        (_, Some(_) | None) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The wait for held locks ends before the deadline of the batch, also with a beat interval of one
    /// second, and a batch of ends that waited before waits for none.
    #[test]
    fn a_batch_waits_for_held_locks_at_most_half_of_its_time() {
        let wait = |locks, left| held_locks_of(locks, Duration::from_millis(left));
        let after = |milliseconds| HeldLocks::AnswerAfter(Duration::from_millis(milliseconds));
        assert_eq!(wait(BatchLocks::WaitShortly, 30_000), after(1_000));
        assert_eq!(wait(BatchLocks::WaitShortly, 1_000), after(500));
        assert_eq!(wait(BatchLocks::WaitShortly, 0), after(0));
        assert_eq!(wait(BatchLocks::OnlyTry, 30_000), after(0));
    }
}
