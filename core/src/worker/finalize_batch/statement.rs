//! Database writer implementation for [`crate::worker::finalize_batch::FinalizeBatcher`].
//!
//! Delegates exclusively to [`crate::broker::terminalization::end_task_run_batch`]
//! (`horsies_end_task_run`), ensuring zero direct writes to `horsies_task_run_ends`
//! or `horsies_task_run_superseded_attempts` and preserving all lock ordering,
//! `ValueCodec` framing, leaf isolation, and replication-wait guarantees.

use std::sync::Arc;

use crate::broker::core_rows::StatementLog;
use crate::broker::error::{is_retryable_statement_failure, BrokerError};
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::terminalization::{
    end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunBatchOutcome, TerminalizationError,
    ERROR_CODE_NOT_REGISTERED_SQLSTATE,
};
use crate::core::value_codec::ValueCodec;
use crate::db::{
    CorePool, IsolationLevel, NotSentCause, RefusalCause, StatementFailure, Transience,
    WorkDeadline,
};

use super::{EndBatch, EndBatchWriteError, EndBatchWriter, RowFault};

/// PostgreSQL SQLSTATE `53200` (`out_of_memory`), classified retryable for
/// batched end transactions so transient server memory pressure retries safely.
const SQLSTATE_OUT_OF_MEMORY: &str = "53200";

/// The tables that hold what an attempt end says. A refused constraint of one
/// of them, or of a leaf of it (its name starts with the name of its table),
/// is about the content of a row of the batch.
const TABLES_OF_END_CONTENT: [&str; 3] = [
    "horsies_task_run_ends",
    "horsies_task_run_superseded_attempts",
    "horsies_workflow_run_step_outcomes",
];

/// Concrete [`EndBatchWriter`] backed by a [`CorePool`] and `horsies_end_task_run`.
#[derive(Clone)]
pub struct CoreEndBatchWriter {
    pool: Arc<CorePool>,
    log: StatementLog,
    codec: Option<Arc<dyn ValueCodec>>,
    options: EndBatchOptions,
    notice_pump: Arc<OpenPools>,
}

impl CoreEndBatchWriter {
    /// Creates a new [`CoreEndBatchWriter`].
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
    fn end_write_deadline(&self, span_left: std::time::Duration) -> WorkDeadline {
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

        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(|failure| classify_statement_failure(&failure))?;

        let codec_ref = self.codec.as_deref();
        let outcome = match end_task_run_batch_in_tx(
            &mut tx,
            self.log,
            codec_ref,
            batch.items(),
            self.options,
            deadline,
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(err) => {
                let _ = tx.rollback(deadline).await;
                return Err(classify_terminalization_error(err));
            }
        };

        if let Err(failure) = tx.commit(deadline).await {
            return Err(classify_statement_failure(&failure));
        }

        if outcome.emitted_notices {
            NoticePump::poke(&self.notice_pump);
        }

        Ok(outcome)
    }
}

/// Maps a [`TerminalizationError`] to a retry-classified [`EndBatchWriteError`].
/// A value or a field that the core refuses before the send is the fault of
/// one row.
pub(crate) fn classify_terminalization_error(err: TerminalizationError) -> EndBatchWriteError {
    match err {
        TerminalizationError::Broker(BrokerError::Statement(failure)) => {
            classify_statement_failure(&failure)
        }
        refused @ TerminalizationError::ValueCodec { .. } => EndBatchWriteError::RowUnstorable {
            fault: RowFault::ValueRefusedByCodec,
            detail: refused.to_string(),
        },
        refused @ (TerminalizationError::MissingFence { .. }
        | TerminalizationError::FenceTaskRunIdMismatch { .. }
        | TerminalizationError::MissingSeatEnd { .. }
        | TerminalizationError::ExitFacts { .. }
        | TerminalizationError::InvalidErrorCode { .. }
        | TerminalizationError::RetryDelayOverflow { .. }
        | TerminalizationError::SuspectCountOutOfRange { .. }) => {
            EndBatchWriteError::RowUnstorable {
                fault: RowFault::ContentRefused,
                detail: refused.to_string(),
            }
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
            | BrokerError::HistoryReadContract(_)
            | BrokerError::ReadContract(_)
            | BrokerError::ClaimContract(_)
            | BrokerError::EndingCauseMissing { .. }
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
