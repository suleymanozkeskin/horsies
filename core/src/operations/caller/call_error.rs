//! The error of a call in the caller's transaction: a refusal of the call
//! itself, or a failed statement on the caller's transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::enqueue_task::SendTaskError;
use crate::broker::outbox::OutboxError;
use crate::core::history::enqueue::SendValidationError;
use crate::core::history::rerun::CallerStatementRefused;
use crate::operations::caller::runner::CallerTxError;
use crate::operations::CallSite;
use crate::refusal::{Failure, RefusalOf};

/// Why a call in the caller's transaction did not answer.
#[derive(Debug, thiserror::Error)]
pub enum CallerCallError {
    /// The call is refused by its own checks or by the stored facts that it
    /// reads: the rule of its family decides the refusal.
    #[error(transparent)]
    Call(#[from] OutboxError),
    /// A statement on the caller's transaction failed.
    #[error(transparent)]
    Statement(#[from] CallerTxError),
}

impl From<SendTaskError> for CallerCallError {
    fn from(error: SendTaskError) -> Self {
        Self::Call(OutboxError::Send(error))
    }
}

impl From<SendValidationError> for CallerCallError {
    fn from(error: SendValidationError) -> Self {
        Self::Call(OutboxError::Validation(error))
    }
}

impl From<CallerStatementRefused> for CallerCallError {
    fn from(error: CallerStatementRefused) -> Self {
        Self::Statement(CallerTxError::StatementBuild(error))
    }
}

impl RefusalOf for CallerCallError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            Self::Call(error) => error.failure(site),
            Self::Statement(error) => error.failure(site),
        }
    }
}
