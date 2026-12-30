//! Errors produced by workflow engine operations.

use uuid::Uuid;

use crate::broker::BrokerError;
use crate::history::errors::HistoryLeafRefusal;
use perennial_core_model::core::workflow::WorkflowDefinitionError;

/// Errors produced by workflow engine operations.
#[derive(Debug, thiserror::Error)]
pub enum WorkflowError {
    /// Broker-level error (connection, statement, pool, schema).
    #[error("broker error: {0}")]
    Broker(#[from] BrokerError),

    /// Workflow run not found in the database.
    #[error("workflow run not found: {workflow_run_id}")]
    WorkflowNotFound { workflow_run_id: Uuid },

    /// Unrecognized state or code stored in the database.
    #[error("invalid stored workflow state: {0}")]
    InvalidStatus(String),

    /// Workflow declaration or start validation error.
    #[error("workflow validation error: {0}")]
    Validation(String),

    /// Typed workflow definition validation refusal.
    #[error(transparent)]
    Definition(#[from] WorkflowDefinitionError),
}

impl WorkflowError {
    /// Whether the condition may clear so the same call can succeed later.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Broker(error) => error.is_retryable(),
            Self::WorkflowNotFound { .. }
            | Self::InvalidStatus(_)
            | Self::Validation(_)
            | Self::Definition(_) => false,
        }
    }

    /// Whether a missing history leaf refused a statement of this call.
    pub(crate) fn history_leaf_refusal(&self) -> HistoryLeafRefusal {
        match self {
            Self::Broker(error) => HistoryLeafRefusal::of_broker_error(error),
            Self::WorkflowNotFound { .. }
            | Self::InvalidStatus(_)
            | Self::Validation(_)
            | Self::Definition(_) => HistoryLeafRefusal::OtherCause,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_broker_workflow_errors_are_not_retryable() {
        let not_found = WorkflowError::WorkflowNotFound {
            workflow_run_id: Uuid::nil(),
        };
        assert!(!not_found.is_retryable());
        assert_eq!(
            not_found.history_leaf_refusal(),
            HistoryLeafRefusal::OtherCause
        );

        let validation = WorkflowError::Validation("bad config".to_owned());
        assert!(!validation.is_retryable());
    }

    #[test]
    fn broker_retryability_propagates() {
        let transient = WorkflowError::Broker(BrokerError::ConnectionFailed("down".to_owned()));
        assert!(transient.is_retryable());
    }
}
