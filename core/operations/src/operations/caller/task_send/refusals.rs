//! The refusal sets of the task sends and reruns in the caller's transaction:
//! the v9 unions `TransactionCallError`, `TransactionBatchError` and
//! `TaskTransactionRerunError`, with the `TransientError` of the lazy connect
//! and of the own-pool steps that run before the caller's statements.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::refusal_set;
use perennial_core_model::refusal::RefusalCode;

/// `TransactionCallError`.
pub(crate) const SEND_IN_CALLER_REFUSALS: &[RefusalCode] = refusal_set![
    &[RefusalCode::CallerTransactionFailed],
    INVALID_CALL_CODES,
    DEPLOY_CODES,
    TRANSIENT_CODES,
];

/// `TransactionBatchError`.
pub(crate) const SEND_BATCH_IN_CALLER_REFUSALS: &[RefusalCode] = refusal_set![
    &[
        RefusalCode::BatchItemRefused,
        RefusalCode::CallerTransactionFailed,
    ],
    INVALID_CALL_CODES,
    DEPLOY_CODES,
    TRANSIENT_CODES,
];

/// `TaskTransactionRerunError`.
pub(crate) const RERUN_TASK_IN_CALLER_REFUSALS: &[RefusalCode] = refusal_set![
    &[
        RefusalCode::RerunRefusedSourceCompleted,
        RefusalCode::RerunRefusedSourceNotEnded,
        RefusalCode::RunNotFound,
        RefusalCode::RunDroppedByRetention,
        RefusalCode::RunDroppedOutsideRetention,
        RefusalCode::RunNotFoundMayStillCommit,
        RefusalCode::RunOfAnotherDefinition,
        RefusalCode::CallerTransactionFailed,
    ],
    INVALID_CALL_CODES,
    DEPLOY_CODES,
    TRANSIENT_CODES,
];
