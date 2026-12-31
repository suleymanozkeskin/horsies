//! The refusal sets of the task send operations: the v9 unions of `send`,
//! `send_keyed`, `send_batch`, `rerun` and `rerun_keyed` of a task run.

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

/// `SendError` and `KeyedSendError`: the key refusal is the one member that an
/// unkeyed send cannot meet, and only a send of `attempt.app` meets
/// `AttemptLostClaim`.
pub(crate) const SEND_REFUSALS: &[RefusalCode] = refusal_set![
    &[
        RefusalCode::KeyConflict,
        RefusalCode::RunLimitFull,
        RefusalCode::OutcomeUnknown,
        RefusalCode::AttemptLostClaim,
    ],
    INVALID_CALL_CODES,
    DEPLOY_CODES,
    TRANSIENT_CODES,
];

/// `BatchError`, with `AttemptLostClaim` for a batch of `attempt.app`.
pub(crate) const SEND_BATCH_REFUSALS: &[RefusalCode] = refusal_set![
    &[
        RefusalCode::BatchItemRefused,
        RefusalCode::BatchItemKeyConflict,
        RefusalCode::BatchItemRunLimitFull,
        RefusalCode::OutcomeUnknown,
        RefusalCode::AttemptLostClaim,
    ],
    INVALID_CALL_CODES,
    DEPLOY_CODES,
    TRANSIENT_CODES,
];

/// `KeyedTaskRerunError` with the `ReadRefusal` of its `Refused` member.
pub(crate) const RERUN_TASK_REFUSALS: &[RefusalCode] = refusal_set![
    &[
        RefusalCode::RerunRefusedSourceCompleted,
        RefusalCode::RerunRefusedSourceNotEnded,
        RefusalCode::KeyConflict,
        RefusalCode::RunLimitFull,
        RefusalCode::OutcomeUnknown,
        RefusalCode::RunNotFound,
        RefusalCode::RunDroppedByRetention,
        RefusalCode::RunDroppedOutsideRetention,
        RefusalCode::RunNotFoundMayStillCommit,
        RefusalCode::RunOfAnotherDefinition,
    ],
    INVALID_CALL_CODES,
    DEPLOY_CODES,
    TRANSIENT_CODES,
];
