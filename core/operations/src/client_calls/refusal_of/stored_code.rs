//! The closed code that a stored call or a recorded step keeps for a refusal.
//!
//! The relay stores the refusal of a held call, and the engine records the
//! refusal of a recorded call. Both need the deploy code of an error, or its
//! invalid-call code and the argument that the code names. The code and the
//! argument are the ones that the conversion of the error gives
//! ([`RefusalOf`]): no second table of codes exists.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::{Failure, RefusalOf};
use crate::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::refusal::{CallField, RefusalKind};

/// The code of a refusal that a call keeps when it is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoredRefusalCode {
    /// The call is valid and the deployment is not ready.
    Deploy(DeployCode),
    /// The argument `field` of the call failed its boundary check for `code`.
    InvalidCall {
        code: InvalidCallCode,
        field: CallField,
    },
}

/// The stored code of `error` at the call `call`, or the failure when the
/// error is of another kind (a transient refusal, a run state, a defect).
/// `call` is never a batch call: the code is the one of the plain item. Pure.
pub fn stored_refusal_code_of<E: RefusalOf>(
    error: E,
    call: CallName,
) -> Result<StoredRefusalCode, Failure> {
    let site = CallSite {
        call,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    };
    match error.failure(&site) {
        Failure::Refused {
            kind: RefusalKind::Deploy(code),
            ..
        } => Ok(StoredRefusalCode::Deploy(code)),
        Failure::Refused {
            kind: RefusalKind::InvalidCall { code, field },
            ..
        } => Ok(StoredRefusalCode::InvalidCall { code, field }),
        other @ (Failure::Refused { .. } | Failure::Defect(_)) => Err(other),
    }
}

/// The stored code of `error` at the call `call`, for a test that asserts the
/// code that a conversion gives. `None` for an error of another kind. Pure.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn stored_code_in_test<E: RefusalOf>(
    error: E,
    call: CallName,
) -> Option<StoredRefusalCode> {
    stored_refusal_code_of(error, call).ok()
}
