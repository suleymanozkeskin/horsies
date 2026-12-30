//! What a refused call answers, and what a defect raises.
//!
//! - [`Refusal`]: a refused call: its class ([`RefusalKind`]), its subject and
//!   its detail. The code and the retry condition are facts of the class.
//! - [`RefusalCode`]: the flat catalog of every code, equal to the v9 catalog.
//! - [`PerennialDefect`]: a programmer defect or a failure that no catalog names.
//!   It is raised, never returned.
//! - [`convert`]: the conversion of a core error into a [`Failure`], one
//!   exhaustive [`RefusalOf`] implementation for each error type.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod call_field;
pub mod code;
pub use crate::client_calls::refusal_of as convert;
pub mod defect;
pub(crate) mod failure;
pub mod ids;
pub mod kind;
mod panic_hook;
pub mod subject;
pub mod text;
mod text_has_nul;

#[cfg(any(test, feature = "test-support"))]
mod expected_lists;
#[cfg(test)]
pub(crate) mod tests;

pub use call_field::CallField;
pub use code::RefusalCode;

pub use defect::{
    defect_of_panic, AbortNotConfirmed, ContractDefect, CoreComponent, DefectCause,
    DefectCauseCode, DefectSubject, PerennialDefect, StoredWhat, UnclassifiedSqlState, WirePath,
};
pub use failure::Failure;
pub use ids::{
    BatchIndex, BatchIndexRefused, BoundedRunIds, KeyText, KeyTextRefused, NonEmptyRunIds, RunId,
    RunIdListRefused, RunsToReconcile, TaskRunId, WorkflowRunId,
};
pub use kind::{
    ApplyRefusedCause, BatchItemCause, CallerStatementCause, CurrentQuarantine, RefusalKind,
    RunStateCode, WhyUnknown,
};
pub(crate) use panic_hook::install_defect_panic_hook;
pub use subject::{
    NameKind, NamedTarget, RefusalSubject, RegisteredName, RegisteredNameRefused, SchemaVersions,
    SubjectTarget,
};
pub use text::{
    BoundedText, RefusalDetail, HOST_TEXT_MAXIMUM_BYTES, REFUSAL_DETAIL_MAXIMUM_BYTES,
    TRUNCATION_MARK,
};
pub use text_has_nul::TextHasNul;

use crate::catalog::RetryCondition;

/// What a refused call answers. Built only by the dispatch functions of the
/// core (`#[non_exhaustive]`: no code outside the core builds one); a client
/// reads it. Frozen.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Refusal {
    pub kind: RefusalKind,
    pub subject: RefusalSubject,
    pub detail: RefusalDetail,
}

impl Refusal {
    /// The refusal of `kind` for `subject`. Pure.
    pub(crate) fn new(kind: RefusalKind, subject: RefusalSubject, detail: RefusalDetail) -> Self {
        Self {
            kind,
            subject,
            detail,
        }
    }

    /// The code of the class of the refusal.
    pub fn code(&self) -> RefusalCode {
        self.kind.code()
    }

    /// When the same call can succeed after this refusal.
    pub const fn retry(&self) -> RetryCondition {
        self.kind.retry()
    }
}
