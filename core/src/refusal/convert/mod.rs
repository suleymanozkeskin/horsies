//! The conversion of a core error into a [`Failure`].
//!
//! One trait, one exhaustive implementation per error type: [`RefusalOf`].
//! A variant that only a defect can make is a [`Failure::Defect`]. The
//! implementations here are the shared ones: the database failure rule
//! ([`database::database_failure`]), [`BrokerError`], [`StatementFailure`],
//! [`RowDecodeError`] and [`ProcessConnectError`]. The error types of an
//! operation family are converted next to the family.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod broker_error;
pub mod connect;
pub mod database;
pub(crate) mod stored_code;
pub mod worker_boot;
pub mod worker_start;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod worker_start_tests;

use crate::operations::CallSite;
use crate::refusal::{PerennialDefect, RefusalDetail, RefusalKind, SubjectTarget};

/// Why a call did not answer: it was refused, or it met a defect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    /// The call was refused. The kind and the detail say why; the subject is
    /// added by the dispatch that knows the call and its target (or overridden
    /// by `target` for refusals whose target carries typed facts such as
    /// [`SubjectTarget::SchemaVersions`]).
    Refused {
        kind: RefusalKind,
        detail: RefusalDetail,
        target: Option<SubjectTarget>,
    },
    /// The call met a defect. It is raised, never returned to a client.
    Defect(PerennialDefect),
}

impl Failure {
    /// A refusal of `kind` with the detail `detail`. Pure.
    pub fn refused(kind: RefusalKind, detail: &str) -> Self {
        Self::Refused {
            kind,
            detail: RefusalDetail::new(detail),
            target: None,
        }
    }

    /// A refusal of `kind` with the detail `detail` and an explicit refusal
    /// target `target` (such as [`SubjectTarget::SchemaVersions`]). Pure.
    pub fn refused_with_target(kind: RefusalKind, detail: &str, target: SubjectTarget) -> Self {
        Self::Refused {
            kind,
            detail: RefusalDetail::new(detail),
            target: Some(target),
        }
    }
}

/// An error that a call can end with, and its one conversion.
pub trait RefusalOf {
    /// The failure of this error at `site`. Exhaustive over the variants: a
    /// variant that only a defect can make is [`Failure::Defect`], and no
    /// variant is left to a catch-all arm. Pure.
    fn failure(self, site: &CallSite) -> Failure;
}
