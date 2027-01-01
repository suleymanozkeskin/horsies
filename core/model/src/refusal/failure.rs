//! Why a call did not answer.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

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
        Self::refused_with_detail(kind, RefusalDetail::new(detail))
    }

    /// A refusal of `kind` with the detail `detail`, which the caller built in
    /// its bound (for example with [`RefusalDetail::of_parts`]). Pure.
    pub fn refused_with_detail(kind: RefusalKind, detail: RefusalDetail) -> Self {
        Self::Refused {
            kind,
            detail,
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
