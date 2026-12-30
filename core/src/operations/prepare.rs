//! The refusal of a call that its prepare step refused, before any dispatch.
//!
//! An operation value that holds an encoded input and its pre-assigned ids is
//! built by a pure prepare function (validation, the value codec, the ids).
//! That function can refuse the call. The refusal has the subject of the call
//! and must be one of the refusals that the call may answer: the same two rules
//! as `dispatch`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::CallName;
use perennial_core_model::refusal::{
    CoreComponent, DefectCause, DefectSubject, Failure, PerennialDefect, Refusal, RefusalCode,
    RefusalSubject, SubjectTarget,
};

/// The refusal that `failure` is for the call `call` on `target`.
///
/// A [`Failure::Defect`] is raised. A refusal whose code is not in `allowed`
/// is the defect [`DefectCause::RefusalOutsideCallContract`], raised.
pub(crate) fn refusal_at_prepare(
    call: CallName,
    target: SubjectTarget,
    failure: Failure,
    allowed: &[RefusalCode],
) -> Refusal {
    match failure {
        Failure::Defect(defect) => defect.raise(),
        Failure::Refused {
            kind,
            detail,
            target: target_override,
        } => match allowed.contains(&kind.code()) {
            true => Refusal::new(
                kind,
                RefusalSubject {
                    call,
                    target: target_override.unwrap_or(target),
                },
                detail,
            ),
            false => PerennialDefect {
                subject: DefectSubject::Component(CoreComponent::Dispatch),
                cause: DefectCause::RefusalOutsideCallContract { code: kind.code() },
            }
            .raise(),
        },
    }
}
