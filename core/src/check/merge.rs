//! The merge of the problems of a check into one list in a fixed order.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::catalog::CodeEnum;
use crate::check::{CheckProblem, CheckProblemCode};

/// The position of `code` in the closed catalog.
fn catalog_position(code: CheckProblemCode) -> usize {
    CheckProblemCode::VARIANTS
        .iter()
        .position(|member| *member == code)
        .unwrap_or_else(|| panic!("the code {code:?} is a member of its own catalog"))
}

/// The problems of the core and of the host as one list, ordered by the
/// position of the code in the catalog, then by subject, then by detail. The
/// same problem found twice is listed once. The order does not depend on the
/// order of the inputs. Pure.
pub fn merge_problems(core: Vec<CheckProblem>, host: Vec<CheckProblem>) -> Vec<CheckProblem> {
    let mut merged: Vec<CheckProblem> = core.into_iter().chain(host).collect();
    merged.sort_by(|left, right| {
        catalog_position(left.code)
            .cmp(&catalog_position(right.code))
            .then_with(|| left.subject.as_str().cmp(right.subject.as_str()))
            .then_with(|| left.detail.as_str().cmp(right.detail.as_str()))
    });
    merged.dedup();
    merged
}
