//! The merge of the problems of a check into one list in a fixed order.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::cmp::Ordering;

use crate::catalog::CodeEnum;
use crate::check_words::problem::{CheckProblem, ProblemLocation};
use crate::check_words::problem_code::CheckProblemCode;

/// The position of `code` in the closed catalog.
fn catalog_position(code: CheckProblemCode) -> usize {
    CheckProblemCode::VARIANTS
        .iter()
        .position(|member| *member == code)
        .unwrap_or_else(|| panic!("the code {code:?} is a member of its own catalog"))
}

/// The order of two problem locations: source locations by file, line and
/// column, before no-source locations by cause. Pure.
fn compare_locations(left: &ProblemLocation, right: &ProblemLocation) -> Ordering {
    match (left, right) {
        (ProblemLocation::AtSource(a), ProblemLocation::AtSource(b)) => a
            .file()
            .cmp(b.file())
            .then_with(|| a.line().cmp(&b.line()))
            .then_with(|| a.column().cmp(&b.column())),
        (ProblemLocation::AtSource(_), ProblemLocation::NoSource(_)) => Ordering::Less,
        (ProblemLocation::NoSource(_), ProblemLocation::AtSource(_)) => Ordering::Greater,
        (ProblemLocation::NoSource(a), ProblemLocation::NoSource(b)) => a.cmp(b),
    }
}

/// The problems of the core and of the host as one list, ordered by the
/// position of the code in the catalog, then by subject, then by detail, then
/// by location. The same problem found twice is listed once. The order does
/// not depend on the order of the inputs. Pure.
pub fn merge_problems(core: Vec<CheckProblem>, host: Vec<CheckProblem>) -> Vec<CheckProblem> {
    let mut merged: Vec<CheckProblem> = core.into_iter().chain(host).collect();
    merged.sort_by(|left, right| {
        catalog_position(left.code)
            .cmp(&catalog_position(right.code))
            .then_with(|| left.subject.as_str().cmp(right.subject.as_str()))
            .then_with(|| left.detail.as_str().cmp(right.detail.as_str()))
            .then_with(|| compare_locations(&left.location, &right.location))
    });
    merged.dedup();
    merged
}
