//! The problems that the static rules find, in the order that they find them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;
use std::hash::Hash;

use crate::check::{CheckProblem, CheckProblemCode, CheckSeverity, ProblemLocation};

/// The problems of one static pass.
#[derive(Debug, Default)]
pub(crate) struct Found(Vec<CheckProblem>);

impl Found {
    /// A pass that found nothing yet.
    pub(crate) fn none() -> Self {
        Self::default()
    }

    /// Adds the blocking problem `code` about `subject`, with its `location`.
    pub(crate) fn add(
        &mut self,
        code: CheckProblemCode,
        subject: &str,
        detail: &str,
        location: ProblemLocation,
    ) {
        self.push(code, CheckSeverity::Problem, subject, detail, location);
    }

    /// Adds the finding `code` about `subject`, with its `location`. A finding
    /// does not stop `create`.
    pub(crate) fn add_finding(
        &mut self,
        code: CheckProblemCode,
        subject: &str,
        detail: &str,
        location: ProblemLocation,
    ) {
        self.push(code, CheckSeverity::Finding, subject, detail, location);
    }

    fn push(
        &mut self,
        code: CheckProblemCode,
        severity: CheckSeverity,
        subject: &str,
        detail: &str,
        location: ProblemLocation,
    ) {
        self.0
            .push(CheckProblem::new(code, severity, subject, detail, location));
    }

    /// The problems, in the order found.
    pub(crate) fn into_problems(self) -> Vec<CheckProblem> {
        self.0
    }
}

/// The items that appear more than once in `items`, each once, in the order
/// of their second appearance. Pure.
pub(crate) fn repeated<T: Hash + Eq + Clone>(items: impl Iterator<Item = T>) -> Vec<T> {
    let mut seen = HashSet::new();
    let mut reported = HashSet::new();
    let mut repeats = Vec::new();
    for item in items {
        if !seen.insert(item.clone()) && reported.insert(item.clone()) {
            repeats.push(item);
        }
    }
    repeats
}
