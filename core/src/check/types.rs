//! The types of a check: its problems, its answers and its inputs.
//!
//! A check reports closed [`CheckProblemCode`]s, each as a [`CheckProblem`].
//! `create` and `check` answer [`InvalidConfig`] or [`CheckPassed`];
//! `ops.check_live` answers [`LiveCheckProblems`]. A client is created only
//! from inputs that passed the check: [`CheckedClient`] has no public
//! constructor.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use crate::broker::client_family::ClientFamily;
use crate::broker::terminalization::truncate_utf8_to_bytes;
use crate::check::blueprint::BuiltBlueprint;
use crate::check::client_problem::ClientCheckProblem;
use crate::check::declared::DeclaredDefinitions;
use crate::check::defaults::DefinitionDefaults;
use crate::check::inputs::{DurableBodyScan, RecordUnionDeclaration};
use crate::check::problem_code::CheckProblemCode;
use crate::client::{ClientConfig, ClientConfigData};
use crate::host::AppCode;
use crate::refusal::text::TRUNCATION_MARK;
use crate::worker::from_manifest::AppDefinitions;

/// The most bytes of the subject or the detail of a problem.
pub const CHECK_TEXT_MAXIMUM_BYTES: usize = 1_024;

/// The most problems that one check lists.
pub const CHECK_PROBLEM_LIST_MAXIMUM: usize = 10_000;

/// A text of a problem: at most [`CHECK_TEXT_MAXIMUM_BYTES`] bytes. A longer
/// text is cut on a character boundary and ends with the truncation mark.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckText(String);

impl CheckText {
    /// The text of `text`: itself when it fits, else its cut form. Pure.
    pub fn new(text: &str) -> Self {
        match text.len() <= CHECK_TEXT_MAXIMUM_BYTES {
            true => Self(text.to_owned()),
            false => {
                let room = CHECK_TEXT_MAXIMUM_BYTES - TRUNCATION_MARK.len();
                let mut cut = truncate_utf8_to_bytes(text, room);
                cut.push_str(TRUNCATION_MARK);
                Self(cut)
            }
        }
    }

    /// The text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Whether a problem blocks a check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CheckSeverity {
    /// The problem blocks `create` and `check`.
    Problem,
    /// An advisory warning of a live check.
    Finding,
}

/// One problem or finding of a check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckProblem {
    pub code: CheckProblemCode,
    pub severity: CheckSeverity,
    pub subject: CheckText,
    pub detail: CheckText,
}

impl CheckProblem {
    /// The problem `code` of `severity` about `subject`, with its `detail`.
    /// Pure.
    pub fn new(
        code: CheckProblemCode,
        severity: CheckSeverity,
        subject: &str,
        detail: &str,
    ) -> Self {
        Self {
            code,
            severity,
            subject: CheckText::new(subject),
            detail: CheckText::new(detail),
        }
    }
}

/// Why a list of problems is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ProblemListRefused {
    /// A list of problems names at least one problem.
    #[error("a list of check problems names at least one problem")]
    Empty,
    /// The list holds more problems than a check lists.
    #[error("a check lists at most {CHECK_PROBLEM_LIST_MAXIMUM} problems; the list holds {given}")]
    AboveMaximum { given: usize },
}

/// A list of 1 to [`CHECK_PROBLEM_LIST_MAXIMUM`] problems, in the order of the
/// check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProblemList(Vec<CheckProblem>);

/// The problems that a list left out, because it holds at most
/// [`CHECK_PROBLEM_LIST_MAXIMUM`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OmittedProblems(pub usize);

impl ProblemList {
    /// The list of `problems`.
    ///
    /// Errors: [`ProblemListRefused`] for no problem, or more than the bound.
    pub fn new(problems: Vec<CheckProblem>) -> Result<Self, ProblemListRefused> {
        match problems.len() {
            0 => Err(ProblemListRefused::Empty),
            given if given > CHECK_PROBLEM_LIST_MAXIMUM => {
                Err(ProblemListRefused::AboveMaximum { given })
            }
            _ => Ok(Self(problems)),
        }
    }

    /// The first [`CHECK_PROBLEM_LIST_MAXIMUM`] problems of `problems`, and
    /// how many were left out.
    ///
    /// Errors: [`ProblemListRefused::Empty`] for no problem.
    pub fn first_of(
        mut problems: Vec<CheckProblem>,
    ) -> Result<(Self, OmittedProblems), ProblemListRefused> {
        let omitted = problems.len().saturating_sub(CHECK_PROBLEM_LIST_MAXIMUM);
        problems.truncate(CHECK_PROBLEM_LIST_MAXIMUM);
        Self::new(problems).map(|list| (list, OmittedProblems(omitted)))
    }

    /// The problems, in order.
    pub fn problems(&self) -> &[CheckProblem] {
        &self.0
    }
}

/// `create` or `check` found configuration or definition problems.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidConfig {
    pub problems: ProblemList,
}

/// `ops.check_live` found problems or findings against the live database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveCheckProblems {
    pub problems: ProblemList,
}

/// `check` found no problem that blocks `create`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckPassed {
    /// The definitions that the check read.
    pub definitions: u32,
    /// The graph builders that the check ran.
    pub builders_run: u32,
    /// The findings of the check: every problem of severity
    /// [`CheckSeverity::Finding`], in the order of the check, at most
    /// [`CHECK_PROBLEM_LIST_MAXIMUM`]. Empty when the check found nothing.
    pub findings: Vec<CheckProblem>,
    /// The defaults that each definition uses, in the order of
    /// [`crate::check::used_defaults`]. Empty when no definition uses a
    /// default, and for a live check, which reads no definition.
    pub defaults: Vec<DefinitionDefaults>,
}

/// What a client gives to `create`.
pub struct ClientInputs {
    pub family: ClientFamily,
    pub config: ClientConfigData,
    /// The definitions as the client declares them; the check builds the
    /// definitions that registration reads.
    pub definitions: DeclaredDefinitions,
    pub code: AppCode,
    /// The problems of the checks that only the host can run. A problem of
    /// severity `Finding` does not stop `create`; `check` reports it.
    pub host_problems: Vec<ClientCheckProblem>,
    /// The graphs that the builders gave for their check inputs.
    pub blueprints: Vec<BuiltBlueprint>,
    /// The scan of the body of each durable function version.
    pub body_scans: Vec<DurableBodyScan>,
    /// The record unions of the declared types, sent by the client that read them.
    pub record_unions: Vec<RecordUnionDeclaration>,
}

/// Inputs that passed every static check. Only the code of [`crate::check`]
/// builds one, so a client cannot be created from unchecked inputs.
pub struct CheckedClient {
    family: ClientFamily,
    config: ClientConfig,
    definitions: Arc<AppDefinitions>,
    code: Arc<AppCode>,
}

impl CheckedClient {
    /// The checked inputs. Visible to the check only.
    pub(in crate::check) fn new(
        family: ClientFamily,
        config: ClientConfig,
        definitions: AppDefinitions,
        code: AppCode,
    ) -> CheckedClient {
        CheckedClient {
            family,
            config,
            definitions: Arc::new(definitions),
            code: Arc::new(code),
        }
    }

    /// Checked inputs for a test that creates a client without the rules of
    /// the check.
    #[cfg(test)]
    pub(crate) fn for_test(
        family: ClientFamily,
        config: ClientConfig,
        definitions: AppDefinitions,
        code: AppCode,
    ) -> CheckedClient {
        CheckedClient::new(family, config, definitions, code)
    }

    /// The client family.
    pub fn family(&self) -> ClientFamily {
        self.family
    }

    /// The checked configuration.
    pub fn config(&self) -> &ClientConfig {
        &self.config
    }

    /// The registration data of the app.
    pub fn definitions(&self) -> &Arc<AppDefinitions> {
        &self.definitions
    }

    /// The host code of the app.
    pub fn code(&self) -> &Arc<AppCode> {
        &self.code
    }
}
