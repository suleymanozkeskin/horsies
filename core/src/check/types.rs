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

use std::num::NonZeroU32;
use std::sync::Arc;

use crate::broker::client_family::ClientFamily;
use crate::broker::terminalization::truncate_utf8_to_bytes;
use crate::check::blueprint::BuiltBlueprint;
use crate::check::client_problem::ClientCheckProblem;
use crate::check::declared::DeclaredDefinitions;
use crate::check::defaults::DefinitionDefaults;
use crate::check::inputs::{DurableBodyScan, RecordUnionDeclaration};
use crate::check::problem_code::CheckProblemCode;
use crate::client::{ClientConfig, ClientConfigData, ConfigSites};
use crate::host::AppCode;
use crate::refusal::text::TRUNCATION_MARK;
use crate::worker::from_manifest::AppDefinitions;

/// The most bytes of the subject or the detail of a problem.
pub const CHECK_TEXT_MAXIMUM_BYTES: usize = 1_024;

/// The most bytes of the remedy of a check problem code.
pub const CHECK_REMEDY_MAXIMUM_BYTES: usize = 240;

/// The most problems that one check lists.
pub const CHECK_PROBLEM_LIST_MAXIMUM: usize = 10_000;

/// A text of a problem: at most [`CHECK_TEXT_MAXIMUM_BYTES`] bytes. A longer
/// text is cut on a character boundary and ends with the truncation mark.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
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

/// A place in a source file of the user's program. `file` is the path as the
/// language reports it, made relative to the working directory when it is
/// absolute and inside it, with `/` separators and never a URL. `line` and
/// `column` count from 1.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SourceLocation {
    file: CheckText,
    line: NonZeroU32,
    column: NonZeroU32,
}

/// Why a source location is refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SourceLocationRefused {
    /// The file text is empty.
    #[error("a source location names a file")]
    EmptyFile,
    /// The line number is zero.
    #[error("a source location has a line number of 1 or more")]
    ZeroLine,
    /// The column number is zero.
    #[error("a source location has a column number of 1 or more")]
    ZeroColumn,
}

impl SourceLocation {
    /// The location of `file` at `line` and `column` (each from 1). Pure.
    ///
    /// Errors: [`SourceLocationRefused`] for an empty file or a zero line or
    /// column.
    pub fn new(file: &str, line: u32, column: u32) -> Result<Self, SourceLocationRefused> {
        if file.is_empty() {
            return Err(SourceLocationRefused::EmptyFile);
        }
        let line = NonZeroU32::new(line).ok_or(SourceLocationRefused::ZeroLine)?;
        let column = NonZeroU32::new(column).ok_or(SourceLocationRefused::ZeroColumn)?;
        Ok(Self {
            file: CheckText::new(file),
            line,
            column,
        })
    }

    /// The file path text.
    pub fn file(&self) -> &str {
        self.file.as_str()
    }

    /// The line number, from 1.
    pub const fn line(&self) -> u32 {
        self.line.get()
    }

    /// The column number, from 1.
    pub const fn column(&self) -> u32 {
        self.column.get()
    }
}

/// Why a problem has no place in the user's source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum NoSourceCause {
    /// A setting of the database server.
    ServerSetting,
    /// A fact of live workers or runs.
    RuntimeState,
    /// A definition that this build no longer declares.
    RemovedFromThisBuild,
    /// A setting of the build (the Cargo panic strategy).
    BuildSetting,
    /// The client could not read the site (a definition made by generated
    /// code, a body with no source, a runtime with no call sites).
    NotCaptured,
}

impl NoSourceCause {
    /// Every cause, in the order of the catalog.
    pub const ALL: [NoSourceCause; 5] = [
        NoSourceCause::ServerSetting,
        NoSourceCause::RuntimeState,
        NoSourceCause::RemovedFromThisBuild,
        NoSourceCause::BuildSetting,
        NoSourceCause::NotCaptured,
    ];

    /// The wire text of the cause. Pure.
    pub const fn as_text(self) -> &'static str {
        match self {
            NoSourceCause::ServerSetting => "SERVER_SETTING",
            NoSourceCause::RuntimeState => "RUNTIME_STATE",
            NoSourceCause::RemovedFromThisBuild => "REMOVED_FROM_THIS_BUILD",
            NoSourceCause::BuildSetting => "BUILD_SETTING",
            NoSourceCause::NotCaptured => "NOT_CAPTURED",
        }
    }

    /// The words that the `-->` line gives for the cause. Pure.
    pub const fn explanation(self) -> &'static str {
        match self {
            NoSourceCause::ServerSetting => "a setting of the database server",
            NoSourceCause::RuntimeState => "a fact of live workers or runs",
            NoSourceCause::RemovedFromThisBuild => {
                "a definition that this build no longer declares"
            }
            NoSourceCause::BuildSetting => "a setting of the build",
            NoSourceCause::NotCaptured => "the client could not read the site",
        }
    }
}

/// A problem with no place in the user's source; `cause` says why. The
/// subject names what the problem is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NoSourceLocation {
    cause: NoSourceCause,
}

impl NoSourceLocation {
    /// The location of `cause`. Pure.
    pub const fn new(cause: NoSourceCause) -> Self {
        Self { cause }
    }

    /// Why the problem has no source location.
    pub const fn cause(self) -> NoSourceCause {
        self.cause
    }
}

/// Where a problem is in the user's source, or why it has no source location.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ProblemLocation {
    /// The place in a source file where the user changes the code.
    AtSource(SourceLocation),
    /// No place in the source; the cause says why. The subject names what the
    /// problem is about.
    NoSource(NoSourceCause),
}

impl ProblemLocation {
    /// The location at `source`. Pure.
    pub const fn at_source(source: SourceLocation) -> Self {
        Self::AtSource(source)
    }

    /// The location with no source and `cause`. Pure.
    pub const fn no_source(cause: NoSourceCause) -> Self {
        Self::NoSource(cause)
    }

    /// The source location, or none when the problem has no source.
    pub const fn source(&self) -> Option<&SourceLocation> {
        match self {
            Self::AtSource(source) => Some(source),
            Self::NoSource(_) => None,
        }
    }

    /// The cause of a problem with no source.
    pub const fn no_source_cause(&self) -> Option<NoSourceCause> {
        match self {
            Self::AtSource(_) => None,
            Self::NoSource(cause) => Some(*cause),
        }
    }
}

/// The site of a declared definition as its client captured it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DefinitionSite {
    /// The client read the site of the definition.
    Captured(SourceLocation),
    /// The client could not read the site.
    NotCaptured,
}

impl DefinitionSite {
    /// The location of the definition site. Pure.
    pub fn location(&self) -> ProblemLocation {
        match self {
            Self::Captured(source) => ProblemLocation::AtSource(source.clone()),
            Self::NotCaptured => ProblemLocation::NoSource(NoSourceCause::NotCaptured),
        }
    }

    /// Whether the site was captured.
    pub const fn is_captured(&self) -> bool {
        matches!(self, Self::Captured(_))
    }

    /// The source location, or none when the site was not captured.
    pub const fn source(&self) -> Option<&SourceLocation> {
        match self {
            Self::Captured(source) => Some(source),
            Self::NotCaptured => None,
        }
    }
}

/// One problem or finding of a check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckProblem {
    pub code: CheckProblemCode,
    pub severity: CheckSeverity,
    pub subject: CheckText,
    pub detail: CheckText,
    pub location: ProblemLocation,
}

impl CheckProblem {
    /// The problem `code` of `severity` about `subject`, with its `detail` and
    /// `location`. Pure.
    pub fn new(
        code: CheckProblemCode,
        severity: CheckSeverity,
        subject: &str,
        detail: &str,
        location: ProblemLocation,
    ) -> Self {
        Self {
            code,
            severity,
            subject: CheckText::new(subject),
            detail: CheckText::new(detail),
            location,
        }
    }

    /// The suggested fix of the problem, derived from its code. Pure.
    pub const fn remedy(&self) -> &'static str {
        self.code.remedy()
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
    declared: Arc<DeclaredDefinitions>,
    config_sites: ConfigSites,
    config_findings: Vec<CheckProblem>,
}

impl CheckedClient {
    /// The checked inputs. Visible to the check only.
    pub(in crate::check) fn new(
        family: ClientFamily,
        config: ClientConfig,
        definitions: AppDefinitions,
        code: AppCode,
        declared: DeclaredDefinitions,
        config_sites: ConfigSites,
        config_findings: Vec<CheckProblem>,
    ) -> CheckedClient {
        CheckedClient {
            family,
            config,
            definitions: Arc::new(definitions),
            code: Arc::new(code),
            declared: Arc::new(declared),
            config_sites,
            config_findings,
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
        let declared = DeclaredDefinitions::widened_for_test(&definitions);
        CheckedClient::new(
            family,
            config,
            definitions,
            code,
            declared,
            ConfigSites::not_captured(),
            Vec::new(),
        )
    }

    /// The findings of the check of the config: each has the severity
    /// [`CheckSeverity::Finding`]. The answer of `create` does not hold them;
    /// the command `check` lists them, and the start of a worker logs them.
    pub fn config_findings(&self) -> &[CheckProblem] {
        &self.config_findings
    }

    /// The declared definitions of the build, with their sites. Visible to the
    /// live check.
    pub(crate) fn declared_definitions(&self) -> &DeclaredDefinitions {
        &self.declared
    }

    /// The sites of the configuration parts of the build. Visible to the live
    /// check.
    pub(crate) fn config_sites(&self) -> &ConfigSites {
        &self.config_sites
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
