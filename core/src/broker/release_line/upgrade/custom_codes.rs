//! What the custom-code check of the run-table migration finds: the stored
//! custom codes whose text is the new text of a renamed built-in code, and
//! the attempt archives that the check cannot read. `horsies upgrade` runs
//! the check read-only before any write
//! ([`super::UpgradeError::CustomCodesNamedAsBuiltIn`]).

use std::fmt;
use std::num::NonZeroU64;

use crate::core::task::BuiltInTaskCode;

/// A place that the custom-code check reads: one table and column, by the
/// names before the run-table migration. The places are the places of the
/// query between the custom-code query marker lines of that migration
/// (`tools/run-tables-migration/stored_codes.py` writes the query).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CustomCodePlace {
    /// `horsies_workflows.result`: the code of each task result envelope.
    RunResult,
    /// `horsies_workflows.error`: the code of the run error.
    RunError,
    /// `horsies_workflow_tasks.result`: the code of each task result envelope.
    NodeResult,
    /// `horsies_workflow_tasks.task_options`: each `retry_for` element.
    NodeTaskOptions,
    /// `horsies_tasks.input`: the code of each task result envelope.
    TaskInput,
    /// `horsies_tasks.task_options`: each `retry_for` element.
    TaskOptions,
    /// `horsies_task_attempts.error_code`.
    AttemptErrorCode,
    /// `horsies_workflow_phase2_quarantine.result_payload`: the code of each
    /// task result envelope.
    QuarantineResult,
    /// `horsies_task_history.error_code`.
    HistoryErrorCode,
    /// `horsies_task_history.result_payload`: the code of each task result
    /// envelope.
    HistoryResult,
    /// `horsies_task_history.attempt_snapshot`: the code of each attempt of
    /// an attempt archive.
    HistoryAttemptSnapshot,
    /// `horsies_task_history.rerun_input_inline`: each `retry_for` element.
    HistoryRerunInput,
}

impl CustomCodePlace {
    /// Every place, in the order of the query.
    pub const ALL: [Self; 12] = [
        Self::RunResult,
        Self::RunError,
        Self::NodeResult,
        Self::NodeTaskOptions,
        Self::TaskInput,
        Self::TaskOptions,
        Self::AttemptErrorCode,
        Self::QuarantineResult,
        Self::HistoryErrorCode,
        Self::HistoryResult,
        Self::HistoryAttemptSnapshot,
        Self::HistoryRerunInput,
    ];

    /// The table and the column of the place, as the query names it. Pure.
    pub const fn column(self) -> &'static str {
        match self {
            Self::RunResult => "horsies_workflows.result",
            Self::RunError => "horsies_workflows.error",
            Self::NodeResult => "horsies_workflow_tasks.result",
            Self::NodeTaskOptions => "horsies_workflow_tasks.task_options",
            Self::TaskInput => "horsies_tasks.input",
            Self::TaskOptions => "horsies_tasks.task_options",
            Self::AttemptErrorCode => "horsies_task_attempts.error_code",
            Self::QuarantineResult => "horsies_workflow_phase2_quarantine.result_payload",
            Self::HistoryErrorCode => "horsies_task_history.error_code",
            Self::HistoryResult => "horsies_task_history.result_payload",
            Self::HistoryAttemptSnapshot => "horsies_task_history.attempt_snapshot",
            Self::HistoryRerunInput => "horsies_task_history.rerun_input_inline",
        }
    }

    /// The place whose [`column`](Self::column) is `column`; `None` when no
    /// place has that text. Pure.
    pub(crate) fn of_column(column: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|place| place.column() == column)
    }
}

impl fmt::Display for CustomCodePlace {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.column())
    }
}

/// A custom code of the stored rows whose text is the text of a built-in
/// code of this build, at one place. Frozen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldCustomCode {
    /// Where the check found the code.
    pub place: CustomCodePlace,
    /// The built-in code whose text the custom code has.
    pub code: BuiltInTaskCode,
    /// The number of rows at `place` that hold the code.
    pub rows: NonZeroU64,
}

/// The attempt archives of one version that the check does not read, in
/// `horsies_task_history.attempt_snapshot`. The check reads the versions 1
/// and 2, the versions that the writers write; an archive of another version
/// can hold a custom code that the check cannot see. Frozen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnreadAttemptArchive {
    /// The stored `attempt_archive_version`.
    pub version: i16,
    /// The number of history rows with an archive of this version.
    pub rows: NonZeroU64,
}

/// One finding of the custom-code check. Each one stops the run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CustomCodeFinding {
    /// A stored custom code has the text of a built-in code of this build.
    Held(HeldCustomCode),
    /// Attempt archives of a version that the check does not read.
    UnreadAttemptArchive(UnreadAttemptArchive),
}

impl fmt::Display for CustomCodeFinding {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Held(held) => write!(
                formatter,
                "{} in {} ({} rows)",
                held.code, held.place, held.rows
            ),
            Self::UnreadAttemptArchive(archive) => write!(
                formatter,
                "attempt archive version {}, which the check does not read, in {} ({} rows)",
                archive.version,
                CustomCodePlace::HistoryAttemptSnapshot,
                archive.rows
            ),
        }
    }
}

/// The findings of one custom-code check: at least one, in the order of
/// the query (by place, then by code, then by archive version). Frozen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustomCodeFindings {
    first: CustomCodeFinding,
    rest: Vec<CustomCodeFinding>,
}

impl CustomCodeFindings {
    /// The findings of `findings`, in their order; `None` when `findings` is
    /// empty. Pure.
    pub(crate) fn of(findings: Vec<CustomCodeFinding>) -> Option<Self> {
        let mut findings = findings.into_iter();
        let first = findings.next()?;
        Some(Self {
            first,
            rest: findings.collect(),
        })
    }

    /// Each finding, in order. Pure.
    pub fn iter(&self) -> impl Iterator<Item = &CustomCodeFinding> {
        std::iter::once(&self.first).chain(self.rest.iter())
    }
}

impl fmt::Display for CustomCodeFindings {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let texts: Vec<String> = self.iter().map(ToString::to_string).collect();
        formatter.write_str(&texts.join("; "))
    }
}
