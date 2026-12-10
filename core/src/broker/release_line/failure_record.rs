//! A migration failure that a release-line advance records on
//! `horsies_release_line`, as a refusal names it
//! ([`crate::broker::release_line::ReleaseLineMigrationFailed`]).

use std::fmt;

use crate::SqlStateCode;

/// The longest text of a recorded refused migration: the column CHECK of
/// `horsies_release_line.migration_failure`.
pub(crate) const MIGRATION_FAILURE_TEXT_MAX_CHARS: usize = 1024;

/// A migration that the server refused with a permanent SQLSTATE, as the
/// stored line records it. Frozen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MigrationFailure {
    version: i64,
    sqlstate: SqlStateCode,
    failure: String,
}

impl MigrationFailure {
    /// The failure of migration `version` that the server refused with
    /// `sqlstate`: the text of `failure`, cut to
    /// [`MIGRATION_FAILURE_TEXT_MAX_CHARS`] characters. Pure.
    #[allow(dead_code)]
    pub(crate) fn of_refusal(version: i64, sqlstate: SqlStateCode, failure: &str) -> Self {
        Self {
            version,
            sqlstate,
            failure: failure
                .chars()
                .take(MIGRATION_FAILURE_TEXT_MAX_CHARS)
                .collect(),
        }
    }

    /// The failure of the columns of a stored record. Pure.
    pub(crate) fn of_stored(version: i64, sqlstate: SqlStateCode, failure: String) -> Self {
        Self {
            version,
            sqlstate,
            failure,
        }
    }

    pub(crate) fn version(&self) -> i64 {
        self.version
    }

    pub(crate) fn sqlstate(&self) -> SqlStateCode {
        self.sqlstate
    }

    pub(crate) fn failure(&self) -> &str {
        &self.failure
    }
}

impl fmt::Display for MigrationFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "schema migration {} was refused with SQLSTATE {}: {}",
            self.version, self.sqlstate, self.failure
        )
    }
}
