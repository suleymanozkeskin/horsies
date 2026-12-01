//! Schema install and schema status.
//!
//! - Install reads the stored release line, applies the embedded migrations
//!   once per handle, checks the version and runs the startup coverage pass
//!   of the handle's request (`PostgresBroker::ensure_schema_initialized`); a
//!   handle built with `OBSERVE_ONLY` or `ASSUME_INITIALIZED` runs no schema
//!   statement, and reads only the release line.
//! - Status is the web schema gate's read: the version that the last
//!   successful migration reached, against the version this core expects. A
//!   database that cannot be read answers `UNKNOWN`, as the gate does.

use horsies_core::manifest::SchemaMode;
use horsies_core::web::{SchemaProbe, SchemaState, SchemaStatus};
use horsies_core::{expected_schema_version, BrokerError, DatabaseOperationError};
use pyo3::prelude::*;
use pyo3::IntoPyObjectExt;

use crate::handle::BrokerConnection;
use crate::records::BrokerFailure;

/// The subject of the exception of a failed install.
const INSTALL_SUBJECT: &str = "install_schema";

/// The migrations ran, and the database is at `version`.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SchemaInstalled {
    pub version: i64,
}

/// The handle was built with the `OBSERVE_ONLY` or the `ASSUME_INITIALIZED`
/// schema mode, so the install ran nothing.
#[pyclass(module = "horsies._core", frozen)]
#[derive(Clone, Debug)]
pub struct SchemaInstallNotRun {}

/// The schema state of the database.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SchemaStatusRecord {
    /// `MATCH`, `MISMATCH`, `ABSENT`, `ZERO_X` or `UNKNOWN`.
    pub state: String,
    /// The stored version, when the database has one.
    pub version: Option<i64>,
    /// The version this core expects.
    pub expected_version: i64,
}

impl From<SchemaStatus> for SchemaStatusRecord {
    fn from(status: SchemaStatus) -> Self {
        let state = match status.state {
            SchemaState::Match => "MATCH",
            SchemaState::Mismatch => "MISMATCH",
            SchemaState::Absent => "ABSENT",
            SchemaState::ZeroX => "ZERO_X",
            SchemaState::Unknown => "UNKNOWN",
        };
        Self {
            state: state.to_owned(),
            version: status.version,
            expected_version: status.expected_version,
        }
    }
}

/// The outcome of one install.
pub enum InstallOutcome {
    Installed(SchemaInstalled),
    NotRun(SchemaInstallNotRun),
    Failed(BrokerFailure),
}

impl<'py> IntoPyObject<'py> for InstallOutcome {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Installed(installed) => installed.into_bound_py_any(py),
            Self::NotRun(not_run) => not_run.into_bound_py_any(py),
            Self::Failed(failure) => failure.into_bound_py_any(py),
        }
    }
}

/// Install the schema through the handle's broker: the read of the stored
/// release line, the migrations, then the startup coverage pass. Writes. A
/// handle of `OBSERVE_ONLY` or `ASSUME_INITIALIZED` reads the release line
/// only. The broker keeps a success, so a second install on the same handle
/// runs nothing.
pub async fn install_operation(connection: BrokerConnection) -> InstallOutcome {
    let installed = match connection.broker().await {
        Ok(broker) => broker.ensure_schema_initialized().await,
        Err(error) => Err(error),
    };
    install_outcome(installed, connection.schema_mode())
}

/// The outcome of an install that ended with `installed`, for a handle of
/// `mode`. Pure.
///
/// - A failure (a refusal of the stored release line, a database that
///   cannot be reached, a refused schema): `SCHEMA_INIT_FAILED`, in every
///   mode.
/// - A success of `OBSERVE_ONLY` or `ASSUME_INITIALIZED`: not run (the line
///   admitted the handle; no schema statement ran).
/// - A success of `MIGRATE_AND_VALIDATE`: installed at this core's version.
fn install_outcome(installed: Result<(), BrokerError>, mode: SchemaMode) -> InstallOutcome {
    match (installed, mode) {
        (Err(error), _) => InstallOutcome::Failed(BrokerFailure::of_operation_error(
            INSTALL_SUBJECT,
            DatabaseOperationError::schema_init_failed(error),
        )),
        (Ok(()), SchemaMode::ObserveOnly | SchemaMode::AssumeInitialized) => {
            InstallOutcome::NotRun(SchemaInstallNotRun {})
        }
        (Ok(()), SchemaMode::MigrateAndValidate) => InstallOutcome::Installed(SchemaInstalled {
            version: expected_schema_version(),
        }),
    }
}

/// Read the schema state. Reads only; never fails: a database that cannot
/// be reached or read is `UNKNOWN`, and the cause is logged.
pub async fn schema_status_operation(connection: BrokerConnection) -> SchemaStatusRecord {
    let broker = match connection.broker().await {
        Ok(broker) => broker,
        Err(error) => {
            tracing::warn!(error = %error, "schema status: the broker could not connect");
            return SchemaStatusRecord::from(SchemaStatus {
                state: SchemaState::Unknown,
                version: None,
                expected_version: expected_schema_version(),
            });
        }
    };
    SchemaStatusRecord::from(SchemaProbe::new(broker).status().await)
}

#[cfg(test)]
mod tests {
    use horsies_core::DatabaseErrorCode;

    use super::*;

    /// The failure of an install as its code and its retry flag.
    fn failed(outcome: InstallOutcome) -> (DatabaseErrorCode, bool) {
        match outcome {
            InstallOutcome::Failed(failure) => {
                assert_eq!(failure.subject, INSTALL_SUBJECT);
                (failure.error.code(), failure.error.retryable())
            }
            InstallOutcome::Installed(_) => panic!("expected a failure, got an install"),
            InstallOutcome::NotRun(_) => panic!("expected a failure, got not run"),
        }
    }

    /// A handle that installs nothing reads the release line: a failure of
    /// that read (here a line that changed during the check; a release line
    /// refusal has no constructor outside the core) or a database that
    /// cannot be reached fails the install with `SCHEMA_INIT_FAILED`, with
    /// the retry flag of the cause, where it answered not run before.
    #[test]
    fn an_observing_install_that_the_line_read_failed_is_schema_init_failed() {
        for mode in [SchemaMode::ObserveOnly, SchemaMode::AssumeInitialized] {
            assert_eq!(
                failed(install_outcome(Err(BrokerError::ReleaseLineChanged), mode,)),
                (DatabaseErrorCode::SchemaInitFailed, true),
                "{mode:?}"
            );
            assert_eq!(
                failed(install_outcome(
                    Err(BrokerError::ConnectionFailed(
                        "connection refused".to_owned()
                    )),
                    mode,
                )),
                (DatabaseErrorCode::SchemaInitFailed, true),
                "{mode:?}"
            );
        }
    }

    /// A handle that installs nothing and that the line admitted answers
    /// not run; an installing handle answers installed.
    #[test]
    fn an_admitted_install_answers_by_its_mode() {
        for mode in [SchemaMode::ObserveOnly, SchemaMode::AssumeInitialized] {
            assert!(
                matches!(install_outcome(Ok(()), mode), InstallOutcome::NotRun(_)),
                "{mode:?}"
            );
        }
        match install_outcome(Ok(()), SchemaMode::MigrateAndValidate) {
            InstallOutcome::Installed(installed) => {
                assert_eq!(installed.version, expected_schema_version());
            }
            InstallOutcome::NotRun(_) | InstallOutcome::Failed(_) => {
                panic!("an installing handle that succeeded is installed")
            }
        }
    }
}
