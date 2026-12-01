//! Schema install and schema status.
//!
//! - Install runs the schema step of the handle now
//!   (`CoreConnection::install_schema`): the release line read, the
//!   migrations once per handle, the version check and the startup coverage
//!   pass of the handle's request; a handle built with `OBSERVE_ONLY` or
//!   `ASSUME_INITIALIZED` runs no schema statement, and reads only the
//!   release line.
//! - Status is the web schema gate's read: the version that the last
//!   successful migration reached, against the version this core expects. A
//!   database that cannot be read answers `UNKNOWN`, as the gate does.

use horsies_core::expected_schema_version;
use horsies_core::handle::SchemaInstall;
use horsies_core::web::{SchemaProbe, SchemaState, SchemaStatus};
use pyo3::prelude::*;
use pyo3::IntoPyObjectExt;

use crate::handle::BrokerConnection;
use crate::records::BrokerFailure;

/// The subject of the exception of a failed install.
const INSTALL_SUBJECT: &str = "install_schema";

/// The migrations ran, and the database is at `version`.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SchemaInstalledRecord {
    pub version: i64,
}

/// The handle was built with the `OBSERVE_ONLY` or the `ASSUME_INITIALIZED`
/// schema mode, so the install ran nothing.
#[pyclass(module = "horsies._core", frozen)]
#[derive(Clone, Debug)]
pub struct SchemaInstallNotRunRecord {}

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
    Installed(SchemaInstalledRecord),
    NotRun(SchemaInstallNotRunRecord),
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

/// Run the schema step of the handle now (`CoreConnection::install_schema`).
/// Writes in `MIGRATE_AND_VALIDATE`; a handle of `OBSERVE_ONLY` or
/// `ASSUME_INITIALIZED` reads the release line only. The broker keeps a
/// success, so a second install on the same handle runs nothing.
pub async fn install_operation(connection: BrokerConnection) -> InstallOutcome {
    install_outcome(connection.lazy_handle().install_schema().await)
}

/// The Python record of the answer `answered` of the core's install. Pure.
///
/// - Installed: `SchemaInstalledRecord` with the version.
/// - Not run: `SchemaInstallNotRunRecord`.
/// - A failure: the generated class of the core's error
///   (`SCHEMA_INIT_FAILED`, or a release line refusal of its own class).
fn install_outcome(
    answered: Result<SchemaInstall, horsies_core::DatabaseOperationError>,
) -> InstallOutcome {
    match answered {
        Ok(SchemaInstall::Installed { version }) => {
            InstallOutcome::Installed(SchemaInstalledRecord { version })
        }
        Ok(SchemaInstall::NotRun) => InstallOutcome::NotRun(SchemaInstallNotRunRecord {}),
        Err(error) => {
            InstallOutcome::Failed(BrokerFailure::of_operation_error(INSTALL_SUBJECT, error))
        }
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
    use horsies_core::{BrokerError, DatabaseErrorCode, DatabaseOperationError};

    use super::*;

    /// Each answer of the core's install is its record; a failure keeps the
    /// core's class, with the subject of the install.
    #[test]
    fn each_answer_of_the_core_install_is_its_record() {
        match install_outcome(Ok(SchemaInstall::Installed { version: 1021 })) {
            InstallOutcome::Installed(installed) => assert_eq!(installed.version, 1021),
            InstallOutcome::NotRun(_) | InstallOutcome::Failed(_) => {
                panic!("an install is installed")
            }
        }
        assert!(matches!(
            install_outcome(Ok(SchemaInstall::NotRun)),
            InstallOutcome::NotRun(_)
        ));
        let failed = DatabaseOperationError::schema_install_failed(BrokerError::ConnectionFailed(
            "connection refused".to_owned(),
        ));
        match install_outcome(Err(failed)) {
            InstallOutcome::Failed(failure) => {
                assert_eq!(failure.subject, INSTALL_SUBJECT);
                assert_eq!(failure.error.code(), DatabaseErrorCode::SchemaInitFailed);
                assert!(failure.error.retryable());
            }
            InstallOutcome::Installed(_) | InstallOutcome::NotRun(_) => {
                panic!("a failure is a failure")
            }
        }
    }
}
