//! The installation id of the database through the core
//! (`PostgresBroker::installation`, `PostgresBroker::reset_installation`).
//!
//! - The read answers `InstallationRecorded`, `InstallationNotRecorded`,
//!   `NoInstallationTable`, or `InstallationQueryFailed`. The handle keeps a
//!   recorded id for its life. Reads only; no schema step.
//! - The reset answers `InstallationReset`, `InstallationCurrentDiffers`,
//!   `InstallationNotRecorded`, `NoInstallationTable`,
//!   `InstallationQueryFailed` (nothing was written) or
//!   `InstallationResetOutcomeUnknown` (the new id may have been
//!   committed). Writes only the installation row; no schema step; no
//!   client family check.

use horsies_core::db::Transience;
use horsies_core::{
    BrokerError, InstallationId, InstallationQueryFailure, InstallationReset as CoreReset,
    RecordedInstallation, ResetAfterFailure,
};
use pyo3::prelude::*;
use pyo3::IntoPyObjectExt;
use uuid::Uuid;

use crate::handle::BrokerConnection;

/// The database stores this installation id.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstallationRecorded {
    pub installation_id: Uuid,
}

/// The installation table holds no row (the row was deleted outside
/// horsies).
#[pyclass(module = "horsies._core", frozen)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstallationNotRecorded {}

/// The database has no installation table: the schema is not installed, or
/// it is older than this build.
#[pyclass(module = "horsies._core", frozen)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NoInstallationTable {}

/// The reset wrote a new id: `previous` is the id the operator named,
/// `current` the id the database stores now.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstallationReset {
    pub previous: Uuid,
    pub current: Uuid,
}

/// The database stores another id than the one the operator named. Nothing
/// was written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstallationCurrentDiffers {
    pub stored: Uuid,
}

/// The handle did not connect, or the statement had no answer. For a reset:
/// nothing was written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstallationQueryFailed {
    pub message: String,
    /// The cause may clear, so a repeat can have an answer.
    pub retryable: bool,
}

/// The reset statement was sent and its answer is lost or unreadable: the
/// new id may have been committed. A repeat of the same reset can answer
/// `InstallationCurrentDiffers` although the first reset wrote; read the id
/// again.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstallationResetOutcomeUnknown {
    pub message: String,
}

/// The outcome of one installation read.
#[derive(Debug, PartialEq, Eq)]
pub enum ReadOutcome {
    Recorded(InstallationRecorded),
    NotRecorded(InstallationNotRecorded),
    NoTable(NoInstallationTable),
    Failed(InstallationQueryFailed),
}

/// The outcome of one installation reset.
#[derive(Debug, PartialEq, Eq)]
pub enum ResetOutcome {
    Reset(InstallationReset),
    CurrentDiffers(InstallationCurrentDiffers),
    NotRecorded(InstallationNotRecorded),
    NoTable(NoInstallationTable),
    Failed(InstallationQueryFailed),
    OutcomeUnknown(InstallationResetOutcomeUnknown),
}

impl<'py> IntoPyObject<'py> for ReadOutcome {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Recorded(record) => record.into_bound_py_any(py),
            Self::NotRecorded(record) => record.into_bound_py_any(py),
            Self::NoTable(record) => record.into_bound_py_any(py),
            Self::Failed(record) => record.into_bound_py_any(py),
        }
    }
}

impl<'py> IntoPyObject<'py> for ResetOutcome {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Reset(record) => record.into_bound_py_any(py),
            Self::CurrentDiffers(record) => record.into_bound_py_any(py),
            Self::NotRecorded(record) => record.into_bound_py_any(py),
            Self::NoTable(record) => record.into_bound_py_any(py),
            Self::Failed(record) => record.into_bound_py_any(py),
            Self::OutcomeUnknown(record) => record.into_bound_py_any(py),
        }
    }
}

/// The record of a failed connect. Pure.
fn connect_failed(error: &BrokerError) -> InstallationQueryFailed {
    InstallationQueryFailed {
        message: error.to_string(),
        retryable: error.is_retryable(),
    }
}

/// The record of a statement with no answer. Pure.
fn query_failed(failure: &InstallationQueryFailure) -> InstallationQueryFailed {
    InstallationQueryFailed {
        message: failure.to_string(),
        retryable: match failure.transience() {
            Transience::Transient => true,
            Transience::Permanent => false,
        },
    }
}

/// The record of a read answer. Pure.
pub fn read_record(answer: Result<RecordedInstallation, InstallationQueryFailure>) -> ReadOutcome {
    match answer {
        Ok(RecordedInstallation::Recorded(id)) => ReadOutcome::Recorded(InstallationRecorded {
            installation_id: id.as_uuid(),
        }),
        Ok(RecordedInstallation::NotRecorded) => {
            ReadOutcome::NotRecorded(InstallationNotRecorded {})
        }
        Ok(RecordedInstallation::NoInstallationTable) => {
            ReadOutcome::NoTable(NoInstallationTable {})
        }
        Err(failure) => ReadOutcome::Failed(query_failed(&failure)),
    }
}

/// The record of a reset answer. Pure.
pub fn reset_record(answer: Result<CoreReset, InstallationQueryFailure>) -> ResetOutcome {
    match answer {
        Ok(CoreReset::Reset { previous, current }) => ResetOutcome::Reset(InstallationReset {
            previous: previous.as_uuid(),
            current: current.as_uuid(),
        }),
        Ok(CoreReset::CurrentDiffers { stored }) => {
            ResetOutcome::CurrentDiffers(InstallationCurrentDiffers {
                stored: stored.as_uuid(),
            })
        }
        Ok(CoreReset::NotRecorded) => ResetOutcome::NotRecorded(InstallationNotRecorded {}),
        Ok(CoreReset::NoInstallationTable) => ResetOutcome::NoTable(NoInstallationTable {}),
        Err(failure) => match failure.reset_state() {
            ResetAfterFailure::NothingChanged => ResetOutcome::Failed(query_failed(&failure)),
            ResetAfterFailure::MayHaveCommitted => {
                ResetOutcome::OutcomeUnknown(InstallationResetOutcomeUnknown {
                    message: failure.to_string(),
                })
            }
        },
    }
}

/// Connect the handle's broker and read the installation.
pub async fn read_installation_operation(connection: BrokerConnection) -> ReadOutcome {
    match connection.broker().await {
        Ok(broker) => read_record(broker.installation().await),
        Err(error) => ReadOutcome::Failed(connect_failed(&error)),
    }
}

/// Connect the handle's broker and reset the installation id from
/// `current`.
pub async fn reset_installation_operation(
    connection: BrokerConnection,
    current: Uuid,
) -> ResetOutcome {
    match connection.broker().await {
        Ok(broker) => reset_record(
            broker
                .reset_installation(InstallationId::from_uuid(current))
                .await,
        ),
        Err(error) => ResetOutcome::Failed(connect_failed(&error)),
    }
}

#[cfg(test)]
mod tests {
    use horsies_core::db::{NotSentCause, StatementFailure};
    use horsies_core::RowDecodeError;

    use super::*;

    const ID: Uuid = Uuid::from_u128(0x0193);
    const OTHER: Uuid = Uuid::from_u128(0x0194);

    fn lost_connection() -> InstallationQueryFailure {
        InstallationQueryFailure::Statement(StatementFailure::NotSent {
            statement: "reset_installation",
            cause: NotSentCause::ConnectionClosed,
        })
    }

    #[test]
    fn each_read_answer_has_its_record() {
        assert_eq!(
            read_record(Ok(RecordedInstallation::Recorded(
                InstallationId::from_uuid(ID)
            ))),
            ReadOutcome::Recorded(InstallationRecorded {
                installation_id: ID
            })
        );
        assert_eq!(
            read_record(Ok(RecordedInstallation::NotRecorded)),
            ReadOutcome::NotRecorded(InstallationNotRecorded {})
        );
        assert_eq!(
            read_record(Ok(RecordedInstallation::NoInstallationTable)),
            ReadOutcome::NoTable(NoInstallationTable {})
        );
        let ReadOutcome::Failed(failed) = read_record(Err(lost_connection())) else {
            panic!("a failure is Failed");
        };
        assert!(failed.retryable);
        assert!(failed.message.contains("reset_installation"), "{failed:?}");
    }

    #[test]
    fn each_reset_answer_has_its_record() {
        assert_eq!(
            reset_record(Ok(CoreReset::Reset {
                previous: InstallationId::from_uuid(ID),
                current: InstallationId::from_uuid(OTHER),
            })),
            ResetOutcome::Reset(InstallationReset {
                previous: ID,
                current: OTHER,
            })
        );
        assert_eq!(
            reset_record(Ok(CoreReset::CurrentDiffers {
                stored: InstallationId::from_uuid(OTHER),
            })),
            ResetOutcome::CurrentDiffers(InstallationCurrentDiffers { stored: OTHER })
        );
        assert_eq!(
            reset_record(Ok(CoreReset::NotRecorded)),
            ResetOutcome::NotRecorded(InstallationNotRecorded {})
        );
        assert_eq!(
            reset_record(Ok(CoreReset::NoInstallationTable)),
            ResetOutcome::NoTable(NoInstallationTable {})
        );
        assert!(matches!(
            reset_record(Err(lost_connection())),
            ResetOutcome::Failed(InstallationQueryFailed {
                retryable: true,
                ..
            })
        ));
    }

    #[test]
    fn a_reset_with_a_lost_answer_is_outcome_unknown_and_a_read_is_failed() {
        let ResetOutcome::OutcomeUnknown(unknown) = reset_record(Err(
            InstallationQueryFailure::RowUndecodable(RowDecodeError::NoRow {
                statement: "reset_installation",
            }),
        )) else {
            panic!("a lost answer is OutcomeUnknown");
        };
        assert!(
            unknown.message.contains("reset_installation"),
            "{unknown:?}"
        );
        assert!(matches!(
            read_record(Err(InstallationQueryFailure::RowUndecodable(
                RowDecodeError::NoRow {
                    statement: "read_installation",
                }
            ))),
            ReadOutcome::Failed(InstallationQueryFailed {
                retryable: false,
                ..
            })
        ));
    }
}
