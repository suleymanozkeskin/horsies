//! Schema install and schema status.
//!
//! - Install is the core's schema step of the handle
//!   (`CoreConnection::install_schema`): it reads the stored release line,
//!   applies the embedded migrations once per handle and runs the coverage
//!   pass of the handle's request. A handle of the `OBSERVE_ONLY` or the
//!   `ASSUME_INITIALIZED` mode runs no schema statement, and reads only the
//!   release line. The core gives the answer and the error; the bridge
//!   converts them.
//! - Status is the web schema gate's read: the version that the last
//!   successful migration reached, against the version this core expects. A
//!   database that cannot be read answers `UNKNOWN`, as the gate does.

use horsies_core::handle::SchemaInstall;
use horsies_core::web::{SchemaProbe, SchemaState, SchemaStatus};
use horsies_core::{expected_schema_version, DatabaseOperationError};
use napi::bindgen_prelude::BigInt;
use napi_derive::napi;

use crate::handle::core_handle::BrokerConnection;
use crate::values::boundary::bigint_of_i64;
use crate::values::catalog_values::RawCatalogError;

/// The subject of the cause of a failed install.
const INSTALL_SUBJECT: &str = "install_schema";

/// How one install ended.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstallOutcome {
    /// The migrations ran, and the database is at `version`.
    Installed { version: BigInt },
    /// The schema mode of the manifest runs no install; the stored release
    /// line admitted the handle.
    NotRun,
    /// The catalog value of the core's `DatabaseOperationError`:
    /// `RELEASE_LINE_NOT_YET_ADVANCED`, `RELEASE_LINE_NEWER` or
    /// `RELEASE_LINE_SUPERSEDED` when the stored release line refused the
    /// build, `RELEASE_LINE_MIGRATION_FAILED` when it records a failed
    /// migration of the advance, else `SCHEMA_INIT_FAILED`.
    Failed { error: RawCatalogError },
}

/// The schema state of a database.
#[napi(string_enum = "UPPER_SNAKE")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaStateName {
    Match,
    Mismatch,
    Absent,
    /// A horsies 0.x schema, which this build neither reads nor upgrades.
    ZeroX,
    /// The database could not be reached or read.
    Unknown,
}

/// The stored version of a database.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoredVersion {
    Stored {
        version: BigInt,
    },
    /// The database holds no version: no schema, or it could not be read.
    NoVersion,
}

/// The schema state of the database, against the version this core
/// expects.
#[napi(object, object_from_js = false)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaStatusRecord {
    pub state: SchemaStateName,
    pub stored: StoredVersion,
    pub expected_version: BigInt,
}

impl From<SchemaStatus> for SchemaStatusRecord {
    fn from(status: SchemaStatus) -> Self {
        Self {
            state: match status.state {
                SchemaState::Match => SchemaStateName::Match,
                SchemaState::Mismatch => SchemaStateName::Mismatch,
                SchemaState::Absent => SchemaStateName::Absent,
                SchemaState::ZeroX => SchemaStateName::ZeroX,
                SchemaState::Unknown => SchemaStateName::Unknown,
            },
            stored: match status.version {
                Some(version) => StoredVersion::Stored {
                    version: bigint_of_i64(version),
                },
                None => StoredVersion::NoVersion,
            },
            expected_version: bigint_of_i64(status.expected_version),
        }
    }
}

/// Install the schema: the core's schema step of the handle
/// (`CoreConnection::install_schema`). Writes in `MIGRATE_AND_VALIDATE`; a
/// handle of `OBSERVE_ONLY` or `ASSUME_INITIALIZED` reads the release line
/// only. The broker keeps a success, so a second install on the same handle
/// runs nothing and answers the same.
pub async fn install_operation(connection: BrokerConnection) -> InstallOutcome {
    install_outcome(connection.lazy_handle().install_schema().await)
}

/// The outcome of the core's answer `installed`. Pure.
///
/// - `Installed { version }` and `NotRun` keep their facts.
/// - A failure is the catalog value of the core's error, under the subject
///   `install_schema`.
fn install_outcome(installed: Result<SchemaInstall, DatabaseOperationError>) -> InstallOutcome {
    match installed {
        Ok(SchemaInstall::Installed { version }) => InstallOutcome::Installed {
            version: bigint_of_i64(version),
        },
        Ok(SchemaInstall::NotRun) => InstallOutcome::NotRun,
        Err(error) => InstallOutcome::Failed {
            error: RawCatalogError::of(INSTALL_SUBJECT, &error),
        },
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
    use horsies_core::{BrokerError, LineStage, StoredLine, RELEASE_LINE};

    use super::*;

    /// An installed answer keeps the version that the core gives: a version
    /// other than this build's, so the conversion cannot read its own.
    #[test]
    fn an_installed_answer_keeps_its_version() {
        let version = expected_schema_version() - 1;
        assert_eq!(
            install_outcome(Ok(SchemaInstall::Installed { version })),
            InstallOutcome::Installed {
                version: bigint_of_i64(version),
            }
        );
    }

    /// A schema mode that runs no install answers not run.
    #[test]
    fn a_not_run_answer_is_not_run() {
        assert_eq!(
            install_outcome(Ok(SchemaInstall::NotRun)),
            InstallOutcome::NotRun
        );
    }

    /// Each failure of the core is the catalog value of that error, with its
    /// own class: the release line refusals are not `SCHEMA_INIT_FAILED`.
    #[test]
    fn a_failed_install_is_the_catalog_value_of_the_core_error() {
        let cases = [
            (
                DatabaseOperationError::ReleaseLineNotYetAdvanced {
                    message: "not yet admitted".to_owned(),
                    stored: StoredLine::NoSchema,
                    own_line: RELEASE_LINE,
                },
                "DatabaseReleaseLineNotYetAdvanced",
            ),
            (
                DatabaseOperationError::ReleaseLineNewer {
                    message: "newer".to_owned(),
                    stored: StoredLine::Stage(LineStage::Settled { line: RELEASE_LINE }),
                    own_line: RELEASE_LINE,
                },
                "DatabaseReleaseLineNewer",
            ),
            (
                DatabaseOperationError::ReleaseLineSuperseded {
                    message: "superseded".to_owned(),
                    own_line: RELEASE_LINE,
                    to_line: RELEASE_LINE,
                },
                "DatabaseReleaseLineSuperseded",
            ),
            (
                DatabaseOperationError::ReleaseLineMigrationFailed {
                    message: "migration failed".to_owned(),
                    from_line: RELEASE_LINE,
                    to_line: RELEASE_LINE,
                    own_line: RELEASE_LINE,
                    version: 1031,
                    sqlstate: horsies_core::SqlStateCode::parse("23505").expect("a SQLSTATE"),
                    failure: "duplicate key value".to_owned(),
                    failed_at: chrono::DateTime::UNIX_EPOCH,
                },
                "DatabaseReleaseLineMigrationFailed",
            ),
            (
                DatabaseOperationError::schema_init_failed(BrokerError::ConnectionFailed(
                    "connection refused".to_owned(),
                )),
                "DatabaseOperationFailed",
            ),
        ];
        for (error, class) in cases {
            let expected = RawCatalogError::of(INSTALL_SUBJECT, &error);
            assert_eq!(expected.class, class);
            assert_eq!(
                install_outcome(Err(error)),
                InstallOutcome::Failed { error: expected },
                "{class}"
            );
        }
    }

    #[test]
    fn a_status_with_a_version_keeps_it_as_stored() {
        assert_eq!(
            SchemaStatusRecord::from(SchemaStatus {
                state: SchemaState::Mismatch,
                version: Some(1003),
                expected_version: 1006,
            }),
            SchemaStatusRecord {
                state: SchemaStateName::Mismatch,
                stored: StoredVersion::Stored {
                    version: bigint_of_i64(1003)
                },
                expected_version: bigint_of_i64(1006),
            }
        );
    }

    #[test]
    fn a_status_with_no_version_has_no_version() {
        assert_eq!(
            SchemaStatusRecord::from(SchemaStatus {
                state: SchemaState::Unknown,
                version: None,
                expected_version: 1006,
            })
            .stored,
            StoredVersion::NoVersion
        );
    }

    #[test]
    fn each_schema_state_has_its_name() {
        let cases = [
            (SchemaState::Match, SchemaStateName::Match),
            (SchemaState::Mismatch, SchemaStateName::Mismatch),
            (SchemaState::Absent, SchemaStateName::Absent),
            (SchemaState::ZeroX, SchemaStateName::ZeroX),
            (SchemaState::Unknown, SchemaStateName::Unknown),
        ];
        for (state, name) in cases {
            let record = SchemaStatusRecord::from(SchemaStatus {
                state,
                version: None,
                expected_version: 1006,
            });
            assert_eq!(record.state, name, "{state:?}");
        }
    }
}
