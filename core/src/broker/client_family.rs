//! The client family record: which client library installed a database.
//!
//! The install writes the one row of `horsies_client_family`; every handle
//! checks it once before its first write. A handle writes only into a
//! database of its own family; a database of another family, or one with
//! no family row, is refused with [`BrokerError::ClientFamilyMismatch`], not
//! retryable. A family row whose value is not a client family is corrupt
//! stored data: it is refused with [`BrokerError::UnknownStoredFamily`], not
//! retryable, and nothing is written. Reads are not checked.
//!
//! A handle that does not install reads the family only after it holds the
//! install lock in share mode ([`admit_family_on`]): an install holds that
//! lock in exclusive mode until after its commit, so a concurrent install is
//! waited out, and a database with no schema `horsies` is a database that
//! was never installed.

use std::time::Duration;

use crate::broker::core_rows::{column, query_in, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::migrations::{
    install_lock_key, is_lock_wait_cause, shared_install_lock_wait, MigrationLockWait,
    SET_LOCAL_LOCK_TIMEOUT,
};
use crate::broker::pools::PoolSettingsError;
use crate::db::{
    CheckoutClass, CorePool, IsolationLevel, NotSentCause, ParameterType, RollbackOutcome,
    StatementFailure, Transaction, Transience, TypedStatement, WorkDeadline, HORSIES_SCHEMA,
};

/// The client library that installed a database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, horsies_core_derive::CodeCatalog)]
#[code_catalog(module = "send_in", values = "equal_text")]
pub enum ClientFamily {
    /// The Python client.
    Python,
    /// The Rust client.
    Rust,
    /// The TypeScript client. The Python and the Rust clients never write
    /// it.
    #[code_catalog(name = "TYPESCRIPT")]
    TypeScript,
}

impl ClientFamily {
    /// The stored value: `PYTHON`, `RUST` or `TYPESCRIPT`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Python => "PYTHON",
            Self::Rust => "RUST",
            Self::TypeScript => "TYPESCRIPT",
        }
    }

    /// Parse a stored value. The CHECK `horsies_client_family_family_known`
    /// holds the column to these three values; `None` for any other text,
    /// with no case folding.
    pub fn parse(stored: &str) -> Option<Self> {
        match stored {
            "PYTHON" => Some(Self::Python),
            "RUST" => Some(Self::Rust),
            "TYPESCRIPT" => Some(Self::TypeScript),
            _ => None,
        }
    }
}

/// What a database records about its family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordedFamily {
    /// The family row exists.
    Recorded(ClientFamily),
    /// The family table has no row: the install stopped before it wrote one.
    NotRecorded,
}

impl std::fmt::Display for RecordedFamily {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Recorded(family) => write!(f, "the {} client", family.as_str()),
            Self::NotRecorded => write!(f, "no client family"),
        }
    }
}

/// The family row holds a value that is not a client family of this build.
/// The CHECK `horsies_client_family_family_known` refuses such a value, so
/// the row or its CHECK was changed outside horsies: the stored data is
/// corrupt. A handle does not install into or write into such a database.
/// Not retryable: the same row meets the same refusal until it is repaired.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "the client family row of this database is corrupt: horsies_client_family.family holds \
     {stored:?}, which is not PYTHON, RUST or TYPESCRIPT"
)]
pub struct UnknownStoredFamily {
    /// The stored text of `horsies_client_family.family`.
    pub stored: String,
}

impl From<UnknownStoredFamily> for BrokerError {
    fn from(unknown: UnknownStoredFamily) -> Self {
        BrokerError::UnknownStoredFamily(unknown)
    }
}

/// The database records another client family than the handle's, or none.
/// Not retryable: the database stays of its family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FamilyMismatch {
    /// What the database records.
    pub stored: RecordedFamily,
    /// The family of the handle.
    pub own: ClientFamily,
}

impl From<FamilyMismatch> for BrokerError {
    fn from(mismatch: FamilyMismatch) -> Self {
        BrokerError::ClientFamilyMismatch {
            stored: mismatch.stored,
            own: mismatch.own,
        }
    }
}

/// Why the family check before a handle's first write could not read the
/// family row. Nothing was written. The check keeps no answer after a
/// failure, so the next write reads the row again.
#[derive(Debug, thiserror::Error)]
pub enum FamilyCheckFailure {
    /// The read of the family row failed on the main core pool. Retryable
    /// when its cause may clear ([`StatementFailure::transience`]).
    #[error("the client-family read failed: {0}")]
    Statement(StatementFailure),
    /// The handle was closed, and its core pools could not be built again:
    /// the connection settings were refused. Not retryable: the same
    /// settings are refused again.
    #[error("the core pools could not be opened again: {0}")]
    PoolsNotReopened(PoolSettingsError),
    /// The `family` column of the row does not decode as text. Not
    /// retryable: the same row meets the same refusal.
    #[error("the client-family row does not decode: {0}")]
    FamilyColumnUndecodable(RowDecodeError),
}

impl FamilyCheckFailure {
    /// Whether the cause may clear, so a repeat of the check can pass.
    pub fn transience(&self) -> Transience {
        match self {
            Self::Statement(failure) => failure.transience(),
            Self::PoolsNotReopened(_) | Self::FamilyColumnUndecodable(_) => Transience::Permanent,
        }
    }
}

impl From<FamilyCheckFailure> for BrokerError {
    fn from(failure: FamilyCheckFailure) -> Self {
        match failure {
            FamilyCheckFailure::Statement(failure) => BrokerError::Statement(failure),
            FamilyCheckFailure::PoolsNotReopened(error) => BrokerError::PoolSettings(error),
            FamilyCheckFailure::FamilyColumnUndecodable(error) => BrokerError::RowDecode(error),
        }
    }
}

/// Why a handle may not write: the database is of another family, its family
/// row holds a value that is not a client family, the database holds no
/// schema `horsies`, an install held the install lock for the whole wait, or
/// the family row could not be read. Nothing was written.
#[derive(Debug)]
pub(crate) enum FamilyCheckError {
    Mismatch(FamilyMismatch),
    UnknownStoredFamily(UnknownStoredFamily),
    /// No schema `horsies` once no install runs: the database was never
    /// installed. Not retryable: an install must run first.
    SchemaMissing,
    /// An install held the install lock in exclusive mode for all of
    /// `waited` (SQLSTATE `55P03`). Retryable: the install ends.
    InstallLockWaitExpired {
        waited: Duration,
    },
    ReadFailed(FamilyCheckFailure),
}

pub(crate) const READ_FAMILY_SQL: &str = "SELECT family FROM horsies.horsies_client_family";

/// The family row of the database ([`READ_FAMILY_SQL`]). No parameter; zero
/// or one row (the table holds one row at most).
pub(crate) static READ_CLIENT_FAMILY: TypedStatement =
    TypedStatement::new("read_client_family", READ_FAMILY_SQL, &[]);

/// Waits for the install lock (`$1`, [`install_lock_key`]) in share mode,
/// to the end of the transaction, bounded by its `lock_timeout`.
static WAIT_FOR_INSTALL_LOCK_SHARED: TypedStatement = TypedStatement::new(
    "wait_for_install_lock_shared",
    "SELECT pg_advisory_xact_lock_shared($1)",
    &[ParameterType::Int8],
);

/// Whether the schema `$1` ([`HORSIES_SCHEMA`]) exists.
static READ_SCHEMA_PRESENT: TypedStatement = TypedStatement::new(
    "read_schema_present",
    "SELECT to_regnamespace($1) IS NOT NULL AS schema_present",
    &[ParameterType::Text],
);

/// Writes `$1` as the family row when the table has none (Python
/// `_INSERT_FAMILY_SQL`). The schema install runs it.
pub(crate) static RECORD_CLIENT_FAMILY: TypedStatement = TypedStatement::new(
    "record_client_family",
    "INSERT INTO horsies.horsies_client_family (only_row, family, recorded_at)
     VALUES (TRUE, $1, now())
     ON CONFLICT (only_row) DO NOTHING",
    &[ParameterType::Text],
);

/// The recorded family of the stored `family` value (`None`: no row). Pure.
///
/// Errors: [`UnknownStoredFamily`] for a stored value that is not `PYTHON`,
/// `RUST` or `TYPESCRIPT`.
pub(crate) fn recorded_family_from(
    stored: Option<String>,
) -> Result<RecordedFamily, UnknownStoredFamily> {
    match stored {
        None => Ok(RecordedFamily::NotRecorded),
        Some(text) => match ClientFamily::parse(&text) {
            Some(family) => Ok(RecordedFamily::Recorded(family)),
            None => Err(UnknownStoredFamily { stored: text }),
        },
    }
}

/// The answer to a recorded family for a handle of family `own`.
pub(crate) fn admit_family(
    recorded: RecordedFamily,
    own: ClientFamily,
) -> Result<(), FamilyMismatch> {
    match recorded {
        RecordedFamily::Recorded(stored) if stored == own => Ok(()),
        RecordedFamily::Recorded(_) | RecordedFamily::NotRecorded => Err(FamilyMismatch {
            stored: recorded,
            own,
        }),
    }
}

/// Reads the family row once on `pool` and admits a handle of family `own`
/// ([`admit_family`]). In one `READ COMMITTED` transaction: waits for the
/// install lock in share mode (at most one unit of caller work,
/// [`shared_install_lock_wait`]), checks that the schema `horsies` exists,
/// reads the family row, and rolls back (it writes nothing; the rollback
/// releases the lock). Bounded by one unit of caller work after the lock
/// wait ([`WorkDeadline::caller_work_after_lock_wait`]).
///
/// Errors: [`FamilyCheckError::Mismatch`] for a database of another family
/// or with no family row; [`FamilyCheckError::UnknownStoredFamily`] for a
/// stored value that is not a family; [`FamilyCheckError::SchemaMissing`]
/// for a database with no schema `horsies`;
/// [`FamilyCheckError::InstallLockWaitExpired`] for an install that held
/// the lock for the whole wait; [`FamilyCheckError::ReadFailed`] with
/// [`FamilyCheckFailure::Statement`] or
/// [`FamilyCheckFailure::FamilyColumnUndecodable`] for a read that failed.
pub(crate) async fn admit_family_on(
    pool: &CorePool,
    own: ClientFamily,
    log: StatementLog,
) -> Result<(), FamilyCheckError> {
    let lock_wait = shared_install_lock_wait(pool.caller_work_bound());
    let deadline =
        WorkDeadline::caller_work_after_lock_wait(lock_wait.duration(), pool.caller_work_bound());
    let mut connection = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            read_failed(StatementFailure::NotSent {
                statement: WAIT_FOR_INSTALL_LOCK_SHARED.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(read_failed)?;
    let read = read_family_after_installs(&mut transaction, lock_wait, log, deadline).await;
    let _rolled_back: RollbackOutcome = transaction.rollback(deadline).await;
    let recorded = recorded_family_from(read?).map_err(FamilyCheckError::UnknownStoredFamily)?;
    admit_family(recorded, own).map_err(FamilyCheckError::Mismatch)
}

/// The statements of [`admit_family_on`] in its open `transaction`: the
/// `lock_timeout` (`lock_wait`), the shared install lock, the schema check
/// and the family read. Returns the stored family text (`None`: no row).
/// Writes nothing; it does not end the transaction.
async fn read_family_after_installs(
    transaction: &mut Transaction<'_>,
    lock_wait: MigrationLockWait,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<Option<String>, FamilyCheckError> {
    let lock_timeout_text = lock_wait.setting();
    let _set = query_in(
        transaction,
        log,
        &SET_LOCAL_LOCK_TIMEOUT
            .bind()
            .value(&lock_timeout_text)
            .finish(),
        deadline,
    )
    .await
    .map_err(read_failed)?;
    let key = install_lock_key();
    let _locked = query_in(
        transaction,
        log,
        &WAIT_FOR_INSTALL_LOCK_SHARED.bind().value(&key).finish(),
        deadline,
    )
    .await
    .map_err(|failure| lock_wait_error(failure, lock_wait))?;
    let schema = HORSIES_SCHEMA;
    let present_rows = query_in(
        transaction,
        log,
        &READ_SCHEMA_PRESENT.bind().value(&schema).finish(),
        deadline,
    )
    .await
    .map_err(read_failed)?;
    let present: bool = match present_rows.first() {
        Some(row) => column(row, &READ_SCHEMA_PRESENT, "schema_present").map_err(undecodable)?,
        None => false,
    };
    match present {
        true => read_family_in(transaction, log, deadline).await,
        false => Err(FamilyCheckError::SchemaMissing),
    }
}

/// The family row in `transaction` ([`READ_CLIENT_FAMILY`]): its text, or
/// `None` for no row.
async fn read_family_in(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<Option<String>, FamilyCheckError> {
    let statement = &READ_CLIENT_FAMILY;
    let rows = query_in(transaction, log, &statement.bind().finish(), deadline)
        .await
        .map_err(read_failed)?;
    match rows.first() {
        Some(row) => Ok(Some(column(row, statement, "family").map_err(undecodable)?)),
        None => Ok(None),
    }
}

/// The error of a failed wait for the shared install lock: a lock wait that
/// met its `lock_timeout` (`55P03`) is
/// [`FamilyCheckError::InstallLockWaitExpired`]; any other failure is a
/// failed read. Pure.
fn lock_wait_error(failure: StatementFailure, lock_wait: MigrationLockWait) -> FamilyCheckError {
    match &failure {
        StatementFailure::StatementRefused { cause, .. } if is_lock_wait_cause(cause) => {
            FamilyCheckError::InstallLockWaitExpired {
                waited: lock_wait.duration(),
            }
        }
        StatementFailure::StatementRefused { .. }
        | StatementFailure::NotSent { .. }
        | StatementFailure::OutcomeUnknown { .. } => read_failed(failure),
    }
}

fn read_failed(failure: StatementFailure) -> FamilyCheckError {
    FamilyCheckError::ReadFailed(FamilyCheckFailure::Statement(failure))
}

fn undecodable(error: RowDecodeError) -> FamilyCheckError {
    FamilyCheckError::ReadFailed(FamilyCheckFailure::FamilyColumnUndecodable(error))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every client family. The `match` stops the build when a variant is
    /// added without an entry in the list.
    fn every_family() -> [ClientFamily; 3] {
        let families = [
            ClientFamily::Python,
            ClientFamily::Rust,
            ClientFamily::TypeScript,
        ];
        for family in families {
            match family {
                ClientFamily::Python | ClientFamily::Rust | ClientFamily::TypeScript => {}
            }
        }
        families
    }

    /// Texts that are not a stored family: no case folding, no trim.
    const NOT_A_FAMILY: [&str; 6] = ["GO", "rust", "typescript", "TypeScript", " RUST", ""];

    #[test]
    fn the_stored_names_round_trip() {
        for family in every_family() {
            assert_eq!(ClientFamily::parse(family.as_str()), Some(family));
        }
        assert_eq!(ClientFamily::TypeScript.as_str(), "TYPESCRIPT");
        for stored in NOT_A_FAMILY {
            assert_eq!(ClientFamily::parse(stored), None, "{stored:?}");
        }
    }

    #[test]
    fn a_stored_value_is_a_family_no_family_or_an_unknown_family() {
        assert_eq!(recorded_family_from(None), Ok(RecordedFamily::NotRecorded));
        for family in every_family() {
            assert_eq!(
                recorded_family_from(Some(family.as_str().to_owned())),
                Ok(RecordedFamily::Recorded(family))
            );
        }
        assert_eq!(
            recorded_family_from(Some("TYPESCRIPT".to_owned())),
            Ok(RecordedFamily::Recorded(ClientFamily::TypeScript))
        );
        for stored in NOT_A_FAMILY {
            assert_eq!(
                recorded_family_from(Some(stored.to_owned())),
                Err(UnknownStoredFamily {
                    stored: stored.to_owned()
                })
            );
        }
    }

    /// The broker error of an unknown stored family names the table, the
    /// column and the stored value; the stored row is a broken read
    /// contract, not a precondition, and it does not clear.
    #[test]
    fn an_unknown_stored_family_is_a_named_broker_error_that_does_not_clear() {
        let unknown = UnknownStoredFamily {
            stored: "GO".to_owned(),
        };
        let error = BrokerError::from(unknown.clone());
        assert!(
            matches!(&error, BrokerError::UnknownStoredFamily(inner) if *inner == unknown),
            "{error:?}"
        );
        assert!(!error.is_retryable());
        assert_eq!(
            error.failure_cause(),
            crate::failure_cause::FailureCause::ContractViolation
        );
        let message = error.to_string();
        assert!(
            message.contains("horsies_client_family.family holds \"GO\""),
            "{message}"
        );
        for family in every_family() {
            assert!(message.contains(family.as_str()), "{message}");
        }
    }

    /// A handle of each family admits a row of its own family and refuses a
    /// row of each other family and no row: a Python and a Rust handle
    /// refuse a `TYPESCRIPT` row, and a TypeScript handle refuses a
    /// `PYTHON` and a `RUST` row.
    #[test]
    fn only_the_own_family_is_admitted() {
        for own in every_family() {
            assert!(admit_family(RecordedFamily::Recorded(own), own).is_ok());
            let others = every_family()
                .into_iter()
                .filter(|family| *family != own)
                .map(RecordedFamily::Recorded);
            for recorded in others.chain([RecordedFamily::NotRecorded]) {
                let refused = admit_family(recorded, own).unwrap_err();
                assert_eq!(
                    refused,
                    FamilyMismatch {
                        stored: recorded,
                        own
                    }
                );
                let broker_error = BrokerError::from(refused);
                assert!(matches!(
                    broker_error,
                    BrokerError::ClientFamilyMismatch { stored, own: refused_own }
                        if stored == recorded && refused_own == own
                ));
                assert!(!broker_error.is_retryable());
            }
        }
    }

    /// The refusal of a `TYPESCRIPT` database names the family that it
    /// records and the family of the handle.
    #[test]
    fn a_typescript_database_is_named_in_the_refusal_of_a_python_and_a_rust_handle() {
        for own in [ClientFamily::Python, ClientFamily::Rust] {
            let refused =
                admit_family(RecordedFamily::Recorded(ClientFamily::TypeScript), own).unwrap_err();
            let message = BrokerError::from(refused).to_string();
            assert!(message.contains("the TYPESCRIPT client"), "{message}");
            assert!(message.contains(own.as_str()), "{message}");
        }
    }

    fn statement_failure(cause: crate::db::NotSentCause) -> StatementFailure {
        StatementFailure::NotSent {
            statement: "read_client_family",
            cause,
        }
    }

    fn pools_not_reopened() -> FamilyCheckFailure {
        FamilyCheckFailure::PoolsNotReopened(PoolSettingsError::Environment(
            crate::db::EnvironmentError::NotUnicode { name: "PGPASSWORD" },
        ))
    }

    fn family_column_undecodable() -> FamilyCheckFailure {
        FamilyCheckFailure::FamilyColumnUndecodable(RowDecodeError::NoRow {
            statement: "read_client_family",
        })
    }

    /// A lost connection may clear; a closed pool does not.
    #[test]
    fn a_failed_family_read_keeps_the_transience_of_its_statement() {
        let lost = FamilyCheckFailure::Statement(statement_failure(
            crate::db::NotSentCause::ConnectionClosed,
        ));
        assert_eq!(lost.transience(), Transience::Transient);
        let closed = FamilyCheckFailure::Statement(statement_failure(
            crate::db::NotSentCause::Checkout(crate::db::CheckoutFailure::PoolClosed {
                role: crate::db::PoolRole::Main,
            }),
        ));
        assert_eq!(closed.transience(), Transience::Permanent);
    }

    #[test]
    fn refused_pool_settings_and_an_undecodable_family_column_do_not_clear() {
        assert_eq!(pools_not_reopened().transience(), Transience::Permanent);
        assert_eq!(
            family_column_undecodable().transience(),
            Transience::Permanent
        );
    }

    /// The write paths keep the broker error each failure had before.
    #[test]
    fn each_failure_keeps_its_broker_error() {
        let lost = FamilyCheckFailure::Statement(statement_failure(
            crate::db::NotSentCause::ConnectionClosed,
        ));
        let lost = BrokerError::from(lost);
        assert!(matches!(lost, BrokerError::Statement(_)));
        assert!(lost.is_retryable());
        assert!(matches!(
            BrokerError::from(pools_not_reopened()),
            BrokerError::PoolSettings(PoolSettingsError::Environment(_))
        ));
        assert!(matches!(
            BrokerError::from(family_column_undecodable()),
            BrokerError::RowDecode(RowDecodeError::NoRow { .. })
        ));
    }
}
