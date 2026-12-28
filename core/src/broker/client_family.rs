//! The client family record: which client library installed a database.
//!
//! The install writes the one row of `perennial_client_family` in the
//! transaction that writes the chain; every handle checks it once before its
//! first write. A handle writes only into a database of its own family; a
//! database of another family is refused with
//! [`BrokerError::ClientFamilyMismatch`], not retryable. A schema that holds
//! objects and no family row was not made by an install of a Perennial build:
//! it is not this build's chain. A family row whose value the table CHECK
//! refuses cannot be stored: a read of one is a defect, and it fails loud.
//! Reads are not checked.
//!
//! Every app call, reads included, is admitted on its handle before it runs:
//! the handle reads the family only after it holds the install lock in share
//! mode ([`admit_family_on`]). An install holds that lock in exclusive mode
//! until after its commit, so a concurrent install is waited out, and a
//! database with no schema `perennial`, or an empty one, is a database that
//! was never installed. The operator installation reset runs the same
//! admission before its statement.

use std::time::Duration;

use crate::broker::core_rows::{column, one_row, query_in, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::migrations::chain::{
    classify_chain, ChainRefusal, ChainState, ShippedChain, StoredMigration,
};
use crate::broker::migrations::{
    catalog_columns_of, install_lock_key, is_lock_wait_cause, shared_install_lock_wait,
    CatalogColumns, MigrationLockWait, SchemaContent, CATALOG_ROW_LIMIT, READ_SCHEMA_CATALOG,
    SET_LOCAL_LOCK_TIMEOUT,
};
use crate::broker::pools::PoolSettingsError;
use crate::db::{
    CheckoutClass, CorePool, IsolationLevel, NotSentCause, ParameterType, RollbackOutcome,
    StatementFailure, Transaction, Transience, TypedStatement, WorkDeadline, PERENNIAL_SCHEMA,
};

/// The client library that installed a database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, perennial_core_derive::CodeCatalog)]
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

    /// Parse a stored value. The CHECK `perennial_client_family_family_known`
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
    /// The family table has no row. The install writes the row in the
    /// transaction that writes the chain, so no install of a Perennial build
    /// made this schema.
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

/// The database records another client family than the handle's. Not
/// retryable: the database stays of its family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FamilyMismatch {
    /// The family that the database records.
    pub stored: ClientFamily,
    /// The family of the handle.
    pub own: ClientFamily,
}

impl From<FamilyMismatch> for BrokerError {
    fn from(mismatch: FamilyMismatch) -> Self {
        BrokerError::ClientFamilyMismatch {
            stored: RecordedFamily::Recorded(mismatch.stored),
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

/// Why a handle may not write: the database is of another family, its
/// schema records no family, the database holds no schema `perennial` (or an
/// empty one), an install held the install lock for the whole wait, or the
/// family row could not be read. Nothing was written.
#[derive(Debug)]
pub(crate) enum FamilyCheckError {
    Mismatch(FamilyMismatch),
    /// The schema `perennial` holds objects and records no client family: it
    /// has no `perennial_client_family` table, or the table has no row. An
    /// install writes the row with the chain, so the schema is not this
    /// build's chain. Not retryable.
    NoClientFamily,
    /// No schema `perennial`, or an empty one, once no install runs: the
    /// database was never installed. Not retryable: an install must run
    /// first.
    SchemaMissing,
    /// An install held the install lock in exclusive mode for all of
    /// `waited` (SQLSTATE `55P03`). Retryable: the install ends.
    InstallLockWaitExpired {
        waited: Duration,
    },
    ReadFailed(FamilyCheckFailure),
    /// The database records the family of the handle, and its migration
    /// chain is not the chain of this build. Not retryable.
    ChainRefused(ChainRefusal),
}

pub(crate) const READ_FAMILY_SQL: &str = "SELECT family FROM perennial.perennial_client_family";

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

/// The bookkeeping rows of the chain, oldest first: `$1` the most rows
/// ([`CATALOG_ROW_LIMIT`]).
static READ_CHAIN_FOR_ADMISSION: TypedStatement = TypedStatement::new(
    "read_chain_for_admission",
    "SELECT version, checksum, min_compatible_version FROM perennial.perennial_migrations \
     ORDER BY version ASC LIMIT $1",
    &[ParameterType::Int8],
);

/// Writes `$1` as the family row when the table has none (Python
/// `_INSERT_FAMILY_SQL`). The schema install runs it.
pub(crate) static RECORD_CLIENT_FAMILY: TypedStatement = TypedStatement::new(
    "record_client_family",
    "INSERT INTO perennial.perennial_client_family (only_row, family, recorded_at)
     VALUES (TRUE, $1, now())
     ON CONFLICT (only_row) DO NOTHING",
    &[ParameterType::Text],
);

/// The recorded family of the stored `family` value (`None`: no row). Pure.
///
/// # Panics
///
/// For a stored value that is not `PYTHON`, `RUST` or `TYPESCRIPT`: the
/// CHECK `perennial_client_family_family_known` refuses such a value, so the
/// row or its CHECK was changed outside Perennial (a defect, not a refusal).
pub(crate) fn recorded_family_from(stored: Option<String>) -> RecordedFamily {
    match stored {
        None => RecordedFamily::NotRecorded,
        Some(text) => match ClientFamily::parse(&text) {
            Some(family) => RecordedFamily::Recorded(family),
            None => panic!(
                "perennial_client_family.family holds {text:?}, which its CHECK \
                 perennial_client_family_family_known refuses: the row or the CHECK was changed \
                 outside Perennial"
            ),
        },
    }
}

/// The answer to the recorded family `stored` for a handle of family `own`.
/// Pure.
pub(crate) fn admit_family(stored: ClientFamily, own: ClientFamily) -> Result<(), FamilyMismatch> {
    match stored == own {
        true => Ok(()),
        false => Err(FamilyMismatch { stored, own }),
    }
}

/// Reads the family row and the migration chain once on `pool` and admits
/// a handle of family `own` that ships `shipped` ([`admit_family`],
/// [`classify_chain`]). In one `READ COMMITTED` transaction: waits for the
/// install lock in share mode (at most one unit of caller work,
/// [`shared_install_lock_wait`]), reads the catalog of the schema `perennial`,
/// reads the family row and the bookkeeping rows, and rolls back (it writes
/// nothing; the rollback releases the lock). Bounded by one unit of caller
/// work after the lock wait ([`WorkDeadline::caller_work_after_lock_wait`]).
///
/// Errors: [`FamilyCheckError::Mismatch`] for a database of another family;
/// [`FamilyCheckError::NoClientFamily`] for a schema that holds objects and
/// records no family; [`FamilyCheckError::SchemaMissing`] for a database
/// with no schema `perennial` or an empty one;
/// [`FamilyCheckError::InstallLockWaitExpired`] for an install that held
/// the lock for the whole wait; [`FamilyCheckError::ReadFailed`] with
/// [`FamilyCheckFailure::Statement`] or
/// [`FamilyCheckFailure::FamilyColumnUndecodable`] for a read that failed;
/// [`FamilyCheckError::ChainRefused`] for a chain that is not `shipped`.
///
/// # Panics
///
/// As [`recorded_family_from`], for a stored family that its CHECK refuses.
pub(crate) async fn admit_family_on(
    pool: &CorePool,
    own: ClientFamily,
    shipped: &ShippedChain,
    log: StatementLog,
) -> Result<(), FamilyCheckError> {
    let lock_wait = shared_install_lock_wait(pool.checkout_wait_bound());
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
    match read? {
        AdmissionRead::NoFamily => Err(FamilyCheckError::NoClientFamily),
        AdmissionRead::Recorded { family, chain } => {
            let stored = match recorded_family_from(Some(family)) {
                RecordedFamily::Recorded(stored) => stored,
                RecordedFamily::NotRecorded => return Err(FamilyCheckError::NoClientFamily),
            };
            admit_family(stored, own).map_err(FamilyCheckError::Mismatch)?;
            admit_chain(chain, shipped)
        }
    }
}

/// What the admission read: the family row, and the chain when a family is
/// recorded.
#[derive(Debug)]
enum AdmissionRead {
    /// The schema records no family: no table, or no row.
    NoFamily,
    /// The family text of the row, and the bookkeeping of the chain.
    Recorded { family: String, chain: ChainRead },
}

/// The bookkeeping of the chain in the schema of a recorded family.
#[derive(Debug)]
enum ChainRead {
    /// The schema has no `perennial_migrations` table.
    NoChainTable,
    /// The bookkeeping rows, oldest first.
    Rows(Vec<StoredMigration>),
}

/// The admission of the chain `chain` for a build that ships `shipped`. Pure.
fn admit_chain(chain: ChainRead, shipped: &ShippedChain) -> Result<(), FamilyCheckError> {
    match chain {
        ChainRead::NoChainTable => Err(FamilyCheckError::ChainRefused(ChainRefusal::NotOwnChain {
            content: SchemaContent::NoChainTable,
        })),
        ChainRead::Rows(rows) => match classify_chain(&rows, shipped) {
            ChainState::Current | ChainState::CompatibleNewer { .. } => Ok(()),
            ChainState::Refused(refusal) => Err(FamilyCheckError::ChainRefused(refusal)),
        },
    }
}

/// What the catalog of the schema `perennial` gives a handle that does not
/// install, before it reads the family row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FamilyTarget {
    /// No schema `perennial`, or an empty one: the database was never
    /// installed.
    NotInstalled,
    /// The schema holds objects and no `perennial_client_family` table: it
    /// records no family.
    NoFamilyTable,
    /// The schema holds `perennial_client_family`: its row is the family.
    FamilyTable,
}

/// The target of the catalog columns `columns`. Pure.
fn family_target_of(columns: CatalogColumns) -> FamilyTarget {
    match (
        columns.schema_present,
        columns.schema_empty,
        columns.family_table,
    ) {
        (false, _, _) | (true, true, _) => FamilyTarget::NotInstalled,
        (true, false, false) => FamilyTarget::NoFamilyTable,
        (true, false, true) => FamilyTarget::FamilyTable,
    }
}

/// The statements of [`admit_family_on`] in its open `transaction`: the
/// `lock_timeout` (`lock_wait`), the shared install lock, the catalog read,
/// the family read and the chain read. Writes nothing; it does not end the
/// transaction.
async fn read_family_after_installs(
    transaction: &mut Transaction<'_>,
    lock_wait: MigrationLockWait,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<AdmissionRead, FamilyCheckError> {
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
    let schema = PERENNIAL_SCHEMA;
    let catalog_rows = query_in(
        transaction,
        log,
        &READ_SCHEMA_CATALOG.bind().value(&schema).finish(),
        deadline,
    )
    .await
    .map_err(read_failed)?;
    let row = one_row(catalog_rows, &READ_SCHEMA_CATALOG).map_err(undecodable)?;
    let columns = catalog_columns_of(&row).map_err(undecodable)?;
    match family_target_of(columns) {
        FamilyTarget::NotInstalled => Err(FamilyCheckError::SchemaMissing),
        FamilyTarget::NoFamilyTable => Ok(AdmissionRead::NoFamily),
        FamilyTarget::FamilyTable => {
            let Some(family) = read_family_in(transaction, log, deadline).await? else {
                return Ok(AdmissionRead::NoFamily);
            };
            let chain = match columns.migrations_table {
                true => ChainRead::Rows(read_chain_in(transaction, log, deadline).await?),
                false => ChainRead::NoChainTable,
            };
            Ok(AdmissionRead::Recorded { family, chain })
        }
    }
}

/// The bookkeeping rows of the chain in `transaction`, oldest first, at most
/// [`CATALOG_ROW_LIMIT`].
async fn read_chain_in(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<Vec<StoredMigration>, FamilyCheckError> {
    let statement = &READ_CHAIN_FOR_ADMISSION;
    let limit = CATALOG_ROW_LIMIT;
    let rows = query_in(
        transaction,
        log,
        &statement.bind().value(&limit).finish(),
        deadline,
    )
    .await
    .map_err(read_failed)?;
    let mut chain = Vec::with_capacity(rows.len());
    for row in &rows {
        let version: i64 = column(row, statement, "version").map_err(undecodable)?;
        let checksum: Vec<u8> = column(row, statement, "checksum").map_err(undecodable)?;
        let min_compatible_version: i64 =
            column(row, statement, "min_compatible_version").map_err(undecodable)?;
        chain.push(StoredMigration {
            version,
            checksum,
            min_compatible_version,
        });
    }
    Ok(chain)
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
    fn a_stored_value_is_a_family_or_no_family() {
        assert_eq!(recorded_family_from(None), RecordedFamily::NotRecorded);
        for family in every_family() {
            assert_eq!(
                recorded_family_from(Some(family.as_str().to_owned())),
                RecordedFamily::Recorded(family)
            );
        }
    }

    /// A stored value that the table CHECK refuses cannot be stored, so a
    /// read of one is a defect: the decode fails loud, naming the column,
    /// the value and the CHECK. No catalog error names it.
    #[test]
    fn a_stored_value_outside_the_check_is_a_defect_that_fails_loud() {
        for stored in NOT_A_FAMILY {
            let decoded =
                std::panic::catch_unwind(|| recorded_family_from(Some(stored.to_owned())));
            let Err(payload) = decoded else {
                panic!("{stored:?} decoded as a family");
            };
            let message = payload
                .downcast_ref::<String>()
                .cloned()
                .expect("the panic message is a formatted string");
            assert!(
                message.contains(&format!("perennial_client_family.family holds {stored:?}")),
                "{message}"
            );
            assert!(
                message.contains("perennial_client_family_family_known"),
                "{message}"
            );
        }
    }

    /// A handle of each family admits a row of its own family and refuses a
    /// row of each other family: a Python and a Rust handle refuse a
    /// `TYPESCRIPT` row, and a TypeScript handle refuses a `PYTHON` and a
    /// `RUST` row.
    #[test]
    fn only_the_own_family_is_admitted() {
        for own in every_family() {
            assert!(admit_family(own, own).is_ok());
            let others = every_family().into_iter().filter(|family| *family != own);
            for stored in others {
                let refused = admit_family(stored, own).unwrap_err();
                assert_eq!(refused, FamilyMismatch { stored, own });
                let broker_error = BrokerError::from(refused);
                assert!(matches!(
                    broker_error,
                    BrokerError::ClientFamilyMismatch { stored: recorded, own: refused_own }
                        if recorded == RecordedFamily::Recorded(stored) && refused_own == own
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
            let refused = admit_family(ClientFamily::TypeScript, own).unwrap_err();
            let message = BrokerError::from(refused).to_string();
            assert!(message.contains("the TYPESCRIPT client"), "{message}");
            assert!(message.contains(own.as_str()), "{message}");
        }
    }

    /// The catalog of the schema gives the target of the family read of a
    /// handle that does not install: no schema or an empty one was never
    /// installed (an empty schema holds no table, so its table column does
    /// not count); a schema with objects reads the family row when it has
    /// the family table, and records no family when it does not.
    #[test]
    fn the_catalog_of_the_schema_gives_the_target_of_the_family_read() {
        let columns = |schema_present, schema_empty, family_table| CatalogColumns {
            schema_present,
            schema_empty,
            migrations_table: family_table,
            family_table,
        };
        for empty in [false, true] {
            for family_table in [false, true] {
                assert_eq!(
                    family_target_of(columns(false, empty, family_table)),
                    FamilyTarget::NotInstalled
                );
            }
        }
        for family_table in [false, true] {
            assert_eq!(
                family_target_of(columns(true, true, family_table)),
                FamilyTarget::NotInstalled
            );
        }
        assert_eq!(
            family_target_of(columns(true, false, false)),
            FamilyTarget::NoFamilyTable
        );
        assert_eq!(
            family_target_of(columns(true, false, true)),
            FamilyTarget::FamilyTable
        );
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
