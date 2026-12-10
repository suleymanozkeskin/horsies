//! The 0.9.0 baseline schema install: embedded baseline SQL, migration
//! bookkeeping in [`MIGRATIONS_TABLE`], the install advisory lock, and
//! release-line / client-family settlement on the statement layer
//! ([`crate::db`]).
//!
//! Version [`BASELINE_MIGRATION_VERSION`] (`1000`) is the single baseline
//! migration. The default install applies [`BaselineForm::Compact`] (the
//! bookkeeping tables, the readable baseline schema, the generated compact
//! CHECK layer, and the bookkeeping helpers) in one `READ COMMITTED`
//! transaction with one SHA-384 checksum over the concatenated UTF-8 bytes.
//! [`BaselineForm::Readable`] omits the compact CHECK layer for dual-form
//! verification tests.
//!
//! Install flow ([`install_schema_on`]):
//! 1. Read catalog and bookkeeping state with no lock. A database that already
//!    holds this build's baseline (matching checksum and client family, or
//!    later migrations admitted under this build's release line) takes no
//!    install lock, confirms synchronous replication
//!    (`horsies_commit_waits_for_replication()`), and returns
//!    [`InstallRan::NoMigration`]. Incompatible databases and other client
//!    families are refused without taking the lock or writing anything.
//! 2. Otherwise acquire the exclusive session install advisory lock
//!    ([`InstallLockPlan`]), re-check the release line and schema state under
//!    the lock, apply the baseline in one `READ COMMITTED` transaction
//!    (schema DDL, bookkeeping row `1000`, client family row, and
//!    `horsies_settle_first_line(RELEASE_LINE)`), and release the lock.
//! 3. A deadlock (`40P01`) or lock timeout (`55P03`) retries up to
//!    [`INSTALL_MAX_ATTEMPTS`] times with jittered backoff.

use std::sync::OnceLock;
use std::time::Duration;

use rand::RngExt;
use sha2::{Digest, Sha256, Sha384};
use tokio::time::{sleep, Instant};
use tokio_postgres::error::SqlState;

use crate::broker::client_family::{
    recorded_family_from, ClientFamily, RecordedFamily, UnknownStoredFamily, RECORD_CLIENT_FAMILY,
};
use crate::broker::core_rows::{
    column, execute_in, one_row, query_in, query_on, RowDecodeError, StatementLog,
};
use crate::broker::error::{BrokerError, InstallLockFailure};
use crate::broker::release_line::{
    line_verdict_under_install_lock, read_line_in, read_line_on, LineReadError, LineReading,
    LineRole, LineStage, LineVerdict, LockedLineReadError, ReleaseLine, ReleaseLineRefusal,
    RELEASE_LINE,
};
use crate::db::{
    CheckoutClass, CorePool, IsolationLevel, NotSentCause, ParameterType, PooledConnection,
    RefusalCause, RollbackOutcome, Row, SqlScript, StatementFailure, Transaction, TypedStatement,
    WorkDeadline,
};

pub(crate) mod proof;
mod schema_refusal;

use proof::{InstallLockHeld, SchemaChange};
pub use schema_refusal::SchemaRefusal;

/// Name of the horsies-owned migrations bookkeeping table.
pub const MIGRATIONS_TABLE: &str = "horsies_migrations";

/// Version of the baseline schema migration.
pub const BASELINE_MIGRATION_VERSION: i64 = 1000;

/// Description stored in [`MIGRATIONS_TABLE`] for the compact baseline install.
const COMPACT_BASELINE_DESCRIPTION: &str = "horsies 0.9.0 baseline schema";

/// Description stored in [`MIGRATIONS_TABLE`] for the readable baseline install.
const READABLE_BASELINE_DESCRIPTION: &str = "horsies 0.9.0 baseline schema (readable)";

/// Declares the default (compact) baseline SQL files once so file names,
/// `(name, text)` pairs, and concatenated migration text cannot diverge.
macro_rules! baseline_sql_files {
    ($($file:literal),+ $(,)?) => {
        /// The file names of the default baseline migration, in apply order.
        #[cfg(test)]
        pub(crate) const BASELINE_SQL_FILES: &[&str] = &[$($file),+];

        /// The files of migration 1000 (compact form) as `(file name, text)`
        /// pairs, in apply order.
        pub const BASELINE_SQL_FILE_TEXTS: &[(&str, &str)] = &[
            $(($file, include_str!(concat!("../../baseline/", $file)))),+
        ];

        /// Migration 1000 (compact form): all files concatenated with no separator.
        const BASELINE_SQL: &str = concat!(
            $(include_str!(concat!("../../baseline/", $file))),+
        );
    };
}

baseline_sql_files!(
    "0000_bookkeeping.sql",
    "0001_schema.sql",
    "0002_compact_checks.sql",
    "0003_bookkeeping_helpers.sql",
    "0004_task_functions.sql",
    "0005_workflow_functions.sql",
);

/// The files of migration 1000 in readable CHECK form (without
/// `0002_compact_checks.sql`), as `(file name, text)` pairs in apply order.
pub const READABLE_BASELINE_SQL_FILE_TEXTS: &[(&str, &str)] = &[
    (
        "0000_bookkeeping.sql",
        include_str!("../../baseline/0000_bookkeeping.sql"),
    ),
    (
        "0001_schema.sql",
        include_str!("../../baseline/0001_schema.sql"),
    ),
    (
        "0003_bookkeeping_helpers.sql",
        include_str!("../../baseline/0003_bookkeeping_helpers.sql"),
    ),
    (
        "0004_task_functions.sql",
        include_str!("../../baseline/0004_task_functions.sql"),
    ),
    (
        "0005_workflow_functions.sql",
        include_str!("../../baseline/0005_workflow_functions.sql"),
    ),
];

/// Migration 1000 (readable form): bookkeeping, readable schema, and helpers
/// concatenated with no separator.
const READABLE_BASELINE_SQL: &str = concat!(
    include_str!("../../baseline/0000_bookkeeping.sql"),
    include_str!("../../baseline/0001_schema.sql"),
    include_str!("../../baseline/0003_bookkeeping_helpers.sql"),
    include_str!("../../baseline/0004_task_functions.sql"),
    include_str!("../../baseline/0005_workflow_functions.sql"),
);

/// Which CHECK-constraint form of the baseline schema to install.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BaselineForm {
    /// Production default: applies `0002_compact_checks.sql` after `0001_schema.sql`.
    Compact,
    /// Readable CHECK form: omits `0002_compact_checks.sql` for dual-form tests.
    Readable,
}

/// Bytes in a SHA-384 checksum.
const CHECKSUM_BYTES: usize = 48;

/// Materialized baseline migration metadata for one [`BaselineForm`].
#[derive(Debug)]
struct EmbeddedBaseline {
    version: i64,
    description: &'static str,
    script: SqlScript,
    checksum: [u8; CHECKSUM_BYTES],
}

impl EmbeddedBaseline {
    fn build(form: BaselineForm) -> EmbeddedBaseline {
        let (name, description, sql) = match form {
            BaselineForm::Compact => (
                "migration_1000_baseline_compact",
                COMPACT_BASELINE_DESCRIPTION,
                BASELINE_SQL,
            ),
            BaselineForm::Readable => (
                "migration_1000_baseline_readable",
                READABLE_BASELINE_DESCRIPTION,
                READABLE_BASELINE_SQL,
            ),
        };
        let mut checksum = [0_u8; CHECKSUM_BYTES];
        checksum.copy_from_slice(Sha384::digest(sql.as_bytes()).as_slice());
        EmbeddedBaseline {
            version: BASELINE_MIGRATION_VERSION,
            description,
            script: SqlScript::new(name, sql),
            checksum,
        }
    }
}

fn embedded_baseline(form: BaselineForm) -> &'static EmbeddedBaseline {
    match form {
        BaselineForm::Compact => {
            static COMPACT: OnceLock<EmbeddedBaseline> = OnceLock::new();
            COMPACT.get_or_init(|| EmbeddedBaseline::build(BaselineForm::Compact))
        }
        BaselineForm::Readable => {
            static READABLE: OnceLock<EmbeddedBaseline> = OnceLock::new();
            READABLE.get_or_init(|| EmbeddedBaseline::build(BaselineForm::Readable))
        }
    }
}

/// Every SQL file of the default (compact) baseline migration in apply order,
/// tagged with [`BASELINE_MIGRATION_VERSION`].
pub fn migration_sql_file_texts() -> Vec<(i64, &'static str, &'static str)> {
    BASELINE_SQL_FILE_TEXTS
        .iter()
        .map(|(name, text)| (BASELINE_MIGRATION_VERSION, *name, *text))
        .collect()
}

/// Highest embedded migration version expected by this binary (`1000`).
pub fn expected_schema_version() -> i64 {
    BASELINE_MIGRATION_VERSION
}

/// Versions of migrations that run only inside a release-line advance.
/// Empty for the clean 0.9.0 baseline.
pub fn advance_migration_versions() -> Vec<i64> {
    Vec::new()
}

/// Most catalog/bookkeeping rows returned by one state read.
pub(crate) const CATALOG_ROW_LIMIT: i64 = 64;

/// Shortest `lock_timeout` for a migration transaction (PostgreSQL treats 0 as unbounded).
const LOCK_WAIT_FLOOR: Duration = Duration::from_millis(1);

/// Longest `lock_timeout` accepted by PostgreSQL (`INT_MAX` ms).
const LOCK_WAIT_SERVER_MAXIMUM: Duration = Duration::from_millis(i32::MAX as u64);

/// Bounded `lock_timeout` for a schema install transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct MigrationLockWait(Duration);

impl MigrationLockWait {
    fn within_bounds(wait: Duration) -> MigrationLockWait {
        let millis = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
        let whole = Duration::from_millis(millis);
        MigrationLockWait(whole.clamp(LOCK_WAIT_FLOOR, LOCK_WAIT_SERVER_MAXIMUM))
    }

    pub(crate) fn duration(self) -> Duration {
        self.0
    }

    pub(crate) fn setting(self) -> String {
        format!("{}ms", self.0.as_millis())
    }
}

/// Lock wait of an exclusive schema transaction, bounded by the pool's caller work bound.
pub(crate) fn exclusive_lock_wait(caller_work_bound: Duration) -> MigrationLockWait {
    MigrationLockWait::within_bounds(caller_work_bound)
}

// ---- Install lock ----

/// Name hashed into the advisory install lock key across all horsies clients.
const INSTALL_LOCK_NAME: &str = "horsies:schema:v1";

/// Longest an installer waits for another installer's lock before failing with
/// a retryable [`InstallLockFailure::WaitBoundReached`].
pub const INSTALL_LOCK_WAIT: Duration = Duration::from_secs(300);

/// Pause between non-blocking `pg_try_advisory_lock` attempts by an installer.
const INSTALL_LOCK_POLL: Duration = Duration::from_millis(25);

/// Shortest pause between shared install lock tries ([`read_line_under_install_lock`]).
const SHARED_TRY_SHORTEST_PAUSE: Duration = Duration::from_millis(25);

/// Longest pause between shared install lock tries ([`read_line_under_install_lock`]).
const SHARED_TRY_LONGEST_PAUSE: Duration = Duration::from_millis(250);

/// Maximum full install attempts when retrying deadlocks (`40P01`) or lock timeouts (`55P03`).
pub const INSTALL_MAX_ATTEMPTS: u32 = 5;

/// Session advisory lock key for schema installation: first 8 bytes of
/// `SHA-256(INSTALL_LOCK_NAME)` interpreted as big-endian `i64`.
pub(crate) fn install_lock_key() -> i64 {
    let digest = Sha256::digest(INSTALL_LOCK_NAME.as_bytes());
    let mut first = [0_u8; 8];
    first.copy_from_slice(&digest[..8]);
    i64::from_be_bytes(first)
}

/// Advisory lock key and wait bound for schema installation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct InstallLockPlan {
    key: i64,
    wait: Duration,
}

impl InstallLockPlan {
    /// Fleet-wide install lock waited for at most [`INSTALL_LOCK_WAIT`].
    pub(crate) fn fleet() -> InstallLockPlan {
        InstallLockPlan {
            key: install_lock_key(),
            wait: INSTALL_LOCK_WAIT,
        }
    }

    /// Same lock key with a custom wait bound.
    pub(crate) fn waited_for(self, wait: Duration) -> InstallLockPlan {
        InstallLockPlan {
            key: self.key,
            wait,
        }
    }
}

/// Release-line admission rule applied under the install lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InstallLineRule {
    /// First operation of a process in this role ([`line_verdict_under_install_lock`]).
    FirstOperation(LineRole),
    /// Operator upgrade invocation.
    Upgrade,
}

/// Whether an install applied the baseline migration or found the database ready.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InstallRan {
    /// The baseline migration committed during this call.
    Migrations,
    /// The baseline was already installed (or only missing bookkeeping metadata was completed).
    NoMigration,
}

// ---- Statements ----

static CONFIRM_READY_INSTALL: TypedStatement = TypedStatement::new(
    "confirm_ready_install",
    "SELECT horsies_commit_waits_for_replication()",
    &[],
);

static READ_SCHEMA_CATALOG: TypedStatement = TypedStatement::new(
    "read_schema_catalog",
    "SELECT
         to_regclass('horsies_migrations') IS NOT NULL AS migrations_table,
         to_regclass('horsies_schema_version') IS NOT NULL AS schema_version_table,
         to_regclass('horsies_client_family') IS NOT NULL AS family_table,
         ARRAY(
             SELECT c.relname::text
             FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = current_schema()
               AND c.relkind IN ('r', 'p')
               AND c.relname LIKE 'horsies\\_%'
             ORDER BY 1
             LIMIT $1
         ) AS horsies_tables",
    &[ParameterType::Int8],
);

static READ_BOOKKEEPING_WITH_FAMILY: TypedStatement = TypedStatement::new(
    "read_bookkeeping_with_family",
    "SELECT m.version, m.success, m.checksum,
            (SELECT f.family FROM horsies_client_family f) AS family
     FROM horsies_migrations m
     ORDER BY m.version DESC
     LIMIT $1",
    &[ParameterType::Int8],
);

static READ_BOOKKEEPING: TypedStatement = TypedStatement::new(
    "read_bookkeeping",
    "SELECT m.version, m.success, m.checksum, NULL::text AS family
     FROM horsies_migrations m
     ORDER BY m.version DESC
     LIMIT $1",
    &[ParameterType::Int8],
);

pub(crate) static READ_CHAIN_ROWS_AND_LATER_FAILURES: TypedStatement = TypedStatement::new(
    "read_chain_rows_and_later_failures",
    "SELECT m.version, m.success, m.checksum
     FROM horsies_migrations m
     WHERE m.version <= $1 OR NOT m.success
     ORDER BY m.version
     LIMIT $2",
    &[ParameterType::Int8, ParameterType::Int8],
);

static RECORD_MIGRATION: TypedStatement = TypedStatement::new(
    "record_migration",
    "INSERT INTO horsies_migrations
         (version, description, installed_on, success, checksum, execution_time)
     VALUES ($1, $2, now(), TRUE, $3, $4)",
    &[
        ParameterType::Int8,
        ParameterType::Text,
        ParameterType::Bytea,
        ParameterType::Int8,
    ],
);

static SETTLE_FIRST_LINE: TypedStatement = TypedStatement::new(
    "settle_first_line",
    "SELECT horsies_settle_first_line($1) AS outcome",
    &[ParameterType::Int4],
);

pub(crate) static SETTLE_LINE_ADVANCE: TypedStatement = TypedStatement::new(
    "settle_line_advance",
    "SELECT horsies_settle_line_advance($1) AS outcome",
    &[ParameterType::Int4],
);

static TRY_INSTALL_LOCK: TypedStatement = TypedStatement::new(
    "try_install_lock",
    "SELECT pg_try_advisory_lock($1) AS acquired",
    &[ParameterType::Int8],
);

static RELEASE_INSTALL_LOCK: TypedStatement = TypedStatement::new(
    "release_install_lock",
    "SELECT pg_advisory_unlock($1) AS released",
    &[ParameterType::Int8],
);

static TRY_INSTALL_LOCK_SHARED_IN_TRANSACTION: TypedStatement = TypedStatement::new(
    "try_install_lock_shared_in_transaction",
    "SELECT pg_try_advisory_xact_lock_shared($1) AS acquired",
    &[ParameterType::Int8],
);

pub(crate) static SET_LOCAL_LOCK_TIMEOUT: TypedStatement = TypedStatement::new(
    "set_local_lock_timeout",
    "SELECT set_config('lock_timeout', $1, true)",
    &[ParameterType::Text],
);

// ---- Classification types ----

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecordedRun {
    Succeeded,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AppliedMigration {
    version: i64,
    run: RecordedRun,
    checksum: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Bookkeeping {
    applied: Vec<AppliedMigration>,
    family: RecordedFamily,
}

struct CatalogRow {
    migrations_table: bool,
    schema_version_table: bool,
    family_table: bool,
    horsies_tables: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum SchemaFacts {
    NoLedger {
        schema_version_table: bool,
        horsies_tables: Vec<String>,
    },
    Ledger(Bookkeeping),
}

/// Whether bookkeeping records versions above this build's baseline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LaterMigrations {
    NotRecorded,
    OfOwnLine { newest: i64 },
}

/// Whether the stored release line admits migrations above this build's chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LaterMigrationsAdmission {
    OwnLine,
    NotAdmitted,
}

/// Result of checking baseline rows and any failed later rows when stored
/// versions extend past this build's newest migration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ChainBesideLaterRows {
    ChainWithNoFailedLater,
    NotTheChain,
    LaterMigrationFailed { version: i64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Classification {
    Settled(DatabaseState),
    AboveChain { stored: i64, family: RecordedFamily },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DatabaseState {
    Empty,
    Current {
        family: RecordedFamily,
        later: LaterMigrations,
    },
    Unsupported(SchemaRefusal),
}

// ---- Errors ----

/// Why a schema install failed.
#[derive(Debug, thiserror::Error)]
pub enum SchemaInstallError {
    /// The database holds objects or migrations this build refuses. Nothing changed.
    #[error("schema install refused: {0}")]
    Refused(SchemaRefusal),
    /// The database was installed by another client family. Nothing changed.
    #[error(
        "this database was installed by the {} client; this is the {} client, which installs \
         only into a database of its own family",
        stored.as_str(),
        own.as_str()
    )]
    OtherFamily {
        stored: ClientFamily,
        own: ClientFamily,
    },
    /// The stored family value is not a recognized client family.
    #[error("schema install refused: {0}")]
    UnknownStoredFamily(#[from] UnknownStoredFamily),
    /// The install advisory lock could not be acquired or released cleanly.
    #[error("schema install lock: {0}")]
    Lock(InstallLockFailure),
    /// A statement outside the migration transaction failed.
    #[error("schema install: {0}")]
    Statement(#[from] StatementFailure),
    /// A returned row violated its expected column shape.
    #[error("schema install: {0}")]
    RowDecode(#[from] RowDecodeError),
    /// A statement inside migration `version`'s transaction failed and rolled back.
    #[error("schema migration {version}: {failure}")]
    InMigration {
        version: i64,
        failure: StatementFailure,
    },
    /// Migration `version` hit `lock_timeout` (`55P03`) on every install attempt.
    #[error(
        "schema migration {version} waited for a lock longer than its lock wait of {} ms on \
         each of {INSTALL_MAX_ATTEMPTS} runs of the install: {failure}",
        lock_wait.as_millis()
    )]
    LockWaitExhausted {
        version: i64,
        lock_wait: Duration,
        failure: StatementFailure,
    },
    /// The stored release line read under the install lock refused this build.
    #[error("schema install refused: {0}")]
    ReleaseLine(ReleaseLineRefusal),
    /// The stored release line changed while preparing the install; retryable.
    #[error(
        "schema install: the stored release line changed between the check before the install \
         lock and the read under it; nothing was written"
    )]
    ReleaseLineChanged,
}

impl SchemaInstallError {
    /// Whether a later install can succeed with the same build and
    /// settings: the rule of its broker error
    /// ([`BrokerError::is_retryable`]). A refusal of the database, of its
    /// family or of its stored line as newer or superseded does not clear;
    /// a held or lost install lock, a line that is not admitted yet and a
    /// line that changed do; a failed statement by its cause (a lock wait met
    /// on every run of the install is SQLSTATE `55P03`, transient).
    pub(crate) fn is_retryable(&self) -> bool {
        match self {
            SchemaInstallError::Refused(_)
            | SchemaInstallError::OtherFamily { .. }
            | SchemaInstallError::UnknownStoredFamily(_)
            | SchemaInstallError::RowDecode(_) => false,
            SchemaInstallError::Lock(failure) => failure.is_retryable(),
            SchemaInstallError::Statement(failure)
            | SchemaInstallError::InMigration { failure, .. }
            | SchemaInstallError::LockWaitExhausted { failure, .. } => {
                crate::broker::error::is_retryable_statement_failure(failure)
            }
            SchemaInstallError::ReleaseLine(refusal) => match refusal {
                ReleaseLineRefusal::NotYetAdvanced { .. } => true,
                ReleaseLineRefusal::Newer { .. } | ReleaseLineRefusal::Superseded { .. } => false,
            },
            SchemaInstallError::ReleaseLineChanged => true,
        }
    }

    fn is_deadlock(&self) -> bool {
        match self {
            SchemaInstallError::Statement(StatementFailure::StatementRefused { cause, .. }) => {
                is_deadlock_cause(cause)
            }
            SchemaInstallError::InMigration {
                failure: StatementFailure::StatementRefused { cause, .. },
                ..
            } => is_deadlock_cause(cause),
            SchemaInstallError::Statement(
                StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. },
            )
            | SchemaInstallError::InMigration {
                failure: StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. },
                ..
            }
            | SchemaInstallError::Refused(_)
            | SchemaInstallError::OtherFamily { .. }
            | SchemaInstallError::UnknownStoredFamily(_)
            | SchemaInstallError::Lock(_)
            | SchemaInstallError::RowDecode(_)
            | SchemaInstallError::LockWaitExhausted { .. }
            | SchemaInstallError::ReleaseLine(_)
            | SchemaInstallError::ReleaseLineChanged => false,
        }
    }
}

/// Whether `cause` is PostgreSQL `lock_not_available` (`55P03`).
pub(crate) fn is_lock_wait_cause(cause: &RefusalCause) -> bool {
    *cause.server_error().code() == SqlState::LOCK_NOT_AVAILABLE
}

fn is_deadlock_cause(cause: &RefusalCause) -> bool {
    *cause.server_error().code() == SqlState::T_R_DEADLOCK_DETECTED
}

impl From<LineReadError> for SchemaInstallError {
    fn from(error: LineReadError) -> Self {
        match error {
            LineReadError::Statement(failure) => SchemaInstallError::Statement(failure),
            LineReadError::RowDecode(error) => SchemaInstallError::RowDecode(error),
        }
    }
}

impl From<SchemaInstallError> for BrokerError {
    fn from(error: SchemaInstallError) -> Self {
        match error {
            SchemaInstallError::Refused(refusal) => BrokerError::SchemaRefused(refusal),
            SchemaInstallError::OtherFamily { stored, own } => BrokerError::ClientFamilyMismatch {
                stored: RecordedFamily::Recorded(stored),
                own,
            },
            SchemaInstallError::UnknownStoredFamily(unknown) => {
                BrokerError::UnknownStoredFamily(unknown)
            }
            SchemaInstallError::Lock(failure) => BrokerError::InstallLock(failure),
            SchemaInstallError::Statement(failure) => BrokerError::Statement(failure),
            SchemaInstallError::InMigration { version, failure } => {
                tracing::error!(
                    version,
                    statement = failure.statement(),
                    "a statement of a schema migration failed: {failure}",
                );
                BrokerError::Statement(failure)
            }
            SchemaInstallError::RowDecode(error) => BrokerError::RowDecode(error),
            SchemaInstallError::LockWaitExhausted {
                version,
                lock_wait,
                failure,
            } => {
                tracing::error!(
                    version,
                    lock_wait_ms = u64::try_from(lock_wait.as_millis()).unwrap_or(u64::MAX),
                    runs = INSTALL_MAX_ATTEMPTS,
                    statement = failure.statement(),
                    "a schema migration met its lock wait on every run of the install",
                );
                BrokerError::Statement(failure)
            }
            SchemaInstallError::ReleaseLine(refusal) => BrokerError::ReleaseLine(refusal),
            SchemaInstallError::ReleaseLineChanged => BrokerError::ReleaseLineChanged,
        }
    }
}

// ---- Pure classification ----

fn classify(facts: SchemaFacts, baseline: &EmbeddedBaseline) -> Classification {
    match facts {
        SchemaFacts::NoLedger { horsies_tables, .. } if horsies_tables.is_empty() => {
            Classification::Settled(DatabaseState::Empty)
        }
        SchemaFacts::NoLedger {
            schema_version_table: true,
            horsies_tables,
        } => Classification::Settled(DatabaseState::Unsupported(SchemaRefusal::ZeroXPython {
            tables: horsies_tables,
        })),
        SchemaFacts::NoLedger {
            schema_version_table: false,
            horsies_tables,
        } => Classification::Settled(DatabaseState::Unsupported(
            SchemaRefusal::UnknownHorsiesObjects {
                tables: horsies_tables,
            },
        )),
        SchemaFacts::Ledger(bookkeeping) => classify_bookkeeping(bookkeeping, baseline),
    }
}

fn classify_bookkeeping(bookkeeping: Bookkeeping, baseline: &EmbeddedBaseline) -> Classification {
    let Bookkeeping { applied, family } = bookkeeping;
    let own = baseline.version;
    let versions: Vec<i64> = applied.iter().map(|row| row.version).collect();
    if let Some(&stored) = versions.last().filter(|stored| **stored > own) {
        return Classification::AboveChain { stored, family };
    }
    if versions.as_slice() != [own] {
        return Classification::Settled(DatabaseState::Unsupported(
            SchemaRefusal::ForeignMigrations { versions },
        ));
    }
    let Some(row) = applied.first() else {
        return Classification::Settled(DatabaseState::Unsupported(
            SchemaRefusal::ForeignMigrations { versions },
        ));
    };
    match (
        row.run,
        row.checksum.as_slice() == baseline.checksum.as_slice(),
    ) {
        (RecordedRun::Failed, _) => Classification::Settled(DatabaseState::Unsupported(
            SchemaRefusal::MigrationIncomplete {
                version: row.version,
            },
        )),
        (RecordedRun::Succeeded, false) => {
            Classification::Settled(DatabaseState::Unsupported(SchemaRefusal::MigrationEdited {
                version: row.version,
                stored_checksum: row.checksum.clone(),
                own_checksum: baseline.checksum.to_vec(),
            }))
        }
        (RecordedRun::Succeeded, true) => Classification::Settled(DatabaseState::Current {
            family,
            later: LaterMigrations::NotRecorded,
        }),
    }
}

fn chain_beside_later_rows(
    applied: &[AppliedMigration],
    baseline: &EmbeddedBaseline,
) -> ChainBesideLaterRows {
    let own = baseline.version;
    let (own_rows, later_rows): (Vec<&AppliedMigration>, Vec<&AppliedMigration>) =
        applied.iter().partition(|row| row.version <= own);
    let matches_baseline = match own_rows.as_slice() {
        [row] => {
            row.version == own
                && row.run == RecordedRun::Succeeded
                && row.checksum.as_slice() == baseline.checksum.as_slice()
        }
        _ => false,
    };
    if !matches_baseline {
        return ChainBesideLaterRows::NotTheChain;
    }
    match later_rows.iter().find(|row| row.run == RecordedRun::Failed) {
        Some(failed) => ChainBesideLaterRows::LaterMigrationFailed {
            version: failed.version,
        },
        None => ChainBesideLaterRows::ChainWithNoFailedLater,
    }
}

/// Evaluates rows returned by [`READ_CHAIN_ROWS_AND_LATER_FAILURES`] against
/// the default compact baseline.
#[cfg(feature = "web")]
pub(crate) fn rows_beside_the_embedded_chain(
    rows: &[Row],
) -> Result<ChainBesideLaterRows, RowDecodeError> {
    let applied = applied_migrations_of_chain_read(rows)?;
    Ok(chain_beside_later_rows(
        &applied,
        embedded_baseline(BaselineForm::Compact),
    ))
}

fn applied_migrations_of_chain_read(rows: &[Row]) -> Result<Vec<AppliedMigration>, RowDecodeError> {
    rows.iter()
        .map(|row| applied_migration(row, &READ_CHAIN_ROWS_AND_LATER_FAILURES))
        .collect()
}

/// Whether `reading` admits migrations recorded above this build's baseline.
pub(crate) fn later_migrations_admission(
    reading: LineReading,
    own: ReleaseLine,
) -> LaterMigrationsAdmission {
    match reading {
        LineReading::Stored {
            stage: LineStage::Settled { line },
            ..
        } if line == own => LaterMigrationsAdmission::OwnLine,
        LineReading::Stored {
            stage: LineStage::AdvanceRequested { from, .. },
            ..
        } if from == own => LaterMigrationsAdmission::OwnLine,
        LineReading::NoSchema
        | LineReading::SchemaBeforeLine
        | LineReading::NotSettled
        | LineReading::Stored { .. } => LaterMigrationsAdmission::NotAdmitted,
    }
}

// ---- Database state reads ----

async fn checkout(
    pool: &CorePool,
    first: &TypedStatement,
    deadline: WorkDeadline,
) -> Result<PooledConnection, SchemaInstallError> {
    pool.checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            SchemaInstallError::Statement(StatementFailure::NotSent {
                statement: first.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })
}

async fn read_catalog(
    connection: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<CatalogRow, SchemaInstallError> {
    let statement = &READ_SCHEMA_CATALOG;
    let limit = CATALOG_ROW_LIMIT;
    let rows = query_on(
        connection,
        log,
        &statement.bind().value(&limit).finish(),
        deadline,
    )
    .await?;
    let row = one_row(rows, statement)?;
    Ok(CatalogRow {
        migrations_table: column(&row, statement, "migrations_table")?,
        schema_version_table: column(&row, statement, "schema_version_table")?,
        family_table: column(&row, statement, "family_table")?,
        horsies_tables: column(&row, statement, "horsies_tables")?,
    })
}

fn applied_migration(
    row: &Row,
    statement: &TypedStatement,
) -> Result<AppliedMigration, RowDecodeError> {
    let version: i64 = column(row, statement, "version")?;
    let success: bool = column(row, statement, "success")?;
    let checksum: Vec<u8> = column(row, statement, "checksum")?;
    Ok(AppliedMigration {
        version,
        run: match success {
            true => RecordedRun::Succeeded,
            false => RecordedRun::Failed,
        },
        checksum,
    })
}

async fn read_bookkeeping(
    connection: &mut PooledConnection,
    family_table: bool,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<Bookkeeping, SchemaInstallError> {
    let statement = match family_table {
        true => &READ_BOOKKEEPING_WITH_FAMILY,
        false => &READ_BOOKKEEPING,
    };
    let limit = CATALOG_ROW_LIMIT;
    let rows = query_on(
        connection,
        log,
        &statement.bind().value(&limit).finish(),
        deadline,
    )
    .await?;
    let family_text: Option<String> = match rows.first() {
        Some(row) => column(row, statement, "family")?,
        None => None,
    };
    let family = recorded_family_from(family_text)?;
    let mut applied = Vec::with_capacity(rows.len());
    for row in &rows {
        applied.push(applied_migration(row, statement)?);
    }
    applied.reverse();
    Ok(Bookkeeping { applied, family })
}

async fn read_state_on(
    connection: &mut PooledConnection,
    baseline: &EmbeddedBaseline,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<DatabaseState, SchemaInstallError> {
    let catalog = read_catalog(connection, log, deadline).await?;
    let facts = match catalog.migrations_table {
        false => SchemaFacts::NoLedger {
            schema_version_table: catalog.schema_version_table,
            horsies_tables: catalog.horsies_tables,
        },
        true => SchemaFacts::Ledger(
            read_bookkeeping(connection, catalog.family_table, log, deadline).await?,
        ),
    };
    match classify(facts, baseline) {
        Classification::Settled(state) => Ok(state),
        Classification::AboveChain { stored, family } => {
            state_above_chain(connection, baseline, stored, family, log, deadline).await
        }
    }
}

async fn state_above_chain(
    connection: &mut PooledConnection,
    baseline: &EmbeddedBaseline,
    stored: i64,
    family: RecordedFamily,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<DatabaseState, SchemaInstallError> {
    let reading = read_line_on(connection, log, deadline).await?;
    if later_migrations_admission(reading, RELEASE_LINE) == LaterMigrationsAdmission::NotAdmitted {
        return Ok(DatabaseState::Unsupported(SchemaRefusal::SchemaNewer {
            stored,
            own: baseline.version,
        }));
    }
    let own = baseline.version;
    let limit = CATALOG_ROW_LIMIT;
    let rows = query_on(
        connection,
        log,
        &READ_CHAIN_ROWS_AND_LATER_FAILURES
            .bind()
            .value(&own)
            .value(&limit)
            .finish(),
        deadline,
    )
    .await?;
    let applied = applied_migrations_of_chain_read(&rows)?;
    match chain_beside_later_rows(&applied, baseline) {
        ChainBesideLaterRows::ChainWithNoFailedLater => Ok(DatabaseState::Current {
            family,
            later: LaterMigrations::OfOwnLine { newest: stored },
        }),
        ChainBesideLaterRows::LaterMigrationFailed { version } => Ok(DatabaseState::Unsupported(
            SchemaRefusal::MigrationIncomplete { version },
        )),
        ChainBesideLaterRows::NotTheChain => {
            Ok(DatabaseState::Unsupported(SchemaRefusal::SchemaNewer {
                stored,
                own,
            }))
        }
    }
}

// ---- Install orchestration ----

enum RunFailure {
    LockWaitMet {
        version: i64,
        lock_wait: MigrationLockWait,
        failure: StatementFailure,
    },
    Install(SchemaInstallError),
}

impl From<SchemaInstallError> for RunFailure {
    fn from(error: SchemaInstallError) -> Self {
        RunFailure::Install(error)
    }
}

impl From<StatementFailure> for RunFailure {
    fn from(failure: StatementFailure) -> Self {
        RunFailure::Install(SchemaInstallError::Statement(failure))
    }
}

impl From<LineReadError> for RunFailure {
    fn from(error: LineReadError) -> Self {
        RunFailure::Install(SchemaInstallError::from(error))
    }
}

/// Installs the 0.9.0 compact baseline schema on `pool` for client family `own`.
pub(crate) async fn install_schema_on(
    pool: &CorePool,
    own: ClientFamily,
    rule: InstallLineRule,
    lock: InstallLockPlan,
    log: StatementLog,
) -> Result<InstallRan, SchemaInstallError> {
    install_schema_with_form_on(pool, own, BaselineForm::Compact, rule, lock, log).await
}

/// Installs the 0.9.0 baseline schema in `form` ([`BaselineForm::Compact`] or
/// [`BaselineForm::Readable`]) on `pool` for client family `own`.
pub(crate) async fn install_schema_with_form_on(
    pool: &CorePool,
    own: ClientFamily,
    form: BaselineForm,
    rule: InstallLineRule,
    lock: InstallLockPlan,
    log: StatementLog,
) -> Result<InstallRan, SchemaInstallError> {
    let baseline = embedded_baseline(form);
    for attempt in 1..=INSTALL_MAX_ATTEMPTS {
        match run_install_once(pool, baseline, own, rule, lock, log).await {
            Ok(ran) => return Ok(ran),
            Err(RunFailure::LockWaitMet {
                version,
                lock_wait,
                failure,
            }) => {
                if attempt == INSTALL_MAX_ATTEMPTS {
                    return Err(SchemaInstallError::LockWaitExhausted {
                        version,
                        lock_wait: lock_wait.duration(),
                        failure,
                    });
                }
                tracing::warn!(
                    attempt,
                    version,
                    lock_wait_ms =
                        u64::try_from(lock_wait.duration().as_millis()).unwrap_or(u64::MAX),
                    "schema migration {version} met its lock wait; retrying install",
                );
                sleep(retry_backoff(attempt)).await;
            }
            Err(RunFailure::Install(error)) if error.is_deadlock() => {
                if attempt == INSTALL_MAX_ATTEMPTS {
                    return Err(error);
                }
                tracing::warn!(
                    attempt,
                    %error,
                    "schema install met a deadlock; retrying: {error}",
                );
                sleep(retry_backoff(attempt)).await;
            }
            Err(RunFailure::Install(error)) => return Err(error),
        }
    }
    unreachable!("INSTALL_MAX_ATTEMPTS is at least 1")
}

fn retry_backoff(attempt: u32) -> Duration {
    let scale = 1_u64.checked_shl(attempt.saturating_sub(1)).unwrap_or(16);
    let jitter_ms = rand::rng().random_range(0..=200_u64).saturating_mul(scale);
    Duration::from_millis(50_u64.saturating_add(jitter_ms))
}

async fn run_install_once(
    pool: &CorePool,
    baseline: &EmbeddedBaseline,
    own: ClientFamily,
    rule: InstallLineRule,
    lock: InstallLockPlan,
    log: StatementLog,
) -> Result<InstallRan, RunFailure> {
    // Fast path: check schema state with no install lock.
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout(pool, &READ_SCHEMA_CATALOG, deadline).await?;
    let state = read_state_on(&mut connection, baseline, log, deadline).await?;
    match state {
        DatabaseState::Current {
            family: RecordedFamily::Recorded(stored),
            ..
        } if stored == own => {
            confirm_ready_install(&mut connection, log, deadline).await?;
            return Ok(InstallRan::NoMigration);
        }
        DatabaseState::Current {
            family: RecordedFamily::Recorded(stored),
            ..
        } => {
            return Err(RunFailure::Install(SchemaInstallError::OtherFamily {
                stored,
                own,
            }));
        }
        DatabaseState::Unsupported(refusal) => {
            return Err(RunFailure::Install(SchemaInstallError::Refused(refusal)));
        }
        DatabaseState::Empty
        | DatabaseState::Current {
            family: RecordedFamily::NotRecorded,
            ..
        } => {
            drop(connection);
        }
    }

    // Slow path: serialize under the exclusive install advisory lock.
    let mut session = LockSession::acquire(pool, lock, log).await?;
    let outcome = install_under_lock(&mut session, baseline, own, rule, log).await;
    let released = session.release(lock.key, log).await;
    match (outcome, released) {
        (Ok(ran), Ok(())) => Ok(ran),
        (Ok(_), Err(release_error)) => Err(RunFailure::Install(release_error)),
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(release_error)) => {
            tracing::warn!(
                error = %release_error,
                "schema install lock was not released cleanly after a failed install: {release_error}",
            );
            Err(error)
        }
    }
}

async fn install_under_lock(
    session: &mut LockSession,
    baseline: &EmbeddedBaseline,
    own: ClientFamily,
    rule: InstallLineRule,
    log: StatementLog,
) -> Result<InstallRan, RunFailure> {
    let deadline = session.held.step_deadline();
    let reading = read_line_on(&mut session.attempt.connection, log, deadline).await?;
    check_line_under_lock(reading, rule)?;

    let state = read_state_on(&mut session.attempt.connection, baseline, log, deadline).await?;
    match state {
        DatabaseState::Empty => {
            apply_baseline_transaction(
                &mut session.attempt.connection,
                &session.held,
                baseline,
                own,
                log,
            )
            .await?;
            Ok(InstallRan::Migrations)
        }
        DatabaseState::Current {
            family: RecordedFamily::Recorded(stored),
            ..
        } if stored == own => {
            if reading == LineReading::NotSettled {
                settle_first_line_autocommit(
                    &mut session.attempt.connection,
                    RELEASE_LINE,
                    log,
                    session.held.step_deadline(),
                )
                .await?;
            } else {
                confirm_ready_install(
                    &mut session.attempt.connection,
                    log,
                    session.held.step_deadline(),
                )
                .await?;
            }
            Ok(InstallRan::NoMigration)
        }
        DatabaseState::Current {
            family: RecordedFamily::NotRecorded,
            ..
        } => {
            let step_deadline = session.held.step_deadline();
            record_family(&mut session.attempt.connection, own, log, step_deadline).await?;
            if reading == LineReading::NotSettled {
                settle_first_line_autocommit(
                    &mut session.attempt.connection,
                    RELEASE_LINE,
                    log,
                    session.held.step_deadline(),
                )
                .await?;
            } else {
                confirm_ready_install(
                    &mut session.attempt.connection,
                    log,
                    session.held.step_deadline(),
                )
                .await?;
            }
            Ok(InstallRan::NoMigration)
        }
        DatabaseState::Current {
            family: RecordedFamily::Recorded(stored),
            ..
        } => Err(RunFailure::Install(SchemaInstallError::OtherFamily {
            stored,
            own,
        })),
        DatabaseState::Unsupported(refusal) => {
            Err(RunFailure::Install(SchemaInstallError::Refused(refusal)))
        }
    }
}

fn check_line_under_lock(
    reading: LineReading,
    rule: InstallLineRule,
) -> Result<(), SchemaInstallError> {
    match rule {
        InstallLineRule::FirstOperation(role) => {
            match line_verdict_under_install_lock(reading, RELEASE_LINE, role) {
                LineVerdict::Current => Ok(()),
                LineVerdict::Refuse(refusal) => Err(SchemaInstallError::ReleaseLine(refusal)),
            }
        }
        InstallLineRule::Upgrade => match reading {
            LineReading::NoSchema | LineReading::NotSettled => Ok(()),
            LineReading::Stored {
                stage: LineStage::Settled { line },
                ..
            } if line == RELEASE_LINE => Ok(()),
            LineReading::Stored {
                stage: LineStage::AdvanceRequested { from, .. },
                ..
            } if from == RELEASE_LINE => Ok(()),
            LineReading::Stored {
                stage: LineStage::Migrating { to, .. },
                ..
            } if to == RELEASE_LINE => Ok(()),
            LineReading::SchemaBeforeLine | LineReading::Stored { .. } => {
                Err(SchemaInstallError::ReleaseLineChanged)
            }
        },
    }
}

async fn apply_baseline_transaction(
    connection: &mut PooledConnection,
    held: &InstallLockHeld,
    baseline: &EmbeddedBaseline,
    own: ClientFamily,
    log: StatementLog,
) -> Result<(), RunFailure> {
    let lock_wait = exclusive_lock_wait(held.caller_work_bound());
    let deadline = held.step_deadline();
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(|failure| migration_failure(baseline.version, lock_wait, failure))?;

    let lock_timeout_text = lock_wait.setting();
    if let Err(failure) = query_in(
        &mut transaction,
        log,
        &SET_LOCAL_LOCK_TIMEOUT
            .bind()
            .value(&lock_timeout_text)
            .finish(),
        deadline,
    )
    .await
    {
        let _rolled_back: RollbackOutcome = transaction.rollback(held.step_deadline()).await;
        return Err(migration_failure(baseline.version, lock_wait, failure));
    }

    let started = Instant::now();
    if let Err(failure) = transaction
        .run_schema_change(&SchemaChange::of(&baseline.script), held)
        .await
    {
        let _rolled_back: RollbackOutcome = transaction.rollback(held.step_deadline()).await;
        return Err(migration_failure(baseline.version, lock_wait, failure));
    }
    let elapsed_ns = i64::try_from(started.elapsed().as_nanos()).unwrap_or(i64::MAX);

    let post_ddl_deadline = held.step_deadline();
    let checksum_bytes = baseline.checksum.to_vec();
    if let Err(failure) = execute_in(
        &mut transaction,
        log,
        &RECORD_MIGRATION
            .bind()
            .value(&baseline.version)
            .value(&baseline.description)
            .value(&checksum_bytes)
            .value(&elapsed_ns)
            .finish(),
        post_ddl_deadline,
    )
    .await
    {
        let _rolled_back: RollbackOutcome = transaction.rollback(held.step_deadline()).await;
        return Err(migration_failure(baseline.version, lock_wait, failure));
    }

    let family = own.as_str();
    if let Err(failure) = execute_in(
        &mut transaction,
        log,
        &RECORD_CLIENT_FAMILY.bind().value(&family).finish(),
        post_ddl_deadline,
    )
    .await
    {
        let _rolled_back: RollbackOutcome = transaction.rollback(held.step_deadline()).await;
        return Err(migration_failure(baseline.version, lock_wait, failure));
    }

    if let Err(error) =
        settle_first_line_in(&mut transaction, RELEASE_LINE, log, post_ddl_deadline).await
    {
        let _rolled_back: RollbackOutcome = transaction.rollback(held.step_deadline()).await;
        return Err(match error {
            SchemaInstallError::Statement(failure) => {
                migration_failure(baseline.version, lock_wait, failure)
            }
            other => RunFailure::Install(other),
        });
    }

    transaction
        .commit(held.step_deadline())
        .await
        .map_err(|failure| migration_failure(baseline.version, lock_wait, failure))?;
    Ok(())
}

fn migration_failure(
    version: i64,
    lock_wait: MigrationLockWait,
    failure: StatementFailure,
) -> RunFailure {
    match &failure {
        StatementFailure::StatementRefused { cause, .. } if is_lock_wait_cause(cause) => {
            RunFailure::LockWaitMet {
                version,
                lock_wait,
                failure,
            }
        }
        StatementFailure::StatementRefused { .. }
        | StatementFailure::NotSent { .. }
        | StatementFailure::OutcomeUnknown { .. } => {
            RunFailure::Install(SchemaInstallError::InMigration { version, failure })
        }
    }
}

async fn settle_first_line_in(
    transaction: &mut Transaction<'_>,
    own: ReleaseLine,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), SchemaInstallError> {
    let statement = &SETTLE_FIRST_LINE;
    let line = own.as_sql();
    let rows = query_in(
        transaction,
        log,
        &statement.bind().value(&line).finish(),
        deadline,
    )
    .await?;
    decode_settle_first_line(rows, statement)
}

async fn settle_first_line_autocommit(
    connection: &mut PooledConnection,
    own: ReleaseLine,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), SchemaInstallError> {
    let statement = &SETTLE_FIRST_LINE;
    let line = own.as_sql();
    let rows = query_on(
        connection,
        log,
        &statement.bind().value(&line).finish(),
        deadline,
    )
    .await?;
    decode_settle_first_line(rows, statement)
}

fn decode_settle_first_line(
    rows: Vec<Row>,
    statement: &TypedStatement,
) -> Result<(), SchemaInstallError> {
    let outcome: String = column(&one_row(rows, statement)?, statement, "outcome")?;
    match outcome.as_str() {
        "SETTLED" | "LINE_RECORDED" => Ok(()),
        other => Err(SchemaInstallError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("unknown first line outcome {other:?}"),
        })),
    }
}

async fn confirm_ready_install(
    connection: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), StatementFailure> {
    let _rows = query_on(
        connection,
        log,
        &CONFIRM_READY_INSTALL.bind().finish(),
        deadline,
    )
    .await?;
    Ok(())
}

async fn record_family(
    connection: &mut PooledConnection,
    own: ClientFamily,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), StatementFailure> {
    let family = own.as_str();
    log.log(&RECORD_CLIENT_FAMILY);
    let _recorded = connection
        .execute(
            &RECORD_CLIENT_FAMILY.bind().value(&family).finish(),
            deadline,
        )
        .await?;
    Ok(())
}

// ---- Session install advisory lock ----

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LockHold {
    MayHold,
    NotHeld,
}

struct LockAttempt {
    connection: PooledConnection,
    hold: LockHold,
}

impl Drop for LockAttempt {
    fn drop(&mut self) {
        match self.hold {
            LockHold::MayHold => self.connection.discard(),
            LockHold::NotHeld => {}
        }
    }
}

struct LockSession {
    attempt: LockAttempt,
    held: InstallLockHeld,
}

impl LockSession {
    async fn acquire(
        pool: &CorePool,
        lock: InstallLockPlan,
        log: StatementLog,
    ) -> Result<LockSession, SchemaInstallError> {
        let mut deadline = pool.caller_work_deadline();
        let connection = checkout(pool, &TRY_INSTALL_LOCK, deadline).await?;
        let mut attempt = LockAttempt {
            connection,
            hold: LockHold::MayHold,
        };
        let started = Instant::now();
        loop {
            let rows = query_on(
                &mut attempt.connection,
                log,
                &TRY_INSTALL_LOCK.bind().value(&lock.key).finish(),
                deadline,
            )
            .await?;
            let acquired: bool = column(
                &one_row(rows, &TRY_INSTALL_LOCK)?,
                &TRY_INSTALL_LOCK,
                "acquired",
            )?;
            match (acquired, started.elapsed() >= lock.wait) {
                (true, _) => {
                    return Ok(LockSession {
                        attempt,
                        held: InstallLockHeld::acquired(pool.caller_work_bound()),
                    });
                }
                (false, true) => {
                    attempt.hold = LockHold::NotHeld;
                    return Err(SchemaInstallError::Lock(
                        InstallLockFailure::WaitBoundReached { waited: lock.wait },
                    ));
                }
                (false, false) => {
                    sleep(INSTALL_LOCK_POLL).await;
                    deadline = pool.caller_work_deadline();
                }
            }
        }
    }

    async fn release(mut self, key: i64, log: StatementLog) -> Result<(), SchemaInstallError> {
        let deadline = self.held.step_deadline();
        match release_lock(&mut self.attempt.connection, key, log, deadline).await {
            Ok(true) => {
                self.attempt.hold = LockHold::NotHeld;
                Ok(())
            }
            Ok(false) => Err(SchemaInstallError::Lock(InstallLockFailure::OwnershipLost)),
            Err(failure) => {
                tracing::warn!(
                    error = %failure,
                    "releasing the schema install lock failed: {failure}; the connection is \
                     discarded",
                );
                Err(SchemaInstallError::Lock(InstallLockFailure::OwnershipLost))
            }
        }
    }
}

async fn release_lock(
    connection: &mut PooledConnection,
    key: i64,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<bool, SchemaInstallError> {
    let rows = query_on(
        connection,
        log,
        &RELEASE_INSTALL_LOCK.bind().value(&key).finish(),
        deadline,
    )
    .await?;
    column(
        &one_row(rows, &RELEASE_INSTALL_LOCK)?,
        &RELEASE_INSTALL_LOCK,
        "released",
    )
    .map_err(SchemaInstallError::from)
}

// ---- Shared install lock read of release line ----

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SharedTry {
    Read(LineReading),
    InstallHeld,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct JitterShare(u16);

impl JitterShare {
    const WHOLE: u16 = 1000;

    fn of(self, span: Duration) -> Duration {
        span.saturating_mul(u32::from(self.0)) / u32::from(Self::WHOLE)
    }
}

trait PauseJitter {
    fn next_share(&mut self) -> JitterShare;
}

struct RandomPauseJitter;

impl PauseJitter for RandomPauseJitter {
    fn next_share(&mut self) -> JitterShare {
        JitterShare(rand::rng().random_range(0..=JitterShare::WHOLE))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SharedTryPauses {
    ceiling: Duration,
}

impl SharedTryPauses {
    fn new() -> SharedTryPauses {
        SharedTryPauses {
            ceiling: SHARED_TRY_SHORTEST_PAUSE,
        }
    }

    fn next(&mut self, share: JitterShare) -> Duration {
        let floor = (self.ceiling / 2).max(SHARED_TRY_SHORTEST_PAUSE);
        let pause = floor + share.of(self.ceiling.saturating_sub(floor));
        self.ceiling = self.ceiling.saturating_mul(2).min(SHARED_TRY_LONGEST_PAUSE);
        pause
    }
}

/// Reads the stored release line once under the install advisory lock in
/// transaction-scoped share mode (`pg_try_advisory_xact_lock_shared`), retrying
/// with jittered backoff up to `lock.wait` while an exclusive installer holds it.
pub(crate) async fn read_line_under_install_lock(
    pool: &CorePool,
    lock: InstallLockPlan,
    log: StatementLog,
) -> Result<LineReading, LockedLineReadError> {
    read_line_under_install_lock_with(pool, lock, log, &mut RandomPauseJitter).await
}

async fn read_line_under_install_lock_with<J: PauseJitter>(
    pool: &CorePool,
    lock: InstallLockPlan,
    log: StatementLog,
    jitter: &mut J,
) -> Result<LineReading, LockedLineReadError> {
    let started = Instant::now();
    let mut deadline = pool.caller_work_deadline();
    let mut connection = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            LockedLineReadError::Read(LineReadError::Statement(StatementFailure::NotSent {
                statement: TRY_INSTALL_LOCK_SHARED_IN_TRANSACTION.name(),
                cause: NotSentCause::Checkout(cause),
            }))
        })?;
    let mut pauses = SharedTryPauses::new();
    loop {
        let tried = shared_try(&mut connection, lock, log, deadline)
            .await
            .map_err(LockedLineReadError::Read)?;
        let waited = started.elapsed();
        match (tried, waited >= lock.wait) {
            (SharedTry::Read(reading), _) => return Ok(reading),
            (SharedTry::InstallHeld, true) => {
                return Err(LockedLineReadError::InstallLock { waited: lock.wait });
            }
            (SharedTry::InstallHeld, false) => {
                let pause = pauses.next(jitter.next_share());
                sleep(pause.min(lock.wait.saturating_sub(waited))).await;
                deadline = pool.caller_work_deadline();
            }
        }
    }
}

async fn shared_try(
    connection: &mut PooledConnection,
    lock: InstallLockPlan,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<SharedTry, LineReadError> {
    let statement = &TRY_INSTALL_LOCK_SHARED_IN_TRANSACTION;
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(LineReadError::Statement)?;
    let rows = query_in(
        &mut transaction,
        log,
        &statement.bind().value(&lock.key).finish(),
        deadline,
    )
    .await
    .map_err(LineReadError::Statement)?;
    let row = one_row(rows, statement).map_err(LineReadError::RowDecode)?;
    let acquired: bool = column(&row, statement, "acquired").map_err(LineReadError::RowDecode)?;
    let tried = match acquired {
        true => SharedTry::Read(read_line_in(&mut transaction, log, deadline).await?),
        false => SharedTry::InstallHeld,
    };
    match transaction.rollback(deadline).await {
        RollbackOutcome::RolledBack => {}
        RollbackOutcome::ConnectionDiscarded(reason) => tracing::warn!(
            reason = ?reason,
            "the read transaction under the schema install lock did not roll back; the \
             connection is discarded, and the server ends the transaction and its lock",
        ),
    }
    Ok(tried)
}

#[cfg(test)]
mod tests;
