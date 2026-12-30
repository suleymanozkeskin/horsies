//! The 0.9.0 schema install: the embedded migration chain, its bookkeeping
//! in [`MIGRATIONS_TABLE`], the install advisory lock and the client family
//! record, on the statement layer ([`perennial_core_db::db`]).
//!
//! The chain of this build is the baseline, version
//! [`BASELINE_MIGRATION_VERSION`] (`1`), followed by the migrations of
//! [`LATER_MIGRATIONS`]. The default install applies
//! [`BaselineForm::RowRules`] (the bookkeeping tables, the readable baseline
//! schema, the generated row rule functions, the bookkeeping helpers and the
//! task and workflow functions) in one `READ COMMITTED` transaction with one
//! SHA-384 checksum over the concatenated UTF-8 bytes.
//! [`BaselineForm::Readable`] omits the generated row rule functions for
//! dual-form verification tests.
//!
//! Every object lives in the schema [`PERENNIAL_SCHEMA`]. The target rule:
//! - no schema [`PERENNIAL_SCHEMA`], or an empty one (no relation, function,
//!   type or sequence; a DBA may create it for a role with no `CREATE`
//!   right on the database): the install runs;
//! - the schema holds this build's chain (each bookkeeping row a version and
//!   checksum of this build, and the client family of this build): nothing
//!   is installed;
//! - the schema holds a prefix of this build's chain: the install applies
//!   each later migration in its own transaction. A migration whose
//!   `min_compatible_version` is above the `schema_version` of a live worker
//!   is refused ([`SchemaRefusal::LiveWorkersBelowMinimum`]), with the live
//!   workers named;
//! - the schema holds this build's chain and newer rows that admit this
//!   build (`min_compatible_version` at most this build's version): nothing
//!   is installed ([`DatabaseState::CompatibleNewer`]);
//! - otherwise the install writes nothing and is refused with one cause per
//!   state ([`SchemaRefusal`], [`SchemaInstallError::OtherFamily`]).
//!
//! Each migration is one transaction, so a bookkeeping row exists only for a
//! version whose text committed: the bookkeeping records no failed run, and
//! the chain never stands without its family row. A chain with no family
//! row is not this build's chain ([`SchemaContent::NoClientFamily`]); a
//! stored family that the table CHECK refuses is a defect, and its read
//! fails loud.
//!
//! Install flow ([`install_schema_on`]):
//! 1. Read the catalog and the bookkeeping with no lock. A database that
//!    holds this build's chain takes no install lock, confirms synchronous
//!    replication (`perennial_commit_waits_for_replication()`), and returns
//!    [`InstallRan::NoMigration`]. A refused database is refused without the
//!    lock and without a write.
//! 2. Otherwise take the exclusive session install advisory lock
//!    ([`InstallLockPlan`]), read the state again under the lock, and apply
//!    the baseline in one `READ COMMITTED` transaction: `CREATE SCHEMA` when
//!    the schema does not exist, the schema as the search path of the
//!    transaction (`SET LOCAL`, so the baseline files name their objects
//!    with no schema), the baseline text,
//!    the bookkeeping row of version `1` and the client family row. Then
//!    apply each later migration that the database lacks, in a transaction of
//!    its own, and release the lock. An install that ends between two
//!    migrations leaves a prefix of the chain, and the next install goes on.
//! 3. A deadlock (`40P01`) or lock timeout (`55P03`) retries up to
//!    [`INSTALL_MAX_ATTEMPTS`] times with jittered backoff.

use std::sync::OnceLock;
use std::time::Duration;

use rand::RngExt;
use sha2::{Digest, Sha256, Sha384};
use tokio::time::{sleep, Instant};
use tokio_postgres::error::SqlState;

use crate::broker::client_family::{recorded_family_from, RecordedFamily, RECORD_CLIENT_FAMILY};
use crate::broker::core_rows::{column, execute_in, one_row, query_in, read_on, StatementLog};
use crate::broker::error::{BrokerError, InstallLockFailure};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CheckoutClass, CorePool, InstallLockHeld, InstallLockTry, InstallLockTryFailure,
    IsolationLevel, NotSentCause, ParameterType, PooledConnection, RefusalCause, RollbackOutcome,
    Row, SchemaChangeText, SqlScript, StatementFailure, Transaction, TypedStatement, WorkDeadline,
    PERENNIAL_SCHEMA, PERENNIAL_SEARCH_PATH, TRY_INSTALL_LOCK,
};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::length::postgres_millis_setting;

pub(crate) mod chain;
mod schema_refusal;

pub(crate) use chain::StoredMigration;
use chain::{classify_chain, ChainRefusal, ChainState, ShippedChain, ShippedMigration};
pub use schema_refusal::{LiveWorkerBelow, LiveWorkersBelow, SchemaContent, SchemaRefusal};

/// Name of the Perennial-owned migrations bookkeeping table.
pub const MIGRATIONS_TABLE: &str = "perennial_migrations";

/// Version of the baseline migration: the first version of the chain.
pub const BASELINE_MIGRATION_VERSION: i64 = 1;

/// `min_compatible_version` of the baseline row: every version of the chain
/// works on a database that holds only the baseline.
pub const BASELINE_MIN_COMPATIBLE_VERSION: i64 = 1;

/// The lowest supported PostgreSQL server version, as `server_version_num`:
/// PostgreSQL 16.0. The supported range is PostgreSQL 16 to 18.
pub const MINIMUM_SERVER_VERSION_NUM: i32 = 160_000;

/// The most live workers that a refusal of a migration names; the refusal
/// also states the total.
const LIVE_WORKERS_NAMED_MAXIMUM: i64 = 32;

/// A migration that a build ships after the baseline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LaterMigration {
    /// The version of the migration: above the version of every migration
    /// before it.
    pub(crate) version: i64,
    /// The oldest build version that works on a database that holds the
    /// migration: at least `1` and at most `version`.
    pub(crate) min_compatible_version: i64,
    /// Stored in [`MIGRATIONS_TABLE`].
    pub(crate) description: &'static str,
    /// The text of the migration. It runs with the schema as the search
    /// path, in one `READ COMMITTED` transaction.
    pub(crate) sql: &'static str,
}

/// The migrations after the baseline that this build ships, versions
/// ascending. 0.9.0 ships the baseline only.
pub(crate) const LATER_MIGRATIONS: &[LaterMigration] = &[LaterMigration {
    version: 2,
    // A build of version 1 reads neither the seat end `NOT_HELD_BY_WORKER` nor the
    // error code `ATTEMPT_LOST_NOT_HELD_BY_WORKER`.
    min_compatible_version: 2,
    description: "work that its worker does not hold",
    sql: include_str!("../../migrations/0002_not_held_by_worker.sql"),
}];

/// Description stored in [`MIGRATIONS_TABLE`] for the default baseline install.
const DEFAULT_BASELINE_DESCRIPTION: &str = "baseline schema";

/// Description stored in [`MIGRATIONS_TABLE`] for the readable baseline install.
const READABLE_BASELINE_DESCRIPTION: &str = "baseline schema (readable CHECK form)";

// One constant for each baseline file, as a `(file name, text)` pair: the two lists
// below name the same texts.
const BOOKKEEPING_FILE: (&str, &str) = (
    "0000_bookkeeping.sql",
    include_str!("../../baseline/0000_bookkeeping.sql"),
);
const SCHEMA_FILE: (&str, &str) = (
    "0001_schema.sql",
    include_str!("../../baseline/0001_schema.sql"),
);
const ROW_RULES_FILE: (&str, &str) = (
    "0002_row_rules.sql",
    include_str!("../../baseline/0002_row_rules.sql"),
);
const BOOKKEEPING_HELPERS_FILE: (&str, &str) = (
    "0003_bookkeeping_helpers.sql",
    include_str!("../../baseline/0003_bookkeeping_helpers.sql"),
);
const TASK_FUNCTIONS_FILE: (&str, &str) = (
    "0004_task_functions.sql",
    include_str!("../../baseline/0004_task_functions.sql"),
);
const WORKFLOW_FUNCTIONS_FILE: (&str, &str) = (
    "0005_workflow_functions.sql",
    include_str!("../../baseline/0005_workflow_functions.sql"),
);

/// The files of the default baseline migration as `(file name, text)` pairs, in
/// apply order. A `static`, because the client libraries read it: a `const` would
/// store the texts again in each crate that names it.
pub static BASELINE_SQL_FILE_TEXTS: &[(&str, &str)] = &[
    BOOKKEEPING_FILE,
    SCHEMA_FILE,
    ROW_RULES_FILE,
    BOOKKEEPING_HELPERS_FILE,
    TASK_FUNCTIONS_FILE,
    WORKFLOW_FUNCTIONS_FILE,
];

/// The files of the baseline migration in readable CHECK form (without
/// `0002_row_rules.sql`), as `(file name, text)` pairs in apply order.
pub static READABLE_BASELINE_SQL_FILE_TEXTS: &[(&str, &str)] = &[
    BOOKKEEPING_FILE,
    SCHEMA_FILE,
    BOOKKEEPING_HELPERS_FILE,
    TASK_FUNCTIONS_FILE,
    WORKFLOW_FUNCTIONS_FILE,
];

/// Which CHECK-constraint form of the baseline schema to install.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BaselineForm {
    /// Production default: applies `0002_row_rules.sql` after
    /// `0001_schema.sql`, so each table holds its CHECKs as the rules of one
    /// function.
    RowRules,
    /// Readable CHECK form: omits `0002_row_rules.sql` for dual-form tests,
    /// so each table holds the CHECKs of `0001_schema.sql`.
    Readable,
}

/// Bytes in a SHA-384 checksum.
const CHECKSUM_BYTES: usize = 48;

/// Materialized baseline migration metadata for one [`BaselineForm`].
struct EmbeddedBaseline {
    version: i64,
    description: &'static str,
    /// Names the migration in errors and logs.
    name: &'static str,
    /// The files of the migration, in apply order. They run as one text, with no
    /// separator; the text is joined only when the migration runs.
    files: &'static [(&'static str, &'static str)],
    checksum: [u8; CHECKSUM_BYTES],
    /// The migrations after the baseline, versions ascending.
    later: Vec<EmbeddedLater>,
}

/// One migration after the baseline, with its checksum and script.
#[derive(Debug)]
struct EmbeddedLater {
    version: i64,
    min_compatible_version: i64,
    description: &'static str,
    script: SqlScript,
    checksum: [u8; CHECKSUM_BYTES],
}

impl EmbeddedLater {
    fn build(migration: &LaterMigration) -> EmbeddedLater {
        let mut checksum = [0_u8; CHECKSUM_BYTES];
        checksum.copy_from_slice(Sha384::digest(migration.sql.as_bytes()).as_slice());
        EmbeddedLater {
            version: migration.version,
            min_compatible_version: migration.min_compatible_version,
            description: migration.description,
            script: SqlScript::new("later_migration", migration.sql),
            checksum,
        }
    }
}

impl EmbeddedBaseline {
    fn build(form: BaselineForm) -> EmbeddedBaseline {
        EmbeddedBaseline::build_with(form, LATER_MIGRATIONS)
    }

    /// The baseline in `form`, followed by the migrations `later`.
    fn build_with(form: BaselineForm, later: &[LaterMigration]) -> EmbeddedBaseline {
        let (name, description, files) = match form {
            BaselineForm::RowRules => (
                "migration_1_baseline_row_rules",
                DEFAULT_BASELINE_DESCRIPTION,
                BASELINE_SQL_FILE_TEXTS,
            ),
            BaselineForm::Readable => (
                "migration_1_baseline_readable",
                READABLE_BASELINE_DESCRIPTION,
                READABLE_BASELINE_SQL_FILE_TEXTS,
            ),
        };
        let mut checksum = [0_u8; CHECKSUM_BYTES];
        let mut digest = Sha384::new();
        for (_name, text) in files {
            digest.update(text.as_bytes());
        }
        checksum.copy_from_slice(digest.finalize().as_slice());
        EmbeddedBaseline {
            version: BASELINE_MIGRATION_VERSION,
            description,
            name,
            files,
            checksum,
            later: later.iter().map(EmbeddedLater::build).collect(),
        }
    }
}

/// The chain that this build ships for `baseline`: the baseline and its
/// later migrations.
fn shipped_chain_of(baseline: &EmbeddedBaseline) -> ShippedChain {
    let first = ShippedChain::single(ShippedMigration {
        version: baseline.version,
        checksum: baseline.checksum.to_vec(),
        min_compatible_version: BASELINE_MIN_COMPATIBLE_VERSION,
    });
    baseline.later.iter().fold(first, |chain, later| {
        chain.then(ShippedMigration {
            version: later.version,
            checksum: later.checksum.to_vec(),
            min_compatible_version: later.min_compatible_version,
        })
    })
}

/// The chain that this build installs (the default baseline). An app admits
/// a database against it.
pub(crate) fn shipped_chain() -> ShippedChain {
    shipped_chain_of(embedded_baseline(BaselineForm::RowRules))
}

fn embedded_baseline(form: BaselineForm) -> &'static EmbeddedBaseline {
    match form {
        BaselineForm::RowRules => {
            static ROW_RULES: OnceLock<EmbeddedBaseline> = OnceLock::new();
            ROW_RULES.get_or_init(|| EmbeddedBaseline::build(BaselineForm::RowRules))
        }
        BaselineForm::Readable => {
            static READABLE: OnceLock<EmbeddedBaseline> = OnceLock::new();
            READABLE.get_or_init(|| EmbeddedBaseline::build(BaselineForm::Readable))
        }
    }
}

/// Every SQL file of the default baseline migration in apply order,
/// tagged with [`BASELINE_MIGRATION_VERSION`].
pub fn migration_sql_file_texts() -> Vec<(i64, &'static str, &'static str)> {
    BASELINE_SQL_FILE_TEXTS
        .iter()
        .map(|(name, text)| (BASELINE_MIGRATION_VERSION, *name, *text))
        .collect()
}

/// One SQL text of the install chain of this build.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstallChainText {
    /// The migration that the text belongs to.
    pub version: i64,
    /// The file name of a baseline text, the description of a later migration.
    pub name: &'static str,
    pub sql: &'static str,
}

/// Every SQL text that an install of this build runs in an empty database, in
/// the order of the install: the files of the baseline, then each later
/// migration. The install also writes the bookkeeping rows, which are not in
/// these texts. A text names its objects by the search path `perennial`.
pub fn install_chain_sql_texts() -> impl Iterator<Item = InstallChainText> {
    let baseline = BASELINE_SQL_FILE_TEXTS
        .iter()
        .map(|(name, sql)| InstallChainText {
            version: BASELINE_MIGRATION_VERSION,
            name,
            sql,
        });
    let later = LATER_MIGRATIONS.iter().map(|migration| InstallChainText {
        version: migration.version,
        name: migration.description,
        sql: migration.sql,
    });
    baseline.chain(later)
}

/// Highest embedded migration version of this build: the version of its
/// last migration.
pub fn expected_schema_version() -> i64 {
    shipped_chain().newest().version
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
        MigrationLockWait(wait.clamp(LOCK_WAIT_FLOOR, LOCK_WAIT_SERVER_MAXIMUM))
    }

    pub(crate) fn duration(self) -> Duration {
        self.0
    }

    pub(crate) fn setting(self) -> String {
        postgres_millis_setting(self.0)
    }
}

/// Lock wait of an exclusive schema transaction, bounded by the pool's caller work bound.
pub(crate) fn exclusive_lock_wait(caller_work_bound: Duration) -> MigrationLockWait {
    MigrationLockWait::within_bounds(caller_work_bound)
}

/// Lock wait of a handle that waits for the install lock in share mode
/// before it reads the family. The wait is a part of its first wait for a
/// connection, so it has the bound of a checkout (`checkout_wait_bound`).
pub(crate) fn shared_install_lock_wait(checkout_wait_bound: Duration) -> MigrationLockWait {
    MigrationLockWait::within_bounds(checkout_wait_bound)
}

// ---- Install lock ----

/// Name hashed into the advisory install lock key across all Perennial clients.
const INSTALL_LOCK_NAME: &str = "perennial:schema:v1";

/// Longest an installer waits for another installer's lock before failing with
/// a retryable [`InstallLockFailure::WaitBoundReached`].
pub const INSTALL_LOCK_WAIT: Duration = Duration::from_secs(300);

/// Pause between non-blocking `pg_try_advisory_lock` attempts by an installer.
const INSTALL_LOCK_POLL: Duration = Duration::from_millis(25);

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
    #[cfg(test)]
    pub(crate) fn waited_for(self, wait: Duration) -> InstallLockPlan {
        InstallLockPlan {
            key: self.key,
            wait,
        }
    }
}

/// Whether an install applied the baseline migration or found the database ready.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InstallRan {
    /// The baseline migration committed during this call.
    Migrations,
    /// The database holds this build's chain: nothing was written.
    NoMigration,
}

// ---- Statements ----

static CONFIRM_READY_INSTALL: TypedStatement = TypedStatement::new(
    "confirm_ready_install",
    "SELECT perennial.perennial_commit_waits_for_replication()",
    &[],
);

/// The PostgreSQL server version number (`server_version_num`), read before
/// the install writes anything. One row, one column.
static READ_SERVER_VERSION: TypedStatement = TypedStatement::new(
    "read_server_version",
    "SELECT current_setting('server_version_num')::integer AS server_version_num",
    &[],
);

/// `$1` the schema name ([`PERENNIAL_SCHEMA`]). `schema_empty`: the schema
/// holds no relation (a sequence is one), function or type; true also when
/// the schema does not exist. One row ([`catalog_columns_of`]).
pub(crate) static READ_SCHEMA_CATALOG: TypedStatement = TypedStatement::new(
    "read_schema_catalog",
    "SELECT
         to_regnamespace($1) IS NOT NULL AS schema_present,
         NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class c
                     WHERE c.relnamespace = to_regnamespace($1))
         AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_proc p
                         WHERE p.pronamespace = to_regnamespace($1))
         AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_type t
                         WHERE t.typnamespace = to_regnamespace($1)) AS schema_empty,
         to_regclass('perennial.perennial_migrations') IS NOT NULL AS migrations_table,
         to_regclass('perennial.perennial_client_family') IS NOT NULL AS family_table",
    &[ParameterType::Text],
);

/// Creates the schema of every Perennial object. The text names
/// [`PERENNIAL_SCHEMA`]; a test pins the two together.
static CREATE_PERENNIAL_SCHEMA: TypedStatement =
    TypedStatement::new("create_perennial_schema", "CREATE SCHEMA perennial", &[]);

/// `$1` the search path of the install transaction ([`install_search_path`]).
static SET_LOCAL_SEARCH_PATH: TypedStatement = TypedStatement::new(
    "set_local_search_path",
    "SELECT set_config('search_path', $1, true)",
    &[ParameterType::Text],
);

static READ_BOOKKEEPING_WITH_FAMILY: TypedStatement = TypedStatement::new(
    "read_bookkeeping_with_family",
    "SELECT m.version, m.checksum, m.min_compatible_version,
            (SELECT f.family FROM perennial.perennial_client_family f) AS family
     FROM perennial.perennial_migrations m
     ORDER BY m.version DESC
     LIMIT $1",
    &[ParameterType::Int8],
);

static READ_BOOKKEEPING: TypedStatement = TypedStatement::new(
    "read_bookkeeping",
    "SELECT m.version, m.checksum, m.min_compatible_version, NULL::text AS family
     FROM perennial.perennial_migrations m
     ORDER BY m.version DESC
     LIMIT $1",
    &[ParameterType::Int8],
);

static ACQUIRE_SCHEMA_REGISTRATION_LOCK: TypedStatement = TypedStatement::new(
    "acquire_schema_registration_lock_exclusive",
    "SELECT pg_advisory_xact_lock($1::integer, 0)",
    &[ParameterType::Int4],
);

static RECORD_MIGRATION: TypedStatement = TypedStatement::new(
    "record_migration",
    "INSERT INTO perennial.perennial_migrations
         (version, description, installed_on, checksum, execution_time, min_compatible_version)
     VALUES ($1, $2, now(), $3, $4, $5)",
    &[
        ParameterType::Int8,
        ParameterType::Text,
        ParameterType::Bytea,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

/// The live workers whose schema version is below `$1`, lowest worker id
/// first: `$2` the most rows. `total` is the count of all of them.
static READ_LIVE_WORKERS_BELOW: TypedStatement = TypedStatement::new(
    "read_live_workers_below_minimum",
    "SELECT count(*) OVER () AS total, w.worker_id, w.hostname, w.pid, w.schema_version
     FROM perennial.perennial_workers w
     WHERE w.dead_at IS NULL AND w.stopped_at IS NULL AND w.schema_version < $1
     ORDER BY w.worker_id
     LIMIT $2",
    &[ParameterType::Int8, ParameterType::Int8],
);

static RELEASE_INSTALL_LOCK: TypedStatement = TypedStatement::new(
    "release_install_lock",
    "SELECT pg_advisory_unlock($1) AS released",
    &[ParameterType::Int8],
);

pub(crate) static SET_LOCAL_LOCK_TIMEOUT: TypedStatement = TypedStatement::new(
    "set_local_lock_timeout",
    "SELECT set_config('lock_timeout', $1, true)",
    &[ParameterType::Text],
);

// ---- Classification types ----

#[derive(Clone, Debug, PartialEq, Eq)]
struct Bookkeeping {
    applied: Vec<StoredMigration>,
    family: RecordedFamily,
}

/// Whether the schema holds the `perennial_client_family` table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FamilyTable {
    Present,
    Absent,
}

/// What the catalog holds for the schema [`PERENNIAL_SCHEMA`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SchemaCatalog {
    /// The database has no schema [`PERENNIAL_SCHEMA`].
    NoSchema,
    /// The schema exists and holds no relation, function, type or sequence.
    EmptySchema,
    /// The schema holds objects and no `perennial_migrations` table.
    NoChainTable,
    /// The schema holds `perennial_migrations`.
    ChainTable { family: FamilyTable },
}

/// A database that this build installs into from the start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NewTarget {
    /// No schema [`PERENNIAL_SCHEMA`]: the install creates it.
    NoSchema,
    /// An empty schema [`PERENNIAL_SCHEMA`] (created by a DBA): the install
    /// applies the chain in it with no `CREATE SCHEMA`.
    EmptySchema,
}

/// The state of a database for this build's chain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DatabaseState {
    /// A new target: the install applies the chain.
    New(NewTarget),
    /// The bookkeeping is this build's chain; `family` is the recorded
    /// client family.
    Current { family: ClientFamily },
    /// The bookkeeping is this build's chain and newer rows that admit this
    /// build (`min_compatible_version` at most this build's version). The
    /// install takes no migration action.
    CompatibleNewer { family: ClientFamily },
    /// The bookkeeping is a prefix of this build's chain, and `stored` is its
    /// newest version: the install applies the later migrations.
    Older { family: ClientFamily, stored: i64 },
    /// The bookkeeping is refused for the cause of the refusal.
    Unsupported(SchemaRefusal),
}

// ---- Errors ----

/// Why a schema install failed.
#[derive(Debug, thiserror::Error)]
pub enum SchemaInstallError {
    /// The schema holds what this build does not install into. Nothing
    /// changed.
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
}

impl From<InstallLockTryFailure> for SchemaInstallError {
    fn from(failure: InstallLockTryFailure) -> Self {
        match failure {
            InstallLockTryFailure::Statement(cause) => Self::Statement(cause),
            InstallLockTryFailure::RowDecode(cause) => Self::RowDecode(cause),
        }
    }
}

impl SchemaInstallError {
    /// Whether a later install can succeed with the same build and
    /// settings: the rule of its broker error
    /// ([`BrokerError::is_retryable`]). A refusal of the database or of its
    /// family does not clear; a held or lost install lock does; a failed
    /// statement by its cause (a lock wait met on every run of the install
    /// is SQLSTATE `55P03`, transient).
    pub(crate) fn is_retryable(&self) -> bool {
        match self {
            SchemaInstallError::Refused(_)
            | SchemaInstallError::OtherFamily { .. }
            | SchemaInstallError::RowDecode(_) => false,
            SchemaInstallError::Lock(failure) => failure.is_retryable(),
            SchemaInstallError::Statement(failure)
            | SchemaInstallError::InMigration { failure, .. }
            | SchemaInstallError::LockWaitExhausted { failure, .. } => {
                crate::broker::error::is_retryable_statement_failure(failure)
            }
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
            | SchemaInstallError::Lock(_)
            | SchemaInstallError::RowDecode(_)
            | SchemaInstallError::LockWaitExhausted { .. } => false,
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

impl From<SchemaInstallError> for BrokerError {
    fn from(error: SchemaInstallError) -> Self {
        match error {
            SchemaInstallError::Refused(refusal) => BrokerError::SchemaRefused(refusal),
            SchemaInstallError::OtherFamily { stored, own } => BrokerError::ClientFamilyMismatch {
                stored: RecordedFamily::Recorded(stored),
                own,
            },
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
        }
    }
}

// ---- Pure classification ----

/// The state of a database whose `perennial_migrations` table holds
/// `bookkeeping`, for `baseline`. Pure. The chain rule is
/// [`classify_chain`]; its refusals are the refusals of the install:
///
/// - rows above this build's newest version, and one of them has a
///   `min_compatible_version` above this build's version:
///   [`SchemaRefusal::SchemaNewer`] with that minimum;
/// - rows above this build's newest version that all admit this build:
///   [`DatabaseState::CompatibleNewer`] (the install takes no migration
///   action);
/// - a version below this build's newest ([`ChainRefusal::Older`]): the
///   install applies the later migrations ([`DatabaseState::Older`]);
/// - versions that are not the chain of this build (no row, or a version
///   below the newest that this build does not ship):
///   [`SchemaRefusal::NotOwnChain`] with [`SchemaContent::OtherVersions`];
/// - a row of another checksum: [`SchemaRefusal::MigrationEdited`];
/// - this build's chain with no family row: [`SchemaRefusal::NotOwnChain`]
///   with [`SchemaContent::NoClientFamily`] (the install writes the family
///   row in the transaction that writes the chain);
/// - otherwise [`DatabaseState::Current`] with the recorded family.
fn classify_bookkeeping(bookkeeping: Bookkeeping, baseline: &EmbeddedBaseline) -> DatabaseState {
    let Bookkeeping { applied, family } = bookkeeping;
    let chain = classify_chain(&applied, &shipped_chain_of(baseline));
    let no_family = || {
        DatabaseState::Unsupported(SchemaRefusal::NotOwnChain {
            content: SchemaContent::NoClientFamily,
        })
    };
    match chain {
        ChainState::Refused(ChainRefusal::Newer {
            stored,
            own,
            minimum,
        }) => DatabaseState::Unsupported(SchemaRefusal::SchemaNewer {
            stored,
            own,
            minimum,
        }),
        ChainState::Refused(ChainRefusal::NotOwnChain { content }) => {
            DatabaseState::Unsupported(SchemaRefusal::NotOwnChain { content })
        }
        ChainState::Refused(ChainRefusal::Edited {
            version,
            stored_checksum,
            own_checksum,
        }) => DatabaseState::Unsupported(SchemaRefusal::MigrationEdited {
            version,
            stored_checksum,
            own_checksum,
        }),
        ChainState::Refused(ChainRefusal::Older { stored, .. }) => match family {
            RecordedFamily::Recorded(family) => DatabaseState::Older { family, stored },
            RecordedFamily::NotRecorded => no_family(),
        },
        ChainState::CompatibleNewer { .. } => match family {
            RecordedFamily::Recorded(family) => DatabaseState::CompatibleNewer { family },
            RecordedFamily::NotRecorded => no_family(),
        },
        ChainState::Current => match family {
            RecordedFamily::Recorded(family) => DatabaseState::Current { family },
            RecordedFamily::NotRecorded => no_family(),
        },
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

/// The columns of one catalog read ([`READ_SCHEMA_CATALOG`]), in its one
/// snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CatalogColumns {
    /// The schema [`PERENNIAL_SCHEMA`] exists.
    pub(crate) schema_present: bool,
    /// The schema holds no relation, function or type (true also when it
    /// does not exist).
    pub(crate) schema_empty: bool,
    /// The schema holds `perennial_migrations`.
    pub(crate) migrations_table: bool,
    /// The schema holds `perennial_client_family`.
    pub(crate) family_table: bool,
}

/// The columns of the one row of [`READ_SCHEMA_CATALOG`].
///
/// Errors: a column that does not decode ([`RowDecodeError`]).
pub(crate) fn catalog_columns_of(row: &Row) -> Result<CatalogColumns, RowDecodeError> {
    let statement = &READ_SCHEMA_CATALOG;
    Ok(CatalogColumns {
        schema_present: column(row, statement, "schema_present")?,
        schema_empty: column(row, statement, "schema_empty")?,
        migrations_table: column(row, statement, "migrations_table")?,
        family_table: column(row, statement, "family_table")?,
    })
}

/// The catalog of the columns of one read. An object of the schema exists
/// only when the schema does, so no other column counts without the
/// schema; an empty schema holds no table, so no table column counts in
/// it. Pure.
fn schema_catalog_of(columns: CatalogColumns) -> SchemaCatalog {
    match (
        columns.schema_present,
        columns.schema_empty,
        columns.migrations_table,
        columns.family_table,
    ) {
        (false, _, _, _) => SchemaCatalog::NoSchema,
        (true, true, _, _) => SchemaCatalog::EmptySchema,
        (true, false, false, _) => SchemaCatalog::NoChainTable,
        (true, false, true, true) => SchemaCatalog::ChainTable {
            family: FamilyTable::Present,
        },
        (true, false, true, false) => SchemaCatalog::ChainTable {
            family: FamilyTable::Absent,
        },
    }
}

async fn read_catalog(
    connection: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<SchemaCatalog, SchemaInstallError> {
    let statement = &READ_SCHEMA_CATALOG;
    let schema = PERENNIAL_SCHEMA;
    let rows = read_on(
        connection,
        log,
        &statement.bind().value(&schema).finish(),
        deadline,
    )
    .await?;
    let row = one_row(rows, statement)?;
    Ok(schema_catalog_of(catalog_columns_of(&row)?))
}

fn applied_migration(
    row: &Row,
    statement: &TypedStatement,
) -> Result<StoredMigration, RowDecodeError> {
    let version: i64 = column(row, statement, "version")?;
    let checksum: Vec<u8> = column(row, statement, "checksum")?;
    let min_compatible_version: i64 = column(row, statement, "min_compatible_version")?;
    Ok(StoredMigration {
        version,
        checksum,
        min_compatible_version,
    })
}

/// The bookkeeping rows and the recorded family of the schema.
///
/// Errors: a failed read or a row that does not decode.
///
/// # Panics
///
/// As [`recorded_family_from`], for a stored family that its CHECK refuses.
async fn read_bookkeeping(
    connection: &mut PooledConnection,
    family_table: FamilyTable,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<Bookkeeping, SchemaInstallError> {
    let statement = match family_table {
        FamilyTable::Present => &READ_BOOKKEEPING_WITH_FAMILY,
        FamilyTable::Absent => &READ_BOOKKEEPING,
    };
    let limit = CATALOG_ROW_LIMIT;
    let rows = read_on(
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
    let family = recorded_family_from(family_text);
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
    match read_catalog(connection, log, deadline).await? {
        SchemaCatalog::NoSchema => Ok(DatabaseState::New(NewTarget::NoSchema)),
        SchemaCatalog::EmptySchema => Ok(DatabaseState::New(NewTarget::EmptySchema)),
        SchemaCatalog::NoChainTable => Ok(DatabaseState::Unsupported(SchemaRefusal::NotOwnChain {
            content: SchemaContent::NoChainTable,
        })),
        SchemaCatalog::ChainTable { family } => {
            let bookkeeping = read_bookkeeping(connection, family, log, deadline).await?;
            Ok(classify_bookkeeping(bookkeeping, baseline))
        }
    }
}

// ---- Install orchestration ----

/// Refuses a PostgreSQL server below the supported floor with
/// [`SchemaRefusal::ServerVersionUnsupported`]. Pure.
pub(crate) fn check_server_version(server_version_num: i32) -> Result<(), SchemaRefusal> {
    match server_version_num < MINIMUM_SERVER_VERSION_NUM {
        true => Err(SchemaRefusal::ServerVersionUnsupported {
            found: server_version_num,
            minimum: MINIMUM_SERVER_VERSION_NUM,
        }),
        false => Ok(()),
    }
}

/// Reads `server_version_num` on `pool` before the install does anything
/// else.
async fn read_server_version_on(
    pool: &CorePool,
    log: StatementLog,
) -> Result<i32, SchemaInstallError> {
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout(pool, &READ_SERVER_VERSION, deadline).await?;
    let statement = &READ_SERVER_VERSION;
    let rows = read_on(&mut connection, log, &statement.bind().finish(), deadline).await?;
    let row = one_row(rows, statement)?;
    column(&row, statement, "server_version_num").map_err(SchemaInstallError::from)
}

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

/// Installs the 0.9.0 default baseline schema on `pool` for client family `own`.
pub(crate) async fn install_schema_on(
    pool: &CorePool,
    own: ClientFamily,
    lock: InstallLockPlan,
    log: StatementLog,
) -> Result<InstallRan, SchemaInstallError> {
    install_schema_with_form_on(pool, own, BaselineForm::RowRules, lock, log).await
}

/// Installs the 0.9.0 baseline schema in `form` ([`BaselineForm::RowRules`] or
/// [`BaselineForm::Readable`]) on `pool` for client family `own`.
pub(crate) async fn install_schema_with_form_on(
    pool: &CorePool,
    own: ClientFamily,
    form: BaselineForm,
    lock: InstallLockPlan,
    log: StatementLog,
) -> Result<InstallRan, SchemaInstallError> {
    install_with_baseline_on(pool, embedded_baseline(form), own, lock, log).await
}

/// The install of `baseline` and its later migrations, with the retries of
/// a deadlock and of a lock wait.
async fn install_with_baseline_on(
    pool: &CorePool,
    baseline: &EmbeddedBaseline,
    own: ClientFamily,
    lock: InstallLockPlan,
    log: StatementLog,
) -> Result<InstallRan, SchemaInstallError> {
    let server_version_num = read_server_version_on(pool, log).await?;
    install_with_baseline_at_version_on(pool, baseline, own, lock, log, server_version_num).await
}

/// [`install_with_baseline_on`] with `server_version_num` already read (a
/// test plants it to check the refusal without a PostgreSQL 15 server).
async fn install_with_baseline_at_version_on(
    pool: &CorePool,
    baseline: &EmbeddedBaseline,
    own: ClientFamily,
    lock: InstallLockPlan,
    log: StatementLog,
    server_version_num: i32,
) -> Result<InstallRan, SchemaInstallError> {
    check_server_version(server_version_num).map_err(SchemaInstallError::Refused)?;
    for attempt in 1..=INSTALL_MAX_ATTEMPTS {
        match run_install_once(pool, baseline, own, lock, log).await {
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

/// [`install_schema_with_form_on`] for a build that ships the baseline and
/// the migrations `later`: the install of a chain with a later migration.
#[cfg(test)]
pub(crate) async fn install_schema_with_later_on(
    pool: &CorePool,
    own: ClientFamily,
    later: &[LaterMigration],
    lock: InstallLockPlan,
    log: StatementLog,
) -> Result<InstallRan, SchemaInstallError> {
    let baseline = EmbeddedBaseline::build_with(BaselineForm::RowRules, later);
    install_with_baseline_on(pool, &baseline, own, lock, log).await
}

/// The default install with `server_version_num` planted, to test the server
/// floor without a PostgreSQL server below 16.
#[cfg(test)]
pub(crate) async fn install_schema_with_planted_server_version_on(
    pool: &CorePool,
    own: ClientFamily,
    lock: InstallLockPlan,
    log: StatementLog,
    server_version_num: i32,
) -> Result<InstallRan, SchemaInstallError> {
    install_with_baseline_at_version_on(
        pool,
        embedded_baseline(BaselineForm::RowRules),
        own,
        lock,
        log,
        server_version_num,
    )
    .await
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
    lock: InstallLockPlan,
    log: StatementLog,
) -> Result<InstallRan, RunFailure> {
    // Fast path: check schema state with no install lock.
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout(pool, &READ_SCHEMA_CATALOG, deadline).await?;
    let state = read_state_on(&mut connection, baseline, log, deadline).await?;
    match state {
        DatabaseState::Current { family } | DatabaseState::CompatibleNewer { family }
            if family == own =>
        {
            confirm_ready_install(&mut connection, log, deadline).await?;
            return Ok(InstallRan::NoMigration);
        }
        DatabaseState::Current { family: stored }
        | DatabaseState::CompatibleNewer { family: stored } => {
            return Err(RunFailure::Install(SchemaInstallError::OtherFamily {
                stored,
                own,
            }));
        }
        DatabaseState::Older { family, .. } if family != own => {
            return Err(RunFailure::Install(SchemaInstallError::OtherFamily {
                stored: family,
                own,
            }));
        }
        DatabaseState::Unsupported(refusal) => {
            return Err(RunFailure::Install(SchemaInstallError::Refused(refusal)));
        }
        DatabaseState::New(_) | DatabaseState::Older { .. } => {
            drop(connection);
        }
    }

    // Slow path: serialize under the exclusive install advisory lock.
    let mut session = LockSession::acquire(pool, lock, log).await?;
    let outcome = install_under_lock(&mut session, baseline, own, log).await;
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
    log: StatementLog,
) -> Result<InstallRan, RunFailure> {
    let deadline = session.held.step_deadline();
    let state = read_state_on(&mut session.attempt.connection, baseline, log, deadline).await?;
    match state {
        DatabaseState::New(target) => {
            apply_baseline_transaction(
                &mut session.attempt.connection,
                &session.held,
                BaselineApply {
                    baseline,
                    target,
                    own,
                },
                log,
            )
            .await?;
            apply_later_migrations(session, baseline, baseline.version, log).await?;
            Ok(InstallRan::Migrations)
        }
        DatabaseState::Older { family, stored } if family == own => {
            apply_later_migrations(session, baseline, stored, log).await?;
            Ok(InstallRan::Migrations)
        }
        DatabaseState::Current { family } | DatabaseState::CompatibleNewer { family }
            if family == own =>
        {
            confirm_ready_install(
                &mut session.attempt.connection,
                log,
                session.held.step_deadline(),
            )
            .await?;
            Ok(InstallRan::NoMigration)
        }
        DatabaseState::Current { family: stored }
        | DatabaseState::CompatibleNewer { family: stored }
        | DatabaseState::Older { family: stored, .. } => {
            Err(RunFailure::Install(SchemaInstallError::OtherFamily {
                stored,
                own,
            }))
        }
        DatabaseState::Unsupported(refusal) => {
            Err(RunFailure::Install(SchemaInstallError::Refused(refusal)))
        }
    }
}

/// What one baseline transaction applies: the baseline, into the new target
/// `target`, for the client family `own`.
struct BaselineApply<'a> {
    baseline: &'a EmbeddedBaseline,
    target: NewTarget,
    own: ClientFamily,
}

async fn apply_baseline_transaction(
    connection: &mut PooledConnection,
    held: &InstallLockHeld,
    apply: BaselineApply<'_>,
    log: StatementLog,
) -> Result<(), RunFailure> {
    let BaselineApply {
        baseline,
        target,
        own,
    } = apply;
    let lock_wait = exclusive_lock_wait(held.caller_work_bound());
    let deadline = held.step_deadline();
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(|failure| migration_failure(baseline.version, lock_wait, failure))?;

    let entered = enter_new_schema(&mut transaction, target, lock_wait, log, deadline).await;
    if let Err(failure) = entered {
        let _rolled_back: RollbackOutcome = transaction.rollback(held.step_deadline()).await;
        return Err(migration_failure(baseline.version, lock_wait, failure));
    }

    let started = Instant::now();
    let texts = baseline.files.iter().map(|(_name, text)| *text);
    let change = SchemaChangeText::of_parts(baseline.name, texts);
    if let Err(failure) = transaction.run_schema_change(&change, held).await {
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
            .value(&BASELINE_MIN_COMPATIBLE_VERSION)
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

    transaction
        .commit(held.step_deadline())
        .await
        .map_err(|failure| migration_failure(baseline.version, lock_wait, failure))?;
    Ok(())
}

/// Applies each migration of `baseline.later` above `stored`, in version
/// order, each in its own transaction, while the install lock is held.
///
/// Errors: [`RunFailure`] of the first migration that failed. The migrations
/// before it stay applied. A migration whose minimum is above the schema
/// version of a live worker is refused with
/// [`SchemaRefusal::LiveWorkersBelowMinimum`] and writes nothing.
async fn apply_later_migrations(
    session: &mut LockSession,
    baseline: &EmbeddedBaseline,
    stored: i64,
    log: StatementLog,
) -> Result<(), RunFailure> {
    let mut current_stored = stored;
    let build = baseline
        .later
        .last()
        .map_or(baseline.version, |later| later.version);
    for later in baseline.later.iter().filter(|later| later.version > stored) {
        apply_later_transaction(
            &mut session.attempt.connection,
            &session.held,
            later,
            current_stored,
            build,
            log,
        )
        .await?;
        current_stored = later.version;
    }
    Ok(())
}

/// One later migration in one transaction: the bounds of the transaction, the
/// exclusive schema-registration lock (closing the race with concurrent worker
/// registration), the check of the live workers, the text, and the bookkeeping
/// row.
async fn apply_later_transaction(
    connection: &mut PooledConnection,
    held: &InstallLockHeld,
    later: &EmbeddedLater,
    stored: i64,
    build: i64,
    log: StatementLog,
) -> Result<(), RunFailure> {
    let lock_wait = exclusive_lock_wait(held.caller_work_bound());
    let deadline = held.step_deadline();
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(|failure| migration_failure(later.version, lock_wait, failure))?;
    let entered = enter_existing_schema(&mut transaction, lock_wait, log, deadline).await;
    if let Err(failure) = entered {
        let _rolled_back: RollbackOutcome = transaction.rollback(held.step_deadline()).await;
        return Err(migration_failure(later.version, lock_wait, failure));
    }
    let lock_ns = perennial_core_model::core::defaults::LOCK_NS_SCHEMA_REGISTRATION;
    let locked = query_in(
        &mut transaction,
        log,
        &ACQUIRE_SCHEMA_REGISTRATION_LOCK
            .bind()
            .value(&lock_ns)
            .finish(),
        deadline,
    )
    .await;
    if let Err(failure) = locked {
        let _rolled_back: RollbackOutcome = transaction.rollback(held.step_deadline()).await;
        return Err(migration_failure(later.version, lock_wait, failure));
    }
    let blocked = match read_live_workers_below(&mut transaction, later, log, deadline).await {
        Ok(blocked) => blocked,
        Err(error) => {
            let _rolled_back: RollbackOutcome = transaction.rollback(held.step_deadline()).await;
            return Err(match error {
                LiveWorkersReadError::Statement(failure) => {
                    migration_failure(later.version, lock_wait, failure)
                }
                LiveWorkersReadError::RowDecode(error) => {
                    RunFailure::Install(SchemaInstallError::RowDecode(error))
                }
            });
        }
    };
    if let Some(workers) = blocked {
        let _rolled_back: RollbackOutcome = transaction.rollback(held.step_deadline()).await;
        return Err(RunFailure::Install(SchemaInstallError::Refused(
            SchemaRefusal::LiveWorkersBelowMinimum {
                stored,
                build,
                version: later.version,
                minimum: later.min_compatible_version,
                workers,
            },
        )));
    }
    let started = Instant::now();
    let change = SchemaChangeText::of_parts(later.script.name(), [later.script.sql()].into_iter());
    if let Err(failure) = transaction.run_schema_change(&change, held).await {
        let _rolled_back: RollbackOutcome = transaction.rollback(held.step_deadline()).await;
        return Err(migration_failure(later.version, lock_wait, failure));
    }
    let elapsed_ns = i64::try_from(started.elapsed().as_nanos()).unwrap_or(i64::MAX);
    let checksum_bytes = later.checksum.to_vec();
    let recorded = execute_in(
        &mut transaction,
        log,
        &RECORD_MIGRATION
            .bind()
            .value(&later.version)
            .value(&later.description)
            .value(&checksum_bytes)
            .value(&elapsed_ns)
            .value(&later.min_compatible_version)
            .finish(),
        held.step_deadline(),
    )
    .await;
    if let Err(failure) = recorded {
        let _rolled_back: RollbackOutcome = transaction.rollback(held.step_deadline()).await;
        return Err(migration_failure(later.version, lock_wait, failure));
    }
    transaction
        .commit(held.step_deadline())
        .await
        .map_err(|failure| migration_failure(later.version, lock_wait, failure))?;
    Ok(())
}

/// The live workers whose schema version is below the minimum of `later`:
/// `None` when there is none. Reads in the open transaction; writes nothing.
///
/// Errors: [`LiveWorkersReadError`], the failed read or a row that does not
/// decode.
async fn read_live_workers_below(
    transaction: &mut Transaction<'_>,
    later: &EmbeddedLater,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<Option<LiveWorkersBelow>, LiveWorkersReadError> {
    let statement = &READ_LIVE_WORKERS_BELOW;
    let limit = LIVE_WORKERS_NAMED_MAXIMUM;
    let rows = query_in(
        transaction,
        log,
        &statement
            .bind()
            .value(&later.min_compatible_version)
            .value(&limit)
            .finish(),
        deadline,
    )
    .await
    .map_err(LiveWorkersReadError::Statement)?;
    let workers = rows
        .iter()
        .map(|row| live_worker_of(row, statement))
        .collect::<Result<Vec<(i64, LiveWorkerBelow)>, RowDecodeError>>()
        .map_err(LiveWorkersReadError::RowDecode)?;
    let total = workers.first().map(|(total, _)| *total);
    Ok(total.map(|total| LiveWorkersBelow {
        total,
        named: workers.into_iter().map(|(_, worker)| worker).collect(),
    }))
}

/// Why the read of the live workers below a minimum failed.
enum LiveWorkersReadError {
    /// The statement failed.
    Statement(StatementFailure),
    /// A row did not decode.
    RowDecode(RowDecodeError),
}

/// The count of all blocking workers and one blocking worker of a row of
/// [`READ_LIVE_WORKERS_BELOW`].
fn live_worker_of(
    row: &Row,
    statement: &TypedStatement,
) -> Result<(i64, LiveWorkerBelow), RowDecodeError> {
    Ok((
        column(row, statement, "total")?,
        LiveWorkerBelow {
            worker_id: column(row, statement, "worker_id")?,
            hostname: column(row, statement, "hostname")?,
            pid: column(row, statement, "pid")?,
            schema_version: column(row, statement, "schema_version")?,
        },
    ))
}

/// The first statements of a later migration: its `lock_timeout` and the
/// schema as the search path (`SET LOCAL`). Writes nothing; it does not
/// commit.
///
/// Errors: the [`StatementFailure`] of the first statement that failed.
async fn enter_existing_schema(
    transaction: &mut Transaction<'_>,
    lock_wait: MigrationLockWait,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), StatementFailure> {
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
    .await?;
    let search_path = install_search_path();
    let _path = query_in(
        transaction,
        log,
        &SET_LOCAL_SEARCH_PATH.bind().value(&search_path).finish(),
        deadline,
    )
    .await?;
    Ok(())
}

/// The search path of an install transaction ([`PERENNIAL_SEARCH_PATH`]). Pure.
pub(crate) fn install_search_path() -> String {
    PERENNIAL_SEARCH_PATH.to_owned()
}

/// The first statements of the baseline transaction: its `lock_timeout`
/// (`lock_wait`), `CREATE SCHEMA` of [`PERENNIAL_SCHEMA`] when `target` has
/// no schema (an empty schema is used as it is), and the schema as the
/// search path of the transaction (`SET LOCAL`: the baseline files name
/// their objects with no schema). Writes the schema in the open
/// transaction; it does not commit.
///
/// Errors: the [`StatementFailure`] of the first statement that failed; a
/// schema of the same name created since the read is SQLSTATE `42P06`.
async fn enter_new_schema(
    transaction: &mut Transaction<'_>,
    target: NewTarget,
    lock_wait: MigrationLockWait,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), StatementFailure> {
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
    .await?;
    match target {
        NewTarget::NoSchema => {
            let _created = execute_in(
                transaction,
                log,
                &CREATE_PERENNIAL_SCHEMA.bind().finish(),
                deadline,
            )
            .await?;
        }
        NewTarget::EmptySchema => {}
    }
    let search_path = install_search_path();
    let _path = query_in(
        transaction,
        log,
        &SET_LOCAL_SEARCH_PATH.bind().value(&search_path).finish(),
        deadline,
    )
    .await?;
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

async fn confirm_ready_install(
    connection: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), StatementFailure> {
    let _rows = read_on(
        connection,
        log,
        &CONFIRM_READY_INSTALL.bind().finish(),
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
            log.log(&TRY_INSTALL_LOCK);
            let tried = attempt
                .connection
                .try_install_lock(lock.key, pool.caller_work_bound(), deadline)
                .await?;
            match (tried, started.elapsed() >= lock.wait) {
                (InstallLockTry::Held(held), _) => return Ok(LockSession { attempt, held }),
                (InstallLockTry::HeldByAnother, true) => {
                    attempt.hold = LockHold::NotHeld;
                    return Err(SchemaInstallError::Lock(
                        InstallLockFailure::WaitBoundReached { waited: lock.wait },
                    ));
                }
                (InstallLockTry::HeldByAnother, false) => {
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
    let rows = read_on(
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

#[cfg(test)]
mod schema_rule_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod written_codes_tests;
