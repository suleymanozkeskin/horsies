//! Tests of the schema install.
//!
//! The pure tests cover the chain, the classification, the decision and the
//! error forms. Each database test runs the install on an empty database of
//! its own (`crate::test_support::TestDatabase::create_empty`) through a core
//! handle, and reads the result through a plain driver connection; one test
//! per install outcome.

use std::time::Duration;

use rand::RngExt;
use sha2::{Digest, Sha384};
use tokio_postgres::error::SqlState;
use tokio_postgres::Client;

use super::*;
use crate::db::{CheckoutFailure, PoolRole, WorkDeadline, SCHEMA_CHANGE_STATEMENT_TIMEOUT_SQL};
use crate::test_support::{core_handle, TestDatabase};

/// An empty database of one test, with the install helpers.
struct MigrationTestDatabase {
    database: TestDatabase,
}

impl MigrationTestDatabase {
    async fn create() -> Self {
        Self {
            database: TestDatabase::create_empty().await,
        }
    }

    fn client(&self) -> &Client {
        self.database.client()
    }

    fn url(&self) -> &str {
        self.database.url()
    }

    /// Runs the install of the first operation of a producer for `own` with
    /// `lock` through a new core handle, and closes the handle.
    async fn install(
        &self,
        own: ClientFamily,
        lock: InstallLockPlan,
    ) -> Result<(), SchemaInstallError> {
        self.install_with(
            own,
            lock,
            InstallLineRule::FirstOperation(LineRole::Other),
            StatementLog::Off,
        )
        .await
    }

    /// [`Self::install`] with every statement logged ([`StatementLog::Info`]).
    async fn install_logged(
        &self,
        own: ClientFamily,
        lock: InstallLockPlan,
    ) -> Result<(), SchemaInstallError> {
        self.install_with(
            own,
            lock,
            InstallLineRule::FirstOperation(LineRole::Other),
            StatementLog::Info,
        )
        .await
    }

    /// Runs the install of `horsies upgrade` for `own` with the fleet lock:
    /// the only install into a schema before the release line.
    async fn upgrade_install(
        &self,
        own: ClientFamily,
        lock: InstallLockPlan,
    ) -> Result<(), SchemaInstallError> {
        self.install_with(own, lock, InstallLineRule::Upgrade, StatementLog::Off)
            .await
    }

    /// Runs the install of `horsies upgrade` for `own` with the fleet lock
    /// after it requests and begins the advance from the line before this
    /// build's to this build's line ([`begin_advance_to_this_build`]): the
    /// install applies the rest of the chain and settles the advance in its
    /// last migration. A database settled at the line before this build's
    /// gets the migrations of this build's line (from
    /// [`RELEASE_LINE_START_MIGRATION_VERSION`]) only through an advance.
    async fn advance_install(&self, own: ClientFamily) -> Result<(), SchemaInstallError> {
        begin_advance_to_this_build(self).await;
        self.upgrade_install(own, InstallLockPlan::fleet()).await
    }

    /// Runs the install for `own` with `lock`, `rule` and `log` through a new
    /// core handle, and closes the handle.
    async fn install_with(
        &self,
        own: ClientFamily,
        lock: InstallLockPlan,
        rule: InstallLineRule,
        log: StatementLog,
    ) -> Result<(), SchemaInstallError> {
        let handle = core_handle(self.database.url());
        let open = handle
            .pools()
            .expect("the statement layer accepts the test URL");
        let installed = install_schema_on(open.pools().session_work(), own, rule, lock, log)
            .await
            .map(|_ran: InstallRan| ());
        drop(open);
        let _closed = handle.close().await;
        installed
    }

    /// Applies migration 1000 alone, with `own` as the family, as Python's
    /// install leaves a database.
    async fn install_baseline_only(&self, own: ClientFamily) {
        self.install_first_migrations(own, 1).await;
    }

    /// Applies the first `count` migrations of the embedded chain, in order,
    /// with `own` as the family ([`apply_chain`] on that start of the chain):
    /// the database that a build whose chain ends there leaves. The migration
    /// of them that admits `own` writes the family row; when none admits
    /// `own`, the database has no family row.
    async fn install_first_migrations(&self, own: ClientFamily, count: usize) {
        self.apply_embedded(own, 0, count).await;
    }

    /// Applies the migrations of the embedded chain at positions `first` up
    /// to `end` (not included), in order, with `own` as the family
    /// ([`apply_chain`] on the first `end` migrations, from `first`). The
    /// first line it settles is the line of a build whose chain is those
    /// `end` migrations ([`release_line_of_chain_of`]).
    async fn apply_embedded(&self, own: ClientFamily, first: usize, end: usize) {
        let handle = core_handle(self.database.url());
        let open = handle
            .pools()
            .expect("the statement layer accepts the test URL");
        let mut connection = open
            .pools()
            .session_work()
            .checkout(CheckoutClass::Batch)
            .await
            .expect("check out a connection");
        apply_embedded_prefix(
            &mut connection,
            &InstallLockHeld::acquired(crate::test_support::TEST_WORK_BOUND),
            own,
            first,
            end,
            StatementLog::Off,
        )
        .await
        .unwrap_or_else(|error| panic!("apply migrations {first} to {end}: {error}"));
        drop(connection);
        drop(open);
        let _closed = handle.close().await;
    }

    /// A session of its own that holds the advisory lock `key` until it is
    /// dropped.
    async fn hold_lock(&self, key: i64) -> Client {
        let holder = self.database.connect().await;
        let row = holder
            .query_one("SELECT pg_try_advisory_lock($1)", &[&key])
            .await
            .expect("try the lock");
        let held: bool = row.get(0);
        assert!(held, "the lock {key} is free");
        holder
    }

    /// A session of its own that holds the advisory lock `key` in share
    /// mode, in an open transaction, as a reader of the release line does:
    /// until it ends the transaction or is dropped.
    async fn hold_lock_shared_in_transaction(&self, key: i64) -> Client {
        let holder = self.database.connect().await;
        holder.batch_execute("BEGIN").await.expect("begin");
        let held: bool = holder
            .query_one("SELECT pg_try_advisory_xact_lock_shared($1)", &[&key])
            .await
            .expect("try the lock in share mode")
            .get(0);
        assert!(held, "the lock {key} is free of an exclusive holder");
        holder
    }

    async fn execute(&self, statement: &str) {
        self.client()
            .batch_execute(statement)
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }

    async fn drop(self) {
        self.database.drop().await;
    }
}

/// A lock with a key of the test's own and a short wait.
fn test_lock() -> InstallLockPlan {
    InstallLockPlan {
        key: rand::rng().random_range(1..i64::MAX),
        wait: Duration::from_millis(200),
    }
}

/// The bookkeeping rows: version, description, success, checksum.
async fn bookkeeping_rows(database: &MigrationTestDatabase) -> Vec<(i64, String, bool, Vec<u8>)> {
    database
        .client()
        .query(
            "SELECT version, description, success, checksum \
             FROM horsies_migrations ORDER BY version",
            &[],
        )
        .await
        .expect("read the bookkeeping")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect()
}

/// The bookkeeping rows of the first `count` migrations of the chain.
fn chain_rows(count: usize) -> Vec<(i64, String, bool, Vec<u8>)> {
    embedded_migrations()
        .iter()
        .take(count)
        .map(|migration| {
            (
                migration.version,
                migration.description.to_owned(),
                true,
                migration.checksum.to_vec(),
            )
        })
        .collect()
}

async fn installed_on(database: &MigrationTestDatabase) -> Vec<(i64, String)> {
    database
        .client()
        .query(
            "SELECT version, installed_on::text FROM horsies_migrations ORDER BY version",
            &[],
        )
        .await
        .expect("read the install times")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

async fn family_row(database: &MigrationTestDatabase) -> Option<String> {
    database
        .client()
        .query_opt("SELECT family FROM horsies_client_family", &[])
        .await
        .expect("read the family row")
        .map(|row| row.get(0))
}

async fn relation_exists(database: &MigrationTestDatabase, name: &str) -> bool {
    database
        .client()
        .query_one("SELECT to_regclass($1) IS NOT NULL", &[&name])
        .await
        .expect("read the catalog")
        .get(0)
}

/// Makes the first `failing` DDL commands of the database fail with SQLSTATE
/// 40P01 (`deadlock_detected`), through an event trigger. A sequence counts
/// the commands: `nextval` is not rolled back with the failed transaction.
async fn inject_deadlocks(database: &MigrationTestDatabase, failing: i64) {
    database
        .execute("CREATE SEQUENCE install_deadlock_probe")
        .await;
    database
        .execute(&format!(
            "CREATE FUNCTION install_deadlock_probe() RETURNS event_trigger
             LANGUAGE plpgsql AS $$
             BEGIN
                 IF nextval('install_deadlock_probe') <= {failing} THEN
                     RAISE EXCEPTION 'injected deadlock' USING ERRCODE = 'deadlock_detected';
                 END IF;
             END
             $$"
        ))
        .await;
    database
        .execute(
            "CREATE EVENT TRIGGER install_deadlock_probe ON ddl_command_start
             EXECUTE FUNCTION install_deadlock_probe()",
        )
        .await;
}

// ---- The chain ----

/// Python's key: the first 8 bytes of SHA-256 of `horsies:schema:v1`,
/// big-endian, signed (Python `PostgresBroker._schema_advisory_key`).
#[test]
fn the_install_lock_key_is_python_s() {
    assert_eq!(install_lock_key(), 6_194_151_126_714_960_738);
    assert_eq!(InstallLockPlan::fleet().key, install_lock_key());
    assert_eq!(InstallLockPlan::fleet().wait, INSTALL_LOCK_WAIT);
}

/// A lost install lock can clear: each migration committed with its
/// bookkeeping row, so the next install reads the state again and runs only
/// what did not commit. A busy lock can clear when the other installer ends.
#[test]
fn a_lost_lock_and_a_busy_lock_are_retryable() {
    assert!(BrokerError::InstallLock(InstallLockFailure::OwnershipLost).is_retryable());
    assert!(
        BrokerError::InstallLock(InstallLockFailure::WaitBoundReached {
            waited: INSTALL_LOCK_WAIT,
        })
        .is_retryable()
    );
    assert_eq!(INSTALL_LOCK_WAIT, Duration::from_secs(300));
}

/// The folder of the baseline SQL files.
fn baseline_sql_folder() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("baseline")
}

/// The list holds every SQL file of the baseline folder, in name order. A
/// file added to the folder without a line in `baseline_sql_files!` fails
/// here.
#[test]
fn baseline_file_list_is_the_whole_folder() {
    let mut folder: Vec<String> = std::fs::read_dir(baseline_sql_folder())
        .expect("read the baseline SQL folder")
        .map(|entry| {
            entry
                .expect("baseline SQL folder entry")
                .file_name()
                .into_string()
                .expect("UTF-8 file name")
        })
        .filter(|name| name.ends_with(".sql"))
        .collect();
    folder.sort();
    // The list equals the folder below, so a non-empty folder is a non-empty
    // list.
    assert!(!folder.is_empty(), "the baseline folder is empty");
    assert_eq!(BASELINE_SQL_FILES, folder.as_slice());
}

/// Migration 1000 is the listed files as they are on disk, concatenated in
/// list order, and its checksum is the SHA-384 of the UTF-8 bytes of that
/// text. `BASELINE_SQL_FILE_TEXTS`, which
/// Python reads, holds the same names and texts in the same order.
#[test]
fn baseline_is_one_migration_built_from_every_listed_file() {
    let baseline = &embedded_migrations()[0];
    assert_eq!(baseline.version, BASELINE_MIGRATION_VERSION);
    assert_eq!(baseline.description, "baseline");
    assert_eq!(
        baseline.admitted_families,
        [ClientFamily::Python, ClientFamily::Rust].as_slice()
    );
    let on_disk: String = BASELINE_SQL_FILES
        .iter()
        .map(|name| {
            let path = baseline_sql_folder().join(name);
            std::fs::read_to_string(&path)
                .unwrap_or_else(|error| panic!("read {}: {error}", path.display()))
        })
        .collect();
    assert_eq!(baseline.script.sql(), on_disk);
    let names: Vec<&str> = BASELINE_SQL_FILE_TEXTS
        .iter()
        .map(|(name, _)| *name)
        .collect();
    assert_eq!(names, BASELINE_SQL_FILES);
    let texts: String = BASELINE_SQL_FILE_TEXTS
        .iter()
        .map(|(_, text)| *text)
        .collect();
    assert_eq!(texts, on_disk);
    assert_eq!(
        baseline.checksum.as_slice(),
        Sha384::digest(on_disk.as_bytes()).as_slice()
    );
    assert!(BASELINE_TABLES_SQL.contains(&format!("CREATE TABLE {MIGRATIONS_TABLE} (")));
}

/// The checksum of migration 1000, pinned. An edit of a baseline SQL file
/// changes it, so the edit shows in this test's diff as well, and a database
/// installed before the edit refuses the build as edited
/// (`a_changed_checksum_is_refused_as_edited`). Python
/// `clients/python/tests/unit/test_baseline_migration.py::test_checksum_is_pinned`.
#[test]
fn the_checksum_of_the_baseline_is_pinned() {
    const PINNED_CHECKSUM_HEX: &str = concat!(
        "eaae7ceb72bbf0b8b80ae53938c5b1eaab3d4096ca78a99c",
        "4e61916f8241cf5e3bc9b2d5dfe6eea621bb40a9746f408d",
    );
    let baseline = &embedded_migrations()[0];
    assert_eq!(baseline.version, BASELINE_MIGRATION_VERSION);
    assert_eq!(hex(&baseline.checksum), PINNED_CHECKSUM_HEX);
}

/// The baseline text names no schema and holds no transaction control. The
/// install creates the objects in the current schema, so a qualifier would put
/// them elsewhere; it runs the text inside its own transaction with the
/// bookkeeping row, so a COMMIT in the text would split the two. Python
/// `clients/python/tests/unit/test_baseline_migration.py::test_text_names_no_schema`,
/// `::test_text_has_no_transaction_control`.
#[test]
fn the_baseline_text_names_no_schema_and_holds_no_transaction_control() {
    let text = embedded_migrations()[0].script.sql();
    assert!(
        !text.contains("public."),
        "the baseline names the public schema"
    );
    for line in text.lines() {
        let statement = line.trim().to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the baseline holds transaction control: {line}"
        );
    }
}

/// The chain starts at the baseline and ascends; only the baseline,
/// migration 1031 (the readers refuse a missing leaf) and the task origin
/// (its provenance reader returns the origin) publish the history
/// readers; each checksum is SHA-384 of its text.
#[test]
fn the_chain_ascends_and_the_baseline_1031_and_the_task_origin_publish_the_readers() {
    let chain = embedded_migrations();
    let versions: Vec<i64> = chain.iter().map(EmbeddedMigration::version).collect();
    let mut sorted = versions.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(versions, sorted, "apply order is ascending and unique");
    assert_eq!(versions.first(), Some(&BASELINE_MIGRATION_VERSION));
    assert_eq!(versions.last(), Some(&expected_schema_version()));
    assert_eq!(shipped_versions(), versions);
    for migration in chain {
        let readers = match migration.version {
            BASELINE_MIGRATION_VERSION
            | HISTORY_READERS_REFUSE_A_MISSING_LEAF_MIGRATION_VERSION
            | TASK_ORIGIN_MIGRATION_VERSION => ReaderPublication::PublishedWithMigration,
            _ => ReaderPublication::NotPublished,
        };
        assert_eq!(migration.readers, readers, "{}", migration.version);
        assert_eq!(
            migration.checksum.as_slice(),
            Sha384::digest(migration.script.sql().as_bytes()).as_slice(),
            "{}",
            migration.version
        );
    }
}

/// Every client family. The `match` stops the build when a variant is added
/// without an entry in the list.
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

/// The position of the one migration of the embedded chain that admits
/// `family`. Each client family is in the admitted families of exactly one
/// migration.
fn admitting_position(family: ClientFamily) -> usize {
    let admitting: Vec<usize> = embedded_migrations()
        .iter()
        .enumerate()
        .filter(|(_, migration)| migration.admitted_families.contains(&family))
        .map(|(position, _)| position)
        .collect();
    match admitting.as_slice() {
        [position] => *position,
        other => panic!("{family:?} is admitted by the migrations at {other:?}, not by one"),
    }
}

/// The rule of the family row is the same for every client family: the
/// transaction of the first migration of the chain that admits the family
/// writes its row, and no other transaction does. PYTHON and RUST are
/// admitted by migration 1000, TYPESCRIPT by migration 1006. A start of the
/// chain that ends before that migration (the chain of an earlier build)
/// writes no row.
#[test]
fn only_the_migration_that_admits_a_family_writes_its_row() {
    let chain = embedded_migrations();
    assert_eq!(admitting_position(ClientFamily::Python), 0);
    assert_eq!(admitting_position(ClientFamily::Rust), 0);
    assert_eq!(
        admitting_position(ClientFamily::TypeScript),
        typescript_client_family_position()
    );
    for own in every_family() {
        let admitting = admitting_position(own);
        for end in 1..=chain.len() {
            let written: Vec<usize> = (0..end)
                .filter(|position| {
                    family_row_at(&chain[..end], *position, own) == FamilyRow::Written(own)
                })
                .collect();
            let expected: Vec<usize> = [admitting].into_iter().filter(|at| *at < end).collect();
            assert_eq!(written, expected, "{own:?}, a chain of {end}");
        }
    }
}

// ---- Classification and decision ----

/// A chain of three migrations for the classification, independent of the
/// shipped chain.
fn test_chain() -> Vec<EmbeddedMigration> {
    [1000_i64, 1001, 1002]
        .map(|version| EmbeddedMigration {
            version,
            description: "test",
            script: SqlScript::new("test_migration", "SELECT 1"),
            admitted_families: &[],
            readers: ReaderPublication::NotPublished,
            locking: MigrationLocking::Online,
            contract: ContractChange::Compatible,
            exact_indexes: &[],
            retired_indexes: &[],
            checksum: [u8::try_from(version - 999).expect("a small test version"); CHECKSUM_BYTES],
        })
        .into()
}

fn succeeded(migration: &EmbeddedMigration) -> AppliedMigration {
    AppliedMigration {
        version: migration.version,
        run: RecordedRun::Succeeded,
        checksum: migration.checksum.to_vec(),
    }
}

fn foreign(version: i64) -> AppliedMigration {
    AppliedMigration {
        version,
        run: RecordedRun::Succeeded,
        checksum: vec![0],
    }
}

fn ledger(applied: Vec<AppliedMigration>, family: RecordedFamily) -> SchemaFacts {
    SchemaFacts::Ledger(Bookkeeping { applied, family })
}

fn no_ledger(schema_version_table: bool, tables: &[&str]) -> SchemaFacts {
    SchemaFacts::NoLedger {
        schema_version_table,
        horsies_tables: tables.iter().map(|name| (*name).to_owned()).collect(),
    }
}

const RUST: RecordedFamily = RecordedFamily::Recorded(ClientFamily::Rust);

#[test]
fn a_schema_without_a_ledger_is_empty_zero_x_or_unknown() {
    let chain = test_chain();
    assert_eq!(
        classify(no_ledger(false, &[]), &chain),
        Classification::Settled(DatabaseState::Empty)
    );
    assert_eq!(
        classify(
            no_ledger(true, &["horsies_schema_version", "horsies_tasks"]),
            &chain
        ),
        Classification::Settled(DatabaseState::Unsupported(SchemaRefusal::ZeroXPython {
            tables: vec![
                "horsies_schema_version".to_owned(),
                "horsies_tasks".to_owned()
            ],
        })),
    );
    assert_eq!(
        classify(no_ledger(false, &["horsies_tasks"]), &chain),
        Classification::Settled(DatabaseState::Unsupported(
            SchemaRefusal::UnknownHorsiesObjects {
                tables: vec!["horsies_tasks".to_owned()],
            }
        )),
    );
}

/// A version above the chain is not refused by the classification: the
/// stored release line and the rows of this build's versions decide it
/// ([`state_above_chain`]).
#[test]
fn a_version_above_the_chain_is_read_against_the_stored_line() {
    let chain = test_chain();
    let mut applied: Vec<AppliedMigration> = chain.iter().map(succeeded).collect();
    applied.push(foreign(1003));
    assert_eq!(
        classify(ledger(applied, RUST), &chain),
        Classification::AboveChain {
            stored: 1003,
            family: RUST,
        },
    );
}

/// Only this build's own line that does not migrate admits the migrations
/// after its chain: `SETTLED` at it, or an advance requested from it,
/// whatever the advance holder; every other reading leaves them to the
/// newer refusal.
#[test]
fn only_the_build_s_own_line_that_does_not_migrate_admits_later_migrations() {
    use crate::broker::release_line::AdvanceHolder;

    let line = |value: i32| ReleaseLine::from_stored(value).expect("a release line");
    let (below, own, above) = (line(1), line(2), line(3));
    let stored = |stage: LineStage, holder: AdvanceHolder| LineReading::Stored { stage, holder };
    for holder in [AdvanceHolder::Live, AdvanceHolder::Abandoned] {
        for stage in [
            LineStage::Settled { line: own },
            LineStage::AdvanceRequested {
                from: own,
                to: above,
            },
        ] {
            assert_eq!(
                later_migrations_admission(stored(stage, holder), own),
                LaterMigrationsAdmission::OwnLine,
                "{stage:?} with {holder:?}"
            );
        }
    }
    let readings = [
        LineReading::NoSchema,
        LineReading::SchemaBeforeLine,
        LineReading::FirstUpgradeStopped {
            newest: RUN_CLAIM_STATES_MIGRATION_VERSION,
        },
        LineReading::NotSettled,
        stored(LineStage::NotSettled, AdvanceHolder::Abandoned),
        stored(LineStage::Settled { line: below }, AdvanceHolder::Abandoned),
        stored(LineStage::Settled { line: above }, AdvanceHolder::Abandoned),
        stored(
            LineStage::AdvanceRequested {
                from: below,
                to: own,
            },
            AdvanceHolder::Live,
        ),
        stored(
            LineStage::Migrating {
                from: own,
                to: above,
            },
            AdvanceHolder::Abandoned,
        ),
        stored(
            LineStage::Migrating {
                from: below,
                to: own,
            },
            AdvanceHolder::Abandoned,
        ),
    ];
    for reading in readings {
        assert_eq!(
            later_migrations_admission(reading, own),
            LaterMigrationsAdmission::NotAdmitted,
            "{reading:?}"
        );
    }
}

/// The rows at or below this build's newest version admit the later
/// migrations only when they are exactly its chain, each recorded as
/// succeeded with this build's checksum.
#[test]
fn only_the_exact_chain_below_the_later_versions_admits_them() {
    let chain = test_chain();
    let exact: Vec<AppliedMigration> = chain.iter().map(succeeded).collect();
    assert!(holds_exactly_the_chain(&exact, &chain));

    let mut failed = exact.clone();
    failed[1].run = RecordedRun::Failed;
    let mut edited = exact.clone();
    edited[2].checksum = vec![0];
    let mut with_a_foreign_first_row = vec![foreign(65)];
    with_a_foreign_first_row.extend(exact.iter().cloned());
    let cases: [Vec<AppliedMigration>; 6] = [
        Vec::new(),
        exact[..2].to_vec(),
        vec![succeeded(&chain[0]), succeeded(&chain[2])],
        failed,
        edited,
        with_a_foreign_first_row,
    ];
    for applied in cases {
        assert!(!holds_exactly_the_chain(&applied, &chain), "{applied:?}");
    }
}

/// The rows of a database with later migrations admit them only when the
/// rows at or below the chain's newest version are exactly the chain and no
/// later row is recorded as failed. A failed later row gives the oldest
/// failed version, also when a later row after it succeeded; rows that are
/// not the chain are refused as not the chain before any later row is
/// read.
#[test]
fn a_failed_later_migration_is_not_admitted_beside_the_chain() {
    let chain = test_chain();
    let exact: Vec<AppliedMigration> = chain.iter().map(succeeded).collect();
    let failed = |version: i64| AppliedMigration {
        version,
        run: RecordedRun::Failed,
        checksum: vec![0],
    };
    let with = |later: &[AppliedMigration]| -> Vec<AppliedMigration> {
        exact.iter().chain(later).cloned().collect()
    };
    let mut edited = exact.clone();
    edited[2].checksum = vec![0];
    edited.push(failed(1004));

    assert_eq!(
        chain_beside_later_rows(&with(&[]), &chain),
        ChainBesideLaterRows::ChainWithNoFailedLater
    );
    assert_eq!(
        chain_beside_later_rows(&with(&[foreign(1003), foreign(1004)]), &chain),
        ChainBesideLaterRows::ChainWithNoFailedLater
    );
    assert_eq!(
        chain_beside_later_rows(&with(&[failed(1003)]), &chain),
        ChainBesideLaterRows::LaterMigrationFailed { version: 1003 }
    );
    assert_eq!(
        chain_beside_later_rows(&with(&[foreign(1003), failed(1004), failed(1005)]), &chain),
        ChainBesideLaterRows::LaterMigrationFailed { version: 1004 }
    );
    assert_eq!(
        chain_beside_later_rows(&edited, &chain),
        ChainBesideLaterRows::NotTheChain
    );
    assert_eq!(
        chain_beside_later_rows(&exact[..2], &chain),
        ChainBesideLaterRows::NotTheChain
    );
}

/// No baseline row, versions this build does not ship (a horsies-rust 0.x
/// ledger), a later migration without the baseline, and a gap.
#[test]
fn bookkeeping_that_does_not_start_the_chain_is_foreign() {
    let chain = test_chain();
    let cases: [(Vec<AppliedMigration>, Vec<i64>); 4] = [
        (Vec::new(), Vec::new()),
        ((1..=65).map(foreign).collect(), (1..=65).collect()),
        (vec![succeeded(&chain[1])], vec![1001]),
        (
            vec![succeeded(&chain[0]), succeeded(&chain[2])],
            vec![1000, 1002],
        ),
    ];
    for (applied, versions) in cases {
        assert_eq!(
            classify(ledger(applied, RUST), &chain),
            Classification::Settled(DatabaseState::Unsupported(
                SchemaRefusal::ForeignMigrations { versions }
            )),
        );
    }
}

#[test]
fn a_failed_row_is_incomplete_and_a_changed_checksum_is_edited() {
    let chain = test_chain();
    let mut failed: Vec<AppliedMigration> = chain.iter().map(succeeded).collect();
    failed[1].run = RecordedRun::Failed;
    assert_eq!(
        classify(ledger(failed, RUST), &chain),
        Classification::Settled(DatabaseState::Unsupported(
            SchemaRefusal::MigrationIncomplete { version: 1001 }
        )),
    );

    let mut edited: Vec<AppliedMigration> = chain.iter().map(succeeded).collect();
    edited[0].checksum = vec![0];
    assert_eq!(
        classify(ledger(edited, RUST), &chain),
        Classification::Settled(DatabaseState::Unsupported(SchemaRefusal::MigrationEdited {
            version: 1000,
            stored_checksum: vec![0],
            own_checksum: chain[0].checksum.to_vec(),
        })),
    );
}

#[test]
fn a_start_of_the_chain_is_behind_and_the_whole_chain_is_current() {
    let chain = test_chain();
    assert_eq!(
        classify(
            ledger(
                vec![succeeded(&chain[0]), succeeded(&chain[1])],
                RecordedFamily::NotRecorded
            ),
            &chain
        ),
        Classification::Settled(DatabaseState::Behind {
            applied: 2,
            family: RecordedFamily::NotRecorded,
        }),
    );
    assert_eq!(
        classify(ledger(chain.iter().map(succeeded).collect(), RUST), &chain),
        Classification::ChainCurrent { family: RUST },
    );
}

#[test]
fn each_state_decides_its_action() {
    use crate::broker::client_family::ClientFamily::{Python, Rust, TypeScript};

    let refusal = SchemaRefusal::MigrationIncomplete { version: 1000 };
    let cases = [
        (DatabaseState::Empty, Rust, InstallAction::ApplyFrom(0)),
        (
            DatabaseState::Behind {
                applied: 1,
                family: RecordedFamily::Recorded(Rust),
            },
            Rust,
            InstallAction::ApplyFrom(1),
        ),
        (
            DatabaseState::Behind {
                applied: 1,
                family: RecordedFamily::NotRecorded,
            },
            Python,
            InstallAction::ApplyFrom(1),
        ),
        (
            DatabaseState::Behind {
                applied: 1,
                family: RecordedFamily::Recorded(Python),
            },
            Rust,
            InstallAction::Refuse(InstallRefusal::OtherFamily {
                stored: Python,
                own: Rust,
            }),
        ),
        (
            DatabaseState::Current {
                family: RecordedFamily::Recorded(Python),
                readers: ReaderPresence::Published,
                later: LaterMigrations::NotRecorded,
            },
            Python,
            InstallAction::Ready,
        ),
        (
            DatabaseState::Current {
                family: RecordedFamily::Recorded(Python),
                readers: ReaderPresence::Missing,
                later: LaterMigrations::NotRecorded,
            },
            Python,
            InstallAction::CompleteInstall,
        ),
        (
            DatabaseState::Current {
                family: RecordedFamily::NotRecorded,
                readers: ReaderPresence::Published,
                later: LaterMigrations::NotRecorded,
            },
            Rust,
            InstallAction::CompleteInstall,
        ),
        (
            DatabaseState::Current {
                family: RecordedFamily::NotRecorded,
                readers: ReaderPresence::Missing,
                later: LaterMigrations::NotRecorded,
            },
            Rust,
            InstallAction::CompleteInstall,
        ),
        (
            DatabaseState::Current {
                family: RecordedFamily::Recorded(Rust),
                readers: ReaderPresence::Published,
                later: LaterMigrations::NotRecorded,
            },
            Python,
            InstallAction::Refuse(InstallRefusal::OtherFamily {
                stored: Rust,
                own: Python,
            }),
        ),
        (
            DatabaseState::Current {
                family: RecordedFamily::Recorded(Rust),
                readers: ReaderPresence::Missing,
                later: LaterMigrations::NotRecorded,
            },
            Python,
            InstallAction::Refuse(InstallRefusal::OtherFamily {
                stored: Rust,
                own: Python,
            }),
        ),
        (
            DatabaseState::Behind {
                applied: 1,
                family: RecordedFamily::Recorded(TypeScript),
            },
            Rust,
            InstallAction::Refuse(InstallRefusal::OtherFamily {
                stored: TypeScript,
                own: Rust,
            }),
        ),
        (
            DatabaseState::Current {
                family: RecordedFamily::Recorded(TypeScript),
                readers: ReaderPresence::Published,
                later: LaterMigrations::NotRecorded,
            },
            Python,
            InstallAction::Refuse(InstallRefusal::OtherFamily {
                stored: TypeScript,
                own: Python,
            }),
        ),
        (
            DatabaseState::Current {
                family: RecordedFamily::Recorded(TypeScript),
                readers: ReaderPresence::Published,
                later: LaterMigrations::NotRecorded,
            },
            TypeScript,
            InstallAction::Ready,
        ),
        (
            DatabaseState::Current {
                family: RecordedFamily::Recorded(Rust),
                readers: ReaderPresence::Published,
                later: LaterMigrations::NotRecorded,
            },
            TypeScript,
            InstallAction::Refuse(InstallRefusal::OtherFamily {
                stored: Rust,
                own: TypeScript,
            }),
        ),
        // Later migrations of this build's own line decide as none: the
        // install neither applies nor checks them.
        (
            DatabaseState::Current {
                family: RecordedFamily::Recorded(Rust),
                readers: ReaderPresence::Published,
                later: LaterMigrations::OfOwnLine { newest: 1003 },
            },
            Rust,
            InstallAction::Ready,
        ),
        (
            DatabaseState::Current {
                family: RecordedFamily::NotRecorded,
                readers: ReaderPresence::Missing,
                later: LaterMigrations::OfOwnLine { newest: 1003 },
            },
            Rust,
            InstallAction::CompleteInstall,
        ),
        (
            DatabaseState::Current {
                family: RecordedFamily::Recorded(Python),
                readers: ReaderPresence::Published,
                later: LaterMigrations::OfOwnLine { newest: 1003 },
            },
            Rust,
            InstallAction::Refuse(InstallRefusal::OtherFamily {
                stored: Python,
                own: Rust,
            }),
        ),
        (
            DatabaseState::Unsupported(refusal.clone()),
            Rust,
            InstallAction::Refuse(InstallRefusal::Schema(refusal)),
        ),
    ];
    for (state, own, action) in cases {
        assert_eq!(decide(&state, own), action, "{state:?} for {own:?}");
    }
}

// ---- Errors ----

#[test]
fn only_a_deadlock_runs_the_install_again() {
    assert!(is_deadlock_code(&SqlState::T_R_DEADLOCK_DETECTED));
    for code in [
        SqlState::T_R_SERIALIZATION_FAILURE,
        SqlState::LOCK_NOT_AVAILABLE,
        SqlState::DUPLICATE_TABLE,
    ] {
        assert!(!is_deadlock_code(&code), "{code:?}");
    }
    let not_sent = SchemaInstallError::Statement(StatementFailure::NotSent {
        statement: "read_schema_catalog",
        cause: NotSentCause::ConnectionClosed,
    });
    assert!(!not_sent.is_deadlock());
    assert!(!SchemaInstallError::Lock(InstallLockFailure::OwnershipLost).is_deadlock());
    assert!(
        !SchemaInstallError::Refused(SchemaRefusal::MigrationIncomplete { version: 1000 })
            .is_deadlock()
    );
}

#[test]
fn a_deadlock_pause_stays_within_its_bounds() {
    for attempt in 1..INSTALL_MAX_ATTEMPTS {
        let longest = Duration::from_millis(50 + 200 * (1_u64 << (attempt - 1)));
        for _ in 0..32 {
            let pause = run_again_backoff(attempt);
            assert!(
                pause >= Duration::from_millis(50) && pause <= longest,
                "attempt {attempt}: {pause:?}"
            );
        }
    }
}

#[test]
fn each_install_error_keeps_its_meaning_as_a_broker_error() {
    let refused = BrokerError::from(SchemaInstallError::Refused(SchemaRefusal::SchemaNewer {
        stored: 1002,
        own: 1001,
    }));
    assert!(matches!(
        refused,
        BrokerError::SchemaRefused(SchemaRefusal::SchemaNewer {
            stored: 1002,
            own: 1001
        })
    ));
    assert!(!refused.is_retryable());

    let other_family = BrokerError::from(SchemaInstallError::OtherFamily {
        stored: ClientFamily::Python,
        own: ClientFamily::Rust,
    });
    assert!(matches!(
        other_family,
        BrokerError::ClientFamilyMismatch {
            stored: RecordedFamily::Recorded(ClientFamily::Python),
            own: ClientFamily::Rust,
        }
    ));
    assert!(!other_family.is_retryable());

    let unknown = UnknownStoredFamily {
        stored: "GO".to_owned(),
    };
    let unknown_family =
        BrokerError::from(SchemaInstallError::UnknownStoredFamily(unknown.clone()));
    assert!(
        matches!(&unknown_family, BrokerError::UnknownStoredFamily(inner) if *inner == unknown),
        "{unknown_family:?}"
    );
    assert!(!unknown_family.is_retryable());

    let busy = BrokerError::from(SchemaInstallError::Lock(
        InstallLockFailure::WaitBoundReached {
            waited: INSTALL_LOCK_WAIT,
        },
    ));
    assert!(busy.is_retryable());
    let lost = BrokerError::from(SchemaInstallError::Lock(InstallLockFailure::OwnershipLost));
    assert!(lost.is_retryable());

    let timed_out = BrokerError::from(SchemaInstallError::Statement(StatementFailure::NotSent {
        statement: "read_schema_catalog",
        cause: NotSentCause::Checkout(CheckoutFailure::TimedOut {
            role: PoolRole::Session,
            waited: Duration::from_secs(30),
        }),
    }));
    assert!(matches!(timed_out, BrokerError::Statement(_)));
    assert!(timed_out.is_retryable());
}

#[test]
fn each_refusal_names_what_the_database_holds() {
    let cases = [
        (
            SchemaRefusal::ZeroXPython {
                tables: vec!["horsies_schema_version".to_owned()],
            },
            "horsies 0.x schema".to_owned(),
        ),
        (
            SchemaRefusal::UnknownHorsiesObjects {
                tables: vec!["horsies_tasks".to_owned(), "horsies_workflows".to_owned()],
            },
            "no schema bookkeeping (tables: horsies_tasks, horsies_workflows)".to_owned(),
        ),
        (
            SchemaRefusal::SchemaNewer {
                stored: 1002,
                own: 1001,
            },
            "version 1002 is newer than this build supports (1001)".to_owned(),
        ),
        (
            SchemaRefusal::ForeignMigrations {
                versions: Vec::new(),
            },
            format!(
                "found: none; this build ships {}",
                listed(&shipped_versions())
            ),
        ),
        (
            SchemaRefusal::MigrationIncomplete { version: 1001 },
            "schema migration 1001 is recorded as failed".to_owned(),
        ),
        (
            SchemaRefusal::MigrationEdited {
                version: 1000,
                stored_checksum: vec![0, 255],
                own_checksum: vec![1],
            },
            "stored checksum 00ff, this build 01".to_owned(),
        ),
    ];
    for (refusal, words) in cases {
        let shown = refusal.to_string();
        assert!(shown.contains(&words), "{shown}");
    }
}

// ---- One database test per install outcome ----

/// An empty database gets the whole chain in its bookkeeping, the 0.x guard
/// row and this client's family row.
#[tokio::test]
async fn an_empty_database_gets_the_chain_the_guard_row_and_the_family() {
    let database = MigrationTestDatabase::create().await;

    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");

    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    let run_facts: Vec<(i64, bool)> = database
        .client()
        .query(
            "SELECT execution_time, installed_on <= now() FROM horsies_migrations ORDER BY version",
            &[],
        )
        .await
        .expect("read the run facts")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert!(
        run_facts
            .iter()
            .all(|(nanos, recorded)| *nanos >= 0 && *recorded),
        "{run_facts:?}"
    );
    let guard: i32 = database
        .client()
        .query_one("SELECT max(version) FROM horsies_schema_version", &[])
        .await
        .expect("read the guard row")
        .get(0);
    assert_eq!(i64::from(guard), BASELINE_MIGRATION_VERSION);
    assert_eq!(family_row(&database).await.as_deref(), Some("RUST"));
    database.drop().await;
}

/// A database that holds the chain and this client's family gets no lock
/// and no write: the install returns while another session holds its lock.
#[tokio::test]
async fn a_current_database_is_left_alone_without_the_lock() {
    let database = MigrationTestDatabase::create().await;
    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    let before = installed_on(&database).await;
    let lock = test_lock();
    let holder = database.hold_lock(lock.key).await;

    database
        .install(ClientFamily::Rust, lock)
        .await
        .expect("a current database needs no lock");

    assert_eq!(installed_on(&database).await, before);
    drop(holder);
    database.drop().await;
}

#[tokio::test]
async fn a_zero_x_python_database_is_refused_unchanged() {
    let database = MigrationTestDatabase::create().await;
    database
        .execute(
            "CREATE TABLE horsies_schema_version \
             (version integer PRIMARY KEY, applied_at timestamptz NOT NULL); \
             CREATE TABLE horsies_tasks (id text PRIMARY KEY)",
        )
        .await;

    let refused = database
        .install(ClientFamily::Python, InstallLockPlan::fleet())
        .await;

    match refused {
        Err(SchemaInstallError::Refused(SchemaRefusal::ZeroXPython { tables })) => assert_eq!(
            tables,
            vec![
                "horsies_schema_version".to_owned(),
                "horsies_tasks".to_owned()
            ]
        ),
        other => panic!("expected a 0.x refusal, got {other:?}"),
    }
    assert!(!relation_exists(&database, MIGRATIONS_TABLE).await);
    database.drop().await;
}

#[tokio::test]
async fn horsies_tables_with_no_bookkeeping_are_refused_unchanged() {
    let database = MigrationTestDatabase::create().await;
    database
        .execute("CREATE TABLE horsies_tasks (id uuid)")
        .await;

    let refused = database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await;

    match refused {
        Err(SchemaInstallError::Refused(SchemaRefusal::UnknownHorsiesObjects { tables })) => {
            assert_eq!(tables, vec!["horsies_tasks".to_owned()]);
        }
        other => panic!("expected an unknown-objects refusal, got {other:?}"),
    }
    assert!(!relation_exists(&database, MIGRATIONS_TABLE).await);
    database.drop().await;
}

/// A version above the chain with no settled release line (the line table
/// holds no row) is refused unchanged: only this build's own line that does
/// not migrate admits migrations after its chain.
#[tokio::test]
async fn a_newer_version_is_refused_unchanged() {
    let database = MigrationTestDatabase::create().await;
    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    let own = expected_schema_version();
    let newer = own + 1;
    database.execute("DELETE FROM horsies_release_line").await;
    database
        .client()
        .execute(
            "INSERT INTO horsies_migrations \
                 (version, description, installed_on, success, checksum, execution_time) \
             VALUES ($1, 'from a newer build', now(), TRUE, '\\x00'::bytea, 0)",
            &[&newer],
        )
        .await
        .expect("record a newer version");
    let before = installed_on(&database).await;

    let refused = database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await;

    match refused {
        Err(SchemaInstallError::Refused(SchemaRefusal::SchemaNewer {
            stored,
            own: shipped,
        })) => {
            assert_eq!((stored, shipped), (newer, own));
        }
        other => panic!("expected a newer-schema refusal, got {other:?}"),
    }
    assert_eq!(installed_on(&database).await, before);
    let line_rows: i64 = database
        .client()
        .query_one("SELECT count(*) FROM horsies_release_line", &[])
        .await
        .expect("count the line rows")
        .get(0);
    assert_eq!(line_rows, 0);
    database.drop().await;
}

/// The script of the test migration of a later build of this build's
/// release line: an `Online` change, a CHECK on `horsies_tasks` added
/// `NOT VALID` (a catalog-only change), which a release that keeps the line
/// may ship.
const LATER_SAME_LINE_MIGRATION: SqlScript = SqlScript::new(
    "test_later_same_line_migration",
    "ALTER TABLE horsies_tasks ADD CONSTRAINT later_same_line_probe \
     CHECK (id IS NOT NULL) NOT VALID",
);

/// What an install of this build may change on a database that holds a
/// later migration: the bookkeeping rows with their install times, the
/// CHECK of the later migration with whether it is validated, and the
/// stored release line row.
#[derive(Debug, PartialEq, Eq)]
struct LaterMigrationState {
    bookkeeping: Vec<(i64, String, bool, Vec<u8>)>,
    installed_on: Vec<(i64, String)>,
    probe_validated: Option<bool>,
    line: (String, i32, String),
}

async fn later_migration_state(database: &MigrationTestDatabase) -> LaterMigrationState {
    let probe_validated = database
        .client()
        .query_opt(
            "SELECT convalidated FROM pg_constraint \
             WHERE conname = 'later_same_line_probe' \
               AND conrelid = 'horsies_tasks'::regclass",
            &[],
        )
        .await
        .expect("read the CHECK of the later migration")
        .map(|row| row.get(0));
    let line = database
        .client()
        .query_one(
            "SELECT state, settled_line, settled_at::text FROM horsies_release_line",
            &[],
        )
        .await
        .expect("read the line row");
    LaterMigrationState {
        bookkeeping: bookkeeping_rows(database).await,
        installed_on: installed_on(database).await,
        probe_validated,
        line: (line.get(0), line.get(1), line.get(2)),
    }
}

/// A broker on `database` in the schema mode `mode`, built as the core
/// builds the broker of a handle: `AssumeInitialized` is `ObserveOnly` with
/// no listener.
async fn broker_in_mode(
    database: &MigrationTestDatabase,
    mode: crate::manifest::SchemaMode,
) -> crate::broker::PostgresBroker {
    let config = crate::core::config::PostgresConfig::from_database_url(database.url());
    broker_of_config_in_mode(&config, mode).await
}

/// [`broker_in_mode`] on the database and pool settings of `config`.
async fn broker_of_config_in_mode(
    config: &crate::core::config::PostgresConfig,
    mode: crate::manifest::SchemaMode,
) -> crate::broker::PostgresBroker {
    let family = crate::ClientFamily::Rust;
    match mode {
        crate::manifest::SchemaMode::MigrateAndValidate => {
            crate::broker::PostgresBroker::connect_with(config, family)
                .await
                .expect("connect an installing broker")
        }
        crate::manifest::SchemaMode::ObserveOnly => {
            crate::broker::PostgresBroker::connect_observe_only(config, family)
                .await
                .expect("connect an observing broker")
        }
        crate::manifest::SchemaMode::AssumeInitialized => {
            crate::broker::PostgresBroker::connect_observe_only(config, family)
                .await
                .expect("connect an observing broker")
                .without_listener()
        }
    }
}

/// Every schema mode of a handle.
const EVERY_SCHEMA_MODE: [crate::manifest::SchemaMode; 3] = [
    crate::manifest::SchemaMode::MigrateAndValidate,
    crate::manifest::SchemaMode::ObserveOnly,
    crate::manifest::SchemaMode::AssumeInitialized,
];

/// The answer of the first operation of a new broker of `database` in each
/// schema mode, as a worker and as another process
/// ([`crate::broker::PostgresBroker::ensure_schema_initialized_as`]); each
/// broker is closed after it.
async fn first_operation_of_every_mode(
    database: &MigrationTestDatabase,
) -> Vec<(
    crate::manifest::SchemaMode,
    LineRole,
    Result<(), BrokerError>,
)> {
    let mut answers = Vec::new();
    for mode in EVERY_SCHEMA_MODE {
        for role in [LineRole::Worker, LineRole::Other] {
            let broker = broker_in_mode(database, mode).await;
            let answered = broker.ensure_schema_initialized_as(role).await;
            broker.close().await;
            drop(broker);
            answers.push((mode, role, answered));
        }
    }
    answers
}

/// The installs of this build: the first operation of a worker and of
/// another process, and `horsies upgrade`.
const EVERY_INSTALL_RULE: [InstallLineRule; 3] = [
    InstallLineRule::FirstOperation(LineRole::Worker),
    InstallLineRule::FirstOperation(LineRole::Other),
    InstallLineRule::Upgrade,
];

/// A later build of this build's release line applied one `Online`
/// migration ([`LATER_SAME_LINE_MIGRATION`], at the newest version plus
/// one), and the line stays settled at this build's line. This build still
/// starts: its read of the state finds its chain current with a later
/// migration of its line, the first operation of every schema mode is
/// admitted as a worker and as another process, and the installs of the
/// first operation and of `horsies upgrade` change nothing (the bookkeeping
/// rows and their install times, the later CHECK, still not validated, and
/// the line row).
#[tokio::test]
async fn a_build_of_the_settled_line_starts_beside_a_later_migration_of_its_line() {
    let database = MigrationTestDatabase::create_with_later_same_line_migration().await;
    let own = expected_schema_version();
    let before = later_migration_state(&database).await;

    let state = database.read_embedded_state().await;
    let mut installs = Vec::new();
    for rule in EVERY_INSTALL_RULE {
        installs.push((
            rule,
            database
                .install_with(ClientFamily::Rust, test_lock(), rule, StatementLog::Off)
                .await,
        ));
    }
    let first_operations = first_operation_of_every_mode(&database).await;
    let after = later_migration_state(&database).await;
    database.drop().await;

    assert_eq!(
        before.bookkeeping.last().map(|row| row.0),
        Some(own + 1),
        "the later migration is recorded"
    );
    assert_eq!(before.probe_validated, Some(false));
    assert_eq!(
        (before.line.0.as_str(), before.line.1),
        ("SETTLED", RELEASE_LINE.as_sql())
    );
    assert_eq!(
        state.expect("read the state"),
        DatabaseState::Current {
            family: RUST,
            readers: ReaderPresence::Published,
            later: LaterMigrations::OfOwnLine { newest: own + 1 },
        }
    );
    for (rule, installed) in installs {
        assert!(installed.is_ok(), "{rule:?}: {installed:?}");
    }
    for (mode, role, answered) in first_operations {
        assert!(answered.is_ok(), "{mode:?} as {role:?}: {answered:?}");
    }
    assert_eq!(after, before);
}

/// A producer of this build starts beside a later migration of its line
/// while an advance from its line is requested (a drain, with no holder):
/// its first operation in every schema mode and its install are admitted,
/// and nothing changes. A worker of the line meets the drain in its release
/// line check first and is superseded. Once the advance migrates, the
/// producer is refused at once by the line check (`RELEASE_LINE_SUPERSEDED`)
/// and the install reads the later migration as newer.
#[tokio::test]
async fn a_producer_of_a_draining_line_starts_beside_a_later_migration_until_it_migrates() {
    let database = MigrationTestDatabase::create_with_later_same_line_migration().await;
    let own = expected_schema_version();
    let pool = crate::test_support::sql::TestPoolOptions::new()
        .max_connections(2)
        .connect(database.url())
        .await
        .expect("connect a pool for the line transitions");
    let next = crate::test_support::request_advance_past_this_build(&pool).await;
    let before = later_migration_state(&database).await;

    let draining_state = database.read_embedded_state().await;
    let draining_install = database
        .install_with(
            ClientFamily::Rust,
            test_lock(),
            InstallLineRule::FirstOperation(LineRole::Other),
            StatementLog::Off,
        )
        .await;
    let mut draining_producers = Vec::new();
    for mode in EVERY_SCHEMA_MODE {
        let broker = broker_in_mode(&database, mode).await;
        draining_producers.push((
            mode,
            broker.ensure_schema_initialized_as(LineRole::Other).await,
        ));
        broker.close().await;
    }
    let after_producers = later_migration_state(&database).await;
    let worker = broker_in_mode(&database, crate::manifest::SchemaMode::MigrateAndValidate).await;
    let draining_worker = worker.ensure_schema_initialized_as(LineRole::Worker).await;
    worker.close().await;

    crate::test_support::begin_requested_advance(&pool, next).await;
    let migrating_state = database.read_embedded_state().await;
    let migrating_install = database
        .install_with(
            ClientFamily::Rust,
            test_lock(),
            InstallLineRule::FirstOperation(LineRole::Other),
            StatementLog::Off,
        )
        .await;
    let mut migrating_producers = Vec::new();
    for mode in EVERY_SCHEMA_MODE {
        let broker = broker_in_mode(&database, mode).await;
        migrating_producers.push((
            mode,
            broker.ensure_schema_initialized_as(LineRole::Other).await,
        ));
        broker.close().await;
    }
    pool.close().await;
    database.drop().await;

    assert_eq!(
        draining_state.expect("read the state during the drain"),
        DatabaseState::Current {
            family: RUST,
            readers: ReaderPresence::Published,
            later: LaterMigrations::OfOwnLine { newest: own + 1 },
        }
    );
    assert!(draining_install.is_ok(), "{draining_install:?}");
    for (mode, answered) in draining_producers {
        assert!(answered.is_ok(), "{mode:?}: {answered:?}");
    }
    assert_eq!(after_producers, before);
    assert!(
        matches!(
            draining_worker,
            Err(BrokerError::ReleaseLine(ReleaseLineRefusal::Superseded { own_line, to }))
                if own_line == RELEASE_LINE && to == next
        ),
        "{draining_worker:?}"
    );

    let newer = SchemaRefusal::SchemaNewer {
        stored: own + 1,
        own,
    };
    assert_eq!(
        migrating_state.expect("read the state while the advance migrates"),
        DatabaseState::Unsupported(newer.clone())
    );
    match migrating_install {
        Err(SchemaInstallError::Refused(refusal)) => assert_eq!(refusal, newer),
        other => panic!("expected a newer-schema refusal, got {other:?}"),
    }
    for (mode, answered) in migrating_producers {
        assert!(
            matches!(
                answered,
                Err(BrokerError::ReleaseLine(ReleaseLineRefusal::Superseded { own_line, to }))
                    if own_line == RELEASE_LINE && to == next
            ),
            "{mode:?}: {answered:?}"
        );
    }
}

/// The same database settled at another line (above this build's) refuses
/// this build at once, and changes nothing: the first operation of every
/// schema mode, as a worker and as another process, gets the release line
/// refusal `RELEASE_LINE_NEWER` from its one read of the line, and the
/// installs read the later migration as newer.
#[tokio::test]
async fn a_later_migration_under_another_settled_line_is_refused_unchanged() {
    let database = MigrationTestDatabase::create_with_later_same_line_migration().await;
    let own = expected_schema_version();
    let other_line = RELEASE_LINE.as_sql() + 1;
    database
        .client()
        .execute(
            "UPDATE horsies_release_line SET settled_line = $1",
            &[&other_line],
        )
        .await
        .expect("settle the line above this build's");
    let before = later_migration_state(&database).await;

    let state = database.read_embedded_state().await;
    let mut installs = Vec::new();
    for rule in EVERY_INSTALL_RULE {
        installs.push((
            rule,
            database
                .install_with(ClientFamily::Rust, test_lock(), rule, StatementLog::Off)
                .await,
        ));
    }
    let first_operations = first_operation_of_every_mode(&database).await;
    let after = later_migration_state(&database).await;
    database.drop().await;

    let newer = SchemaRefusal::SchemaNewer {
        stored: own + 1,
        own,
    };
    assert_eq!(
        state.expect("read the state"),
        DatabaseState::Unsupported(newer.clone())
    );
    for (rule, installed) in installs {
        match installed {
            Err(SchemaInstallError::Refused(refusal)) => {
                assert_eq!(refusal, newer, "{rule:?}");
            }
            other => panic!("{rule:?}: expected a newer-schema refusal, got {other:?}"),
        }
    }
    for (mode, role, answered) in first_operations {
        match answered {
            Err(BrokerError::ReleaseLine(ReleaseLineRefusal::Newer {
                stored: LineStage::Settled { line },
                own_line,
            })) => {
                assert_eq!(
                    (line.as_sql(), own_line),
                    (other_line, RELEASE_LINE),
                    "{mode:?} as {role:?}"
                );
            }
            other => panic!("{mode:?} as {role:?}: expected RELEASE_LINE_NEWER, got {other:?}"),
        }
    }
    assert_eq!(after, before);
}

/// A later build of this build's line recorded its migration as failed
/// (the bookkeeping row of [`LATER_SAME_LINE_MIGRATION`] with `success`
/// FALSE), and the line stays settled at this build's line. This build is
/// refused as a build whose chain holds that migration is: the state read,
/// every install and the first operation of an installing handle, as a
/// worker and as another process, answer `MigrationIncomplete` with the
/// failed version, and nothing changes. A handle that does not install
/// reads no bookkeeping row, as on a database with a failed migration of
/// its own chain.
#[tokio::test]
async fn a_failed_later_migration_of_the_line_refuses_the_build_unchanged() {
    let database = MigrationTestDatabase::create_with_later_same_line_migration().await;
    let own = expected_schema_version();
    let later = own + 1;
    let marked = database
        .client()
        .execute(
            "UPDATE horsies_migrations SET success = FALSE WHERE version = $1",
            &[&later],
        )
        .await
        .expect("record the later migration as failed");
    assert_eq!(marked, 1, "one bookkeeping row of the later migration");
    let before = later_migration_state(&database).await;

    let state = database.read_embedded_state().await;
    let mut installs = Vec::new();
    for rule in EVERY_INSTALL_RULE {
        installs.push((
            rule,
            database
                .install_with(ClientFamily::Rust, test_lock(), rule, StatementLog::Off)
                .await,
        ));
    }
    let mut first_operations = Vec::new();
    for role in [LineRole::Worker, LineRole::Other] {
        let broker =
            broker_in_mode(&database, crate::manifest::SchemaMode::MigrateAndValidate).await;
        first_operations.push((role, broker.ensure_schema_initialized_as(role).await));
        broker.close().await;
    }
    let after = later_migration_state(&database).await;
    database.drop().await;

    let failed = SchemaRefusal::MigrationIncomplete { version: later };
    assert_eq!(
        state.expect("read the state"),
        DatabaseState::Unsupported(failed.clone())
    );
    for (rule, installed) in installs {
        match installed {
            Err(SchemaInstallError::Refused(refusal)) => {
                assert_eq!(refusal, failed, "{rule:?}");
            }
            other => panic!("{rule:?}: expected a failed-migration refusal, got {other:?}"),
        }
    }
    for (role, answered) in first_operations {
        match answered {
            Err(BrokerError::SchemaRefused(refusal)) => {
                assert_eq!(refusal, failed, "{role:?}");
            }
            other => panic!("{role:?}: expected a failed-migration refusal, got {other:?}"),
        }
    }
    assert_eq!(after, before);
}

/// A horsies-rust 0.x ledger (versions 1 to 65) is foreign. The read takes
/// the newest 64 rows, so the refusal names versions 2 to 65.
#[tokio::test]
async fn a_horsies_rust_zero_x_ledger_is_refused_as_foreign() {
    let database = MigrationTestDatabase::create().await;
    database
        .execute(
            "CREATE TABLE horsies_migrations (version bigint PRIMARY KEY, \
             description text NOT NULL, installed_on timestamptz NOT NULL, \
             success boolean NOT NULL, checksum bytea NOT NULL, execution_time bigint NOT NULL); \
             INSERT INTO horsies_migrations \
             SELECT v, 'zero x', now(), TRUE, '\\x00'::bytea, 0 FROM generate_series(1, 65) AS v",
        )
        .await;

    let refused = database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await;

    match refused {
        Err(SchemaInstallError::Refused(SchemaRefusal::ForeignMigrations { versions })) => {
            assert_eq!(versions, (2..=65).collect::<Vec<i64>>());
        }
        other => panic!("expected a foreign-migrations refusal, got {other:?}"),
    }
    assert!(!relation_exists(&database, "horsies_tasks").await);
    database.drop().await;
}

#[tokio::test]
async fn a_failed_migration_row_is_refused_as_incomplete() {
    let database = MigrationTestDatabase::create().await;
    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    let last = expected_schema_version();
    database
        .client()
        .execute(
            "UPDATE horsies_migrations SET success = FALSE WHERE version = $1",
            &[&last],
        )
        .await
        .expect("record the last migration as failed");

    let refused = database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await;

    match refused {
        Err(SchemaInstallError::Refused(SchemaRefusal::MigrationIncomplete { version })) => {
            assert_eq!(version, last);
        }
        other => panic!("expected an incomplete-migration refusal, got {other:?}"),
    }
    database.drop().await;
}

#[tokio::test]
async fn a_changed_checksum_is_refused_as_edited() {
    let database = MigrationTestDatabase::create().await;
    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    database
        .client()
        .execute(
            "UPDATE horsies_migrations SET checksum = '\\x00'::bytea WHERE version = $1",
            &[&BASELINE_MIGRATION_VERSION],
        )
        .await
        .expect("change the stored checksum");

    let refused = database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await;

    match refused {
        Err(SchemaInstallError::Refused(SchemaRefusal::MigrationEdited {
            version,
            stored_checksum,
            own_checksum,
        })) => {
            assert_eq!(version, BASELINE_MIGRATION_VERSION);
            assert_eq!(stored_checksum, vec![0_u8]);
            assert_eq!(own_checksum, embedded_migrations()[0].checksum.to_vec());
        }
        other => panic!("expected an edited-migration refusal, got {other:?}"),
    }
    database.drop().await;
}

/// A database that holds migration 1000 alone, as Python's install leaves
/// it, gets the rest of the chain and keeps its family.
#[tokio::test]
async fn a_database_with_the_baseline_only_gets_the_rest_of_the_chain() {
    let database = MigrationTestDatabase::create().await;
    database.install_baseline_only(ClientFamily::Python).await;
    assert_eq!(bookkeeping_rows(&database).await, chain_rows(1));

    database
        .upgrade_install(ClientFamily::Python, InstallLockPlan::fleet())
        .await
        .expect("apply the rest of the chain");

    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    assert_eq!(family_row(&database).await.as_deref(), Some("PYTHON"));
    database.drop().await;
}

/// The other family is refused before any write: on a database behind the
/// chain no migration is applied, and on a current database nothing changes.
#[tokio::test]
async fn a_database_of_the_other_family_is_refused_before_any_write() {
    let behind = MigrationTestDatabase::create().await;
    behind.install_baseline_only(ClientFamily::Python).await;

    let refused = behind
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await;

    assert!(
        matches!(
            refused,
            Err(SchemaInstallError::OtherFamily {
                stored: ClientFamily::Python,
                own: ClientFamily::Rust,
            })
        ),
        "{refused:?}"
    );
    assert_eq!(bookkeeping_rows(&behind).await, chain_rows(1));
    behind.drop().await;

    let current = MigrationTestDatabase::create().await;
    current
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");

    let refused = current
        .install(ClientFamily::Python, InstallLockPlan::fleet())
        .await;

    assert!(
        matches!(
            refused,
            Err(SchemaInstallError::OtherFamily {
                stored: ClientFamily::Rust,
                own: ClientFamily::Python,
            })
        ),
        "{refused:?}"
    );
    assert_eq!(family_row(&current).await.as_deref(), Some("RUST"));
    current.drop().await;
}

/// A database that holds the chain with no family row gets this client's
/// row, and no migration runs again (Python `CompleteInstall`).
#[tokio::test]
async fn a_database_with_no_family_row_gets_this_client_s_row() {
    let database = MigrationTestDatabase::create().await;
    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    database.execute("DELETE FROM horsies_client_family").await;
    let before = installed_on(&database).await;

    database
        .install(ClientFamily::Python, InstallLockPlan::fleet())
        .await
        .expect("record the family");

    assert_eq!(family_row(&database).await.as_deref(), Some("PYTHON"));
    assert_eq!(installed_on(&database).await, before);
    database.drop().await;
}

/// A family row that holds no client family is corrupt stored data: the
/// install of either family is refused with the stored value at its state
/// read, and changes nothing. The test writes the row past its CHECK
/// (`horsies_client_family_family_known`), which it drops first.
#[tokio::test]
async fn a_family_row_that_holds_no_client_family_is_refused_and_unchanged() {
    let database = MigrationTestDatabase::create().await;
    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    database
        .execute(
            "ALTER TABLE horsies_client_family \
             DROP CONSTRAINT horsies_client_family_family_known; \
             UPDATE horsies_client_family SET family = 'GO'",
        )
        .await;
    let before = installed_on(&database).await;

    for own in [ClientFamily::Python, ClientFamily::Rust] {
        let refused = database.install(own, InstallLockPlan::fleet()).await;
        assert!(
            matches!(
                &refused,
                Err(SchemaInstallError::UnknownStoredFamily(UnknownStoredFamily { stored }))
                    if stored == "GO"
            ),
            "{refused:?}"
        );
    }
    assert_eq!(family_row(&database).await.as_deref(), Some("GO"));
    assert_eq!(installed_on(&database).await, before);
    database.drop().await;
}

/// The signatures of the history readers that do not exist, in order.
async fn missing_readers(database: &MigrationTestDatabase) -> Vec<String> {
    database
        .client()
        .query(
            "SELECT s.signature FROM horsies_history_reader_signatures() AS s \
             WHERE to_regprocedure(s.signature) IS NULL ORDER BY 1",
            &[],
        )
        .await
        .expect("read the reader signatures")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The leaf names of the lookup manifest, in probe order.
async fn manifest_leaves(database: &MigrationTestDatabase) -> Vec<String> {
    database
        .client()
        .query(
            "SELECT leaf_name FROM horsies_task_lookup_manifest ORDER BY probe_position",
            &[],
        )
        .await
        .expect("read the manifest")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// A database that holds the chain and its family row with readers missing
/// and an empty lookup manifest (an install that stopped before the
/// publication, as Python's install left it) gets the readers and the
/// manifest row of the static forever leaf, and no migration runs again
/// (Python `CompleteInstall`;
/// `test_an_install_that_stopped_before_the_publication_is_completed`).
#[tokio::test]
async fn a_database_whose_readers_are_missing_gets_them_published() {
    let database = MigrationTestDatabase::create().await;
    database
        .install(ClientFamily::Python, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    database
        .execute(
            "DROP FUNCTION horsies_task_detail_staged(uuid); \
             DROP FUNCTION horsies_task_result_staged(uuid); \
             DELETE FROM horsies_task_lookup_manifest;",
        )
        .await;
    assert_eq!(
        missing_readers(&database).await,
        vec![
            "horsies_task_detail_staged(uuid)".to_owned(),
            "horsies_task_result_staged(uuid)".to_owned(),
        ]
    );
    let before = installed_on(&database).await;

    database
        .install(ClientFamily::Python, InstallLockPlan::fleet())
        .await
        .expect("complete the install");

    assert!(missing_readers(&database).await.is_empty());
    assert_eq!(
        manifest_leaves(&database).await,
        vec!["horsies_task_history_forever_open".to_owned()]
    );
    let current: bool = database
        .client()
        .query_one("SELECT horsies_history_readers_current()", &[])
        .await
        .expect("read the reader stamps")
        .get(0);
    assert!(current);
    assert_eq!(installed_on(&database).await, before);
    assert_eq!(family_row(&database).await.as_deref(), Some("PYTHON"));
    database.drop().await;
}

/// A database with readers missing and no family row gets both, the
/// readers first (Python `CompleteInstall`).
#[tokio::test]
async fn a_database_with_no_readers_and_no_family_row_gets_both() {
    let database = MigrationTestDatabase::create().await;
    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    database
        .execute(
            "DROP FUNCTION horsies_task_history_duplicate_staged(uuid); \
             DELETE FROM horsies_task_lookup_manifest; \
             DELETE FROM horsies_client_family;",
        )
        .await;
    let before = installed_on(&database).await;

    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("complete the install");

    assert!(missing_readers(&database).await.is_empty());
    assert_eq!(
        manifest_leaves(&database).await,
        vec!["horsies_task_history_forever_open".to_owned()]
    );
    assert_eq!(family_row(&database).await.as_deref(), Some("RUST"));
    assert_eq!(installed_on(&database).await, before);
    database.drop().await;
}

/// A database of the other family with readers missing is refused and
/// changed in nothing: the family is checked before the publication.
#[tokio::test]
async fn a_database_of_the_other_family_with_readers_missing_is_refused_unchanged() {
    let database = MigrationTestDatabase::create().await;
    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    database
        .execute("DROP FUNCTION horsies_task_detail_staged(uuid);")
        .await;

    let refused = database
        .install(ClientFamily::Python, InstallLockPlan::fleet())
        .await;

    assert!(
        matches!(
            refused,
            Err(SchemaInstallError::OtherFamily {
                stored: ClientFamily::Rust,
                own: ClientFamily::Python,
            })
        ),
        "{refused:?}"
    );
    assert_eq!(
        missing_readers(&database).await,
        vec!["horsies_task_detail_staged(uuid)".to_owned()]
    );
    database.drop().await;
}

/// While another session holds the lock for the whole wait, the install
/// refuses with a retryable failure and changes nothing; once the lock is
/// free, it installs.
#[tokio::test]
async fn a_busy_lock_refuses_after_its_wait_and_changes_nothing() {
    let database = MigrationTestDatabase::create().await;
    let lock = test_lock();
    let holder = database.hold_lock(lock.key).await;

    let refused = database.install(ClientFamily::Rust, lock).await;

    match refused {
        Err(SchemaInstallError::Lock(InstallLockFailure::WaitBoundReached { waited })) => {
            assert_eq!(waited, lock.wait);
        }
        other => panic!("expected the wait bound, got {other:?}"),
    }
    assert!(!relation_exists(&database, MIGRATIONS_TABLE).await);

    let released: bool = holder
        .query_one("SELECT pg_advisory_unlock($1)", &[&lock.key])
        .await
        .expect("release the lock")
        .get(0);
    assert!(released);
    database
        .install(ClientFamily::Rust, lock)
        .await
        .expect("the free lock is taken");
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    drop(holder);
    database.drop().await;
}

/// Python `test_broker_postgres.py::TestBaselineInstall::test_install_finished_by_another_broker_while_waiting_is_not_repeated`:
/// an installer that waits for the lock reads the state again under it. When
/// another installer finished the chain during the wait, the waiter applies
/// nothing and returns.
#[tokio::test]
async fn an_install_finished_by_another_installer_during_the_wait_is_not_repeated() {
    let database = MigrationTestDatabase::create().await;
    let lock = InstallLockPlan {
        key: rand::rng().random_range(1..i64::MAX),
        wait: Duration::from_secs(60),
    };
    let holder = database.hold_lock(lock.key).await;
    let other_installer = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        database
            .install(ClientFamily::Rust, test_lock())
            .await
            .expect("the other installer installs the chain");
        let installed = installed_on(&database).await;
        let released: bool = holder
            .query_one("SELECT pg_advisory_unlock($1)", &[&lock.key])
            .await
            .expect("release the lock")
            .get(0);
        assert!(released);
        installed
    };

    let (waited, installed) =
        tokio::join!(database.install(ClientFamily::Rust, lock), other_installer);

    waited.expect("the waiter finds the chain current");
    assert_eq!(installed_on(&database).await, installed);
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    database.drop().await;
}

/// An installer that waits for the lock reads the state again under it. When
/// an installer of another family finished the chain during the wait, the
/// waiter is refused with the stored family and writes nothing: the read
/// under the lock is the barrier against another family during an install.
#[tokio::test]
async fn an_installer_of_another_family_that_waits_for_the_lock_is_refused_after_the_wait() {
    let database = MigrationTestDatabase::create().await;
    let lock = InstallLockPlan {
        key: rand::rng().random_range(1..i64::MAX),
        wait: Duration::from_secs(60),
    };
    let holder = database.hold_lock(lock.key).await;
    let other_installer = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        database
            .install(ClientFamily::Rust, test_lock())
            .await
            .expect("the Rust installer installs the chain");
        let installed = installed_on(&database).await;
        let released: bool = holder
            .query_one("SELECT pg_advisory_unlock($1)", &[&lock.key])
            .await
            .expect("release the lock")
            .get(0);
        assert!(released);
        installed
    };

    let (waited, installed) = tokio::join!(
        database.install(ClientFamily::TypeScript, lock),
        other_installer
    );

    assert!(
        matches!(
            waited,
            Err(SchemaInstallError::OtherFamily {
                stored: ClientFamily::Rust,
                own: ClientFamily::TypeScript,
            })
        ),
        "{waited:?}"
    );
    assert_eq!(installed_on(&database).await, installed);
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    assert_eq!(family_row(&database).await.as_deref(), Some("RUST"));
    database.drop().await;
}

/// The polls of [`wait_for_a_lock_try`], 20 ms apart: at most 10 s.
const LOCK_TRY_POLLS: u32 = 500;

/// The pause between two polls of [`wait_for_a_lock_try`].
const LOCK_TRY_POLL_INTERVAL: Duration = Duration::from_millis(20);

/// The statement timeout of the index build that runs while an installer
/// waits for the lock.
const INDEX_BUILD_STATEMENT_TIMEOUT: &str = "2s";

/// Whether a backend other than `observer` and `holder_pid` ran the lock try
/// of the install ([`TRY_INSTALL_LOCK`]) within [`LOCK_TRY_POLLS`] polls.
async fn wait_for_a_lock_try(observer: &Client, holder_pid: i32) -> bool {
    for _ in 0..LOCK_TRY_POLLS {
        let seen: bool = observer
            .query_one(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_stat_activity
                     WHERE datname = current_database()
                       AND pid NOT IN (pg_backend_pid(), $1)
                       AND query LIKE '%' || $2 || '%'
                 )",
                &[&holder_pid, &TRY_INSTALL_LOCK.sql()],
            )
            .await
            .expect("read the backends of the database")
            .get(0);
        match seen {
            true => return true,
            false => tokio::time::sleep(LOCK_TRY_POLL_INTERVAL).await,
        }
    }
    false
}

/// Python `clients/python/tests/integration/test_schema_lock_wait.py::test_waiting_migrator_does_not_block_a_concurrent_index_build`:
/// an installer that waits for the install lock holds no snapshot while it
/// waits: it tries the lock in one statement every [`INSTALL_LOCK_POLL`] and
/// holds no transaction between the tries. An index build that waits for
/// every older snapshot (`CREATE INDEX CONCURRENTLY`, the form of the index
/// steps that a lock holder runs) ends within its statement timeout while the
/// installer waits, and the installer installs the chain once the lock is
/// released.
#[tokio::test]
async fn an_installer_that_waits_for_the_lock_does_not_block_a_concurrent_index_build() {
    let database = MigrationTestDatabase::create().await;
    let lock = InstallLockPlan {
        key: rand::rng().random_range(1..i64::MAX),
        wait: Duration::from_secs(60),
    };
    let holder = database.hold_lock(lock.key).await;
    let holder_pid: i32 = holder
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("read the pid of the lock holder")
        .get(0);
    database
        .execute("CREATE TABLE lock_wait_probe (name text)")
        .await;
    let builder = database.database.connect().await;
    builder
        .batch_execute(&format!(
            "SET statement_timeout = '{INDEX_BUILD_STATEMENT_TIMEOUT}'"
        ))
        .await
        .expect("bound the index build");
    let build_during_the_wait = async {
        assert!(
            wait_for_a_lock_try(database.client(), holder_pid).await,
            "the installer tries the lock"
        );
        builder
            .batch_execute(
                "CREATE INDEX CONCURRENTLY lock_wait_probe_name ON lock_wait_probe (name)",
            )
            .await
            .expect("the index build ends while the installer waits");
        let released: bool = holder
            .query_one("SELECT pg_advisory_unlock($1)", &[&lock.key])
            .await
            .expect("release the lock")
            .get(0);
        assert!(released);
    };

    let (installed, ()) = tokio::join!(
        database.install(ClientFamily::Rust, lock),
        build_during_the_wait
    );

    installed.expect("the installer installs after the release");
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    drop(builder);
    drop(holder);
    database.drop().await;
}

/// Python `test_broker_postgres.py::TestBaselineInstall::test_read_only_broker_runs_no_schema_statement`:
/// an observe-only broker runs no schema statement. Its first operation
/// reads the release line, again under the install lock in share mode (no
/// install holds it), and a database with no line table does not admit it
/// (`NotYetAdvanced` with `StoredLine::NoSchema`): the reads and the lock are
/// not schema statements, and the database stays empty. Its `migrate`
/// installs nothing and reads nothing.
#[tokio::test]
async fn an_observe_only_broker_runs_no_schema_statement() {
    let database = MigrationTestDatabase::create().await;
    let broker = crate::broker::PostgresBroker::connect_observe_only(
        &crate::core::config::PostgresConfig::from_database_url(database.database.url()),
        crate::ClientFamily::Rust,
    )
    .await
    .expect("connect an observe-only broker");

    let refused = broker
        .ensure_schema_initialized()
        .await
        .expect_err("a database with no release line does not admit an observe-only broker");
    assert!(
        matches!(
            refused,
            crate::broker::BrokerError::ReleaseLine(
                crate::broker::release_line::ReleaseLineRefusal::NotYetAdvanced {
                    stored: crate::broker::release_line::StoredLine::NoSchema,
                    own_line: own,
                }
            ) if own == crate::broker::release_line::RELEASE_LINE
        ),
        "{refused:?}"
    );
    broker
        .migrate()
        .await
        .expect("an observe-only broker migrates nothing");

    assert!(!relation_exists(&database, MIGRATIONS_TABLE).await);
    assert!(!relation_exists(&database, "horsies_client_family").await);
    broker.close().await;
    drop(broker);
    database.drop().await;
}

/// An observe-only broker on a database at this build's line is admitted by
/// its read of the line and applies nothing: the bookkeeping rows keep their
/// install times.
#[tokio::test]
async fn an_observe_only_broker_on_an_installed_database_is_admitted_and_writes_nothing() {
    let database = MigrationTestDatabase::create().await;
    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    let before = installed_on(&database).await;
    let broker = crate::broker::PostgresBroker::connect_observe_only(
        &crate::core::config::PostgresConfig::from_database_url(database.database.url()),
        crate::ClientFamily::Rust,
    )
    .await
    .expect("connect an observe-only broker");

    broker
        .ensure_schema_initialized()
        .await
        .expect("a database at this build's line admits an observe-only broker");

    assert_eq!(installed_on(&database).await, before);
    broker.close().await;
    drop(broker);
    database.drop().await;
}

/// Python `test_broker_postgres.py::TestEnsureSchemaInitialized::test_ensure_schema_initialized_returns_ok_on_success`:
/// on a database that holds the chain and this client's family, the install
/// of a broker returns `Ok`, again on a second call, and applies no
/// migration: the bookkeeping rows keep their install times. (The install's
/// coverage pass writes leaves; `partition_maintenance` tests it.)
#[tokio::test]
async fn the_install_of_a_broker_on_a_current_database_is_ok_and_writes_nothing() {
    let database = MigrationTestDatabase::create().await;
    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    let before = installed_on(&database).await;
    let broker = crate::broker::PostgresBroker::connect_with(
        &crate::core::config::PostgresConfig::from_database_url(database.database.url()),
        crate::ClientFamily::Rust,
    )
    .await
    .expect("connect the broker");

    broker
        .ensure_schema_initialized()
        .await
        .expect("a current database is installed");
    broker
        .ensure_schema_initialized()
        .await
        .expect("a second call is a no-op");

    assert_eq!(installed_on(&database).await, before);
    broker.close().await;
    drop(broker);
    database.drop().await;
}

/// The structural signature of one relation: a hash of its kind,
/// persistence, access method and options; its columns with their types,
/// defaults and identity; its constraints, indexes and triggers. `$1` is the
/// relation name.
const RELATION_SCHEMA_SIGNATURE_SQL: &str = "\
SELECT encode(sha256(convert_to(
    jsonb_build_object(
        'relation', jsonb_build_array(
            relation.relkind, relation.relpersistence, relation.relam, relation.reloptions
        ),
        'columns', COALESCE((
            SELECT jsonb_agg(
                jsonb_build_array(
                    attribute.attnum, attribute.attname, attribute.atttypid, attribute.atttypmod,
                    attribute.attcollation, attribute.attnotnull, attribute.attidentity,
                    attribute.attgenerated, pg_get_expr(defaults.adbin, defaults.adrelid)
                ) ORDER BY attribute.attnum
            )
            FROM pg_attribute AS attribute
            LEFT JOIN pg_attrdef AS defaults
              ON defaults.adrelid = attribute.attrelid AND defaults.adnum = attribute.attnum
            WHERE attribute.attrelid = relation.oid AND attribute.attnum > 0
              AND NOT attribute.attisdropped
        ), '[]'::jsonb),
        'constraints', COALESCE((
            SELECT jsonb_agg(
                jsonb_build_array(
                    constraints.conname, constraints.contype, constraints.convalidated,
                    pg_get_constraintdef(constraints.oid, false)
                ) ORDER BY constraints.conname
            )
            FROM pg_constraint AS constraints
            WHERE constraints.conrelid = relation.oid
        ), '[]'::jsonb),
        'indexes', COALESCE((
            SELECT jsonb_agg(
                jsonb_build_array(
                    indexes.indisvalid, indexes.indisready, pg_get_indexdef(indexes.indexrelid)
                ) ORDER BY indexes.indexrelid
            )
            FROM pg_index AS indexes
            WHERE indexes.indrelid = relation.oid
        ), '[]'::jsonb),
        'triggers', COALESCE((
            SELECT jsonb_agg(
                jsonb_build_array(triggers.tgenabled, pg_get_triggerdef(triggers.oid, false))
                ORDER BY triggers.tgname
            )
            FROM pg_trigger AS triggers
            WHERE triggers.tgrelid = relation.oid AND NOT triggers.tgisinternal
        ), '[]'::jsonb)
    )::text,
    'UTF8'
)), 'hex')
FROM pg_class AS relation
WHERE relation.oid = to_regclass($1)";

/// The structural signature of the history parent, the forever history
/// relation and the key reservation table, read in UTC so that two captures
/// compare.
async fn history_relation_signatures(database: &MigrationTestDatabase) -> Vec<(String, String)> {
    database
        .client()
        .batch_execute("SET TIME ZONE 'UTC'")
        .await
        .expect("render in UTC");
    let mut signatures = Vec::new();
    for relation in [
        crate::core::history::names::TASK_HISTORY_PARENT,
        crate::core::history::names::TASK_HISTORY_FOREVER,
        crate::core::history::names::KEY_RESERVATIONS,
    ] {
        let signature: String = database
            .client()
            .query_one(RELATION_SCHEMA_SIGNATURE_SQL, &[&relation])
            .await
            .unwrap_or_else(|error| panic!("read the signature of {relation}: {error}"))
            .get(0);
        signatures.push((relation.to_owned(), signature));
    }
    signatures
}

/// Installs the schema through a broker of its own, as a new client process
/// does, and closes the broker.
async fn install_through_a_new_broker(database: &MigrationTestDatabase) {
    let broker = crate::broker::PostgresBroker::connect_with(
        &crate::core::config::PostgresConfig::from_database_url(database.database.url()),
        crate::ClientFamily::Rust,
    )
    .await
    .expect("connect the broker");
    broker
        .ensure_schema_initialized()
        .await
        .expect("install the schema");
    broker.close().await;
}

/// A second install, by another broker, leaves the structure of the history
/// parent, the forever history relation and the key reservation table
/// unchanged, and the stored version stays the newest version of the chain.
#[tokio::test]
async fn a_second_install_leaves_the_history_relations_unchanged() {
    let database = MigrationTestDatabase::create().await;
    install_through_a_new_broker(&database).await;
    let before = history_relation_signatures(&database).await;

    install_through_a_new_broker(&database).await;

    assert_eq!(history_relation_signatures(&database).await, before);
    let version: i64 = database
        .client()
        .query_one("SELECT MAX(version) FROM horsies_migrations", &[])
        .await
        .expect("read the stored version")
        .get(0);
    assert_eq!(version, expected_schema_version());
    database.drop().await;
}

/// A statement of migration 1000 fails: its transaction rolls back with its
/// bookkeeping row and the family table, and the lock is released.
#[tokio::test]
async fn a_failed_migration_rolls_back_and_releases_the_lock() {
    let database = MigrationTestDatabase::create().await;
    // A view is not a table, so the state read sees an empty schema; the
    // baseline's CREATE TABLE horsies_tasks then fails.
    database
        .execute("CREATE VIEW horsies_tasks AS SELECT 1 AS id")
        .await;
    let lock = test_lock();

    let failed = database.install(ClientFamily::Rust, lock).await;

    match failed {
        Err(SchemaInstallError::InMigration {
            version: 1000,
            failure: StatementFailure::StatementRefused { statement, cause },
        }) => {
            assert_eq!(statement, "migration_1000_baseline");
            assert_eq!(cause.server_error().code(), &SqlState::DUPLICATE_TABLE);
        }
        other => panic!("expected the refused migration, got {other:?}"),
    }
    assert!(!relation_exists(&database, MIGRATIONS_TABLE).await);
    assert!(!relation_exists(&database, "horsies_client_family").await);
    let holder = database.hold_lock(lock.key).await;
    drop(holder);
    database.drop().await;
}

/// The text of a schema change that outlasts the deadline below.
static SLOW_SCHEMA_CHANGE: SqlScript =
    SqlScript::new("test_slow_schema_change", "SELECT pg_sleep(1.5)");

/// A schema change runs with no deadline; the same text through
/// `run_script` is cancelled at its deadline and its connection is
/// discarded.
#[tokio::test]
async fn a_schema_change_runs_past_the_deadline_that_cancels_a_script() {
    let database = MigrationTestDatabase::create().await;
    let handle = core_handle(database.database.url());
    let open = handle
        .pools()
        .expect("the statement layer accepts the test URL");
    let mut connection = open
        .pools()
        .session_work()
        .checkout(CheckoutClass::Batch)
        .await
        .expect("check out a connection");
    let held = InstallLockHeld::acquired(crate::test_support::TEST_WORK_BOUND);
    connection
        .run_schema_change(&SchemaChange::of(&SLOW_SCHEMA_CHANGE), &held)
        .await
        .expect("a schema change has no deadline");
    let failure = connection
        .run_script(
            &SLOW_SCHEMA_CHANGE,
            WorkDeadline::caller_work(Duration::from_millis(300)),
        )
        .await
        .expect_err("a script is cancelled at its deadline");
    assert!(
        matches!(
            failure,
            StatementFailure::StatementRefused {
                cause: RefusalCause::CancelledAfterBound { .. },
                ..
            }
        ),
        "{failure:?}"
    );
    assert!(matches!(
        connection
            .run_script(
                &SLOW_SCHEMA_CHANGE,
                WorkDeadline::caller_work(Duration::from_millis(300)),
            )
            .await
            .expect_err("a discarded connection runs nothing"),
        StatementFailure::NotSent {
            cause: NotSentCause::ConnectionDiscarded,
            ..
        }
    ));
    drop(connection);
    drop(open);
    let _closed = handle.close().await;
    database.drop().await;
}

/// A release that frees no lock is reported as lost ownership.
#[tokio::test]
async fn a_release_that_frees_no_lock_is_ownership_lost() {
    let database = MigrationTestDatabase::create().await;
    let handle = core_handle(database.database.url());
    let open = handle
        .pools()
        .expect("the statement layer accepts the test URL");
    let connection = open
        .pools()
        .session_work()
        .checkout(CheckoutClass::Batch)
        .await
        .expect("check out a connection");
    let session = LockSession {
        attempt: LockAttempt {
            connection,
            hold: LockHold::MayHold,
        },
        held: InstallLockHeld::acquired(crate::test_support::TEST_WORK_BOUND),
    };

    let released = session.release(test_lock().key, StatementLog::Off).await;

    assert!(
        matches!(
            released,
            Err(SchemaInstallError::Lock(InstallLockFailure::OwnershipLost))
        ),
        "{released:?}"
    );
    drop(open);
    let _closed = handle.close().await;
    database.drop().await;
}

/// Python `test_broker_postgres.py::TestPostgresBrokerPgBouncerWiring::test_schema_lock_cancellation_releases_and_closes`:
/// a lock session dropped while it may hold the lock (an install whose
/// caller left) discards its connection. The server ends that session and
/// its lock, so another session takes the lock.
#[tokio::test]
async fn a_dropped_lock_session_frees_the_lock_with_its_session() {
    let database = MigrationTestDatabase::create().await;
    let handle = core_handle(database.database.url());
    let open = handle
        .pools()
        .expect("the statement layer accepts the test URL");
    let lock = test_lock();
    let session = LockSession::acquire(open.pools().session_work(), lock, StatementLog::Off)
        .await
        .expect("a free lock is taken");
    let taken_by_another_session = || async {
        database
            .client()
            .query_one("SELECT pg_try_advisory_lock($1)", &[&lock.key])
            .await
            .expect("try the lock from another session")
            .get::<_, bool>(0)
    };
    assert!(
        !taken_by_another_session().await,
        "the lock session holds the lock"
    );

    drop(session);

    let mut freed = false;
    for _ in 0..250 {
        if taken_by_another_session().await {
            freed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(freed, "the lock is free once the dropped session ends");
    let _unlocked = database
        .client()
        .query_one("SELECT pg_advisory_unlock($1)", &[&lock.key])
        .await
        .expect("release the lock of the test session");
    drop(open);
    let _closed = handle.close().await;
    database.drop().await;
}

/// A deadlock runs the whole install again: the first two runs meet one,
/// the third installs.
#[tokio::test]
async fn a_deadlock_runs_the_install_again() {
    let database = MigrationTestDatabase::create().await;
    inject_deadlocks(&database, 2).await;

    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("the third run installs");

    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    database.drop().await;
}

/// A deadlock on every run ends after [`INSTALL_MAX_ATTEMPTS`] runs with the
/// deadlock, and nothing is installed.
#[tokio::test]
async fn a_deadlock_on_every_run_stops_after_the_last_attempt() {
    let database = MigrationTestDatabase::create().await;
    inject_deadlocks(&database, i64::MAX).await;

    let failed = database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await;

    match failed {
        Err(SchemaInstallError::InMigration {
            failure: StatementFailure::StatementRefused { cause, .. },
            ..
        }) => {
            assert!(is_deadlock_refusal(&cause), "{cause}");
        }
        other => panic!("expected the deadlock, got {other:?}"),
    }
    let runs: i64 = database
        .client()
        .query_one("SELECT last_value FROM install_deadlock_probe", &[])
        .await
        .expect("read the probe count")
        .get(0);
    assert_eq!(runs, i64::from(INSTALL_MAX_ATTEMPTS));
    assert!(!relation_exists(&database, MIGRATIONS_TABLE).await);
    database.drop().await;
}

// ---- The history readers of migration 1000 ----

/// The install returns with the history readers published: each reader of
/// `horsies_history_reader_signatures()` exists and is current, the manifest
/// is the static forever leaf, and the detail reader answers an unknown id
/// with no row (Python `test_install_returns_with_the_history_readers_published`).
#[tokio::test]
async fn an_installed_database_has_its_history_readers() {
    let database = MigrationTestDatabase::create().await;

    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");

    let client = database.client();
    let missing: Vec<String> = client
        .query(
            "SELECT s.signature FROM horsies_history_reader_signatures() AS s \
             WHERE to_regprocedure(s.signature) IS NULL ORDER BY 1",
            &[],
        )
        .await
        .expect("read the reader signatures")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert!(missing.is_empty(), "missing readers: {missing:?}");
    let current: bool = client
        .query_one("SELECT horsies_history_readers_current()", &[])
        .await
        .expect("read the reader stamps")
        .get(0);
    assert!(current);
    let manifest: Vec<String> = client
        .query(
            "SELECT leaf_name FROM horsies_task_lookup_manifest ORDER BY probe_position",
            &[],
        )
        .await
        .expect("read the manifest")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        manifest,
        vec!["horsies_task_history_forever_open".to_owned()]
    );
    let unknown = uuid::Uuid::new_v4();
    let detail_rows: i64 = client
        .query_one(
            "SELECT count(*) FROM horsies_task_detail_staged($1)",
            &[&unknown],
        )
        .await
        .expect("call the detail reader")
        .get(0);
    assert_eq!(detail_rows, 0);
    database.drop().await;
}

/// The transaction of a migration is READ COMMITTED whatever the server
/// default is: the publication refuses any other isolation (25000).
#[tokio::test]
async fn the_readers_are_published_under_a_serializable_server_default() {
    let database = MigrationTestDatabase::create().await;
    database
        .execute(&format!(
            "ALTER DATABASE \"{}\" SET default_transaction_isolation = 'serializable'",
            database.database.name()
        ))
        .await;

    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install under a serializable default");

    let current: bool = database
        .client()
        .query_one("SELECT horsies_history_readers_current()", &[])
        .await
        .expect("read the reader stamps")
        .get(0);
    assert!(current);
    database.drop().await;
}

/// A publication that fails rolls migration 1000 back with it: no
/// bookkeeping table, no family table, no lookup manifest. An event trigger
/// fails the DDL of the publication statement only.
#[tokio::test]
async fn a_failed_reader_publication_rolls_back_migration_1000() {
    let database = MigrationTestDatabase::create().await;
    database
        .execute(
            "CREATE FUNCTION install_publication_probe() RETURNS event_trigger
             LANGUAGE plpgsql AS $$
             BEGIN
                 IF current_query() LIKE 'SELECT outcome FROM horsies_publish_history_readers()%' THEN
                     RAISE EXCEPTION 'injected publication failure';
                 END IF;
             END
             $$",
        )
        .await;
    database
        .execute(
            "CREATE EVENT TRIGGER install_publication_probe ON ddl_command_start
             EXECUTE FUNCTION install_publication_probe()",
        )
        .await;

    let failed = database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await;

    match failed {
        Err(SchemaInstallError::InMigration {
            version: 1000,
            failure: StatementFailure::StatementRefused { statement, cause },
        }) => {
            assert_eq!(statement, "publish_history_readers");
            assert_eq!(cause.server_error().code(), &SqlState::RAISE_EXCEPTION);
        }
        other => panic!("expected the refused publication, got {other:?}"),
    }
    assert!(!relation_exists(&database, MIGRATIONS_TABLE).await);
    assert!(!relation_exists(&database, "horsies_client_family").await);
    assert!(!relation_exists(&database, "horsies_task_lookup_manifest").await);
    database.drop().await;
}

// ---- Index steps ----

/// The exact index of the index-step tests.
static STEP_EXACT: [ExactIndex; 1] = [exact_index!(
    "horsies_test_step_idx",
    "horsies_tasks",
    "(queue_name, priority)"
)];

/// The key of [`STEP_EXACT`], as `pg_get_indexdef` writes it.
const STEP_EXACT_KEY: &str = "(queue_name, priority)";

/// The retired index of the index-step tests.
static STEP_RETIRED: [RetiredIndex; 1] =
    [retired_index!("horsies_test_retired_idx", "horsies_tasks")];

/// A chain of migration 1000 (installed by the test, never applied from
/// here) and migration 1001 with `script`, [`STEP_EXACT`] and
/// [`STEP_RETIRED`].
fn step_chain(script: SqlScript) -> Vec<EmbeddedMigration> {
    vec![
        EmbeddedMigration {
            version: BASELINE_MIGRATION_VERSION,
            description: "baseline",
            script: SqlScript::new("test_baseline", "SELECT 1"),
            admitted_families: &[],
            readers: ReaderPublication::NotPublished,
            locking: MigrationLocking::Online,
            contract: ContractChange::Compatible,
            exact_indexes: &[],
            retired_indexes: &[],
            checksum: [0; CHECKSUM_BYTES],
        },
        EmbeddedMigration {
            version: 1001,
            description: "index steps",
            script,
            admitted_families: &[],
            readers: ReaderPublication::NotPublished,
            locking: MigrationLocking::Online,
            contract: ContractChange::Compatible,
            exact_indexes: &STEP_EXACT,
            retired_indexes: &STEP_RETIRED,
            checksum: [1; CHECKSUM_BYTES],
        },
    ]
}

/// The script of migration 1001 that commits.
const STEP_SCRIPT: SqlScript = SqlScript::new("test_index_steps", "SELECT 1");

/// The script of migration 1001 that fails: its transaction rolls back.
const FAILING_STEP_SCRIPT: SqlScript = SqlScript::new(
    "test_index_steps_failing",
    "SELECT horsies_test_no_such_function()",
);

impl MigrationTestDatabase {
    /// Installs migration 1000 alone, then applies `chain` from index 1 on
    /// ([`apply_chain`]) on one session-work connection of a new core
    /// handle.
    async fn apply_after_baseline(
        &self,
        chain: &[EmbeddedMigration],
    ) -> Result<(), SchemaInstallError> {
        let handle = core_handle(self.database.url());
        let open = handle
            .pools()
            .expect("the statement layer accepts the test URL");
        let mut connection = open
            .pools()
            .session_work()
            .checkout(CheckoutClass::Batch)
            .await
            .expect("check out a connection");
        let applied = apply_chain(
            &mut connection,
            &InstallLockHeld::acquired(crate::test_support::TEST_WORK_BOUND),
            chain,
            1,
            ClientFamily::Rust,
            ChainSettle::FirstLine(RELEASE_LINE),
            StatementLog::Off,
        )
        .await;
        drop(connection);
        drop(open);
        let _closed = handle.close().await;
        applied.map_err(|failure| match failure {
            RunFailure::Install(error) => error,
            lock_wait @ RunFailure::LockWaitMet { .. } => {
                panic!("the index step migration met no lock wait: {lock_wait}")
            }
        })
    }

    /// The oid of the relation `name`, or `None` when no relation has it.
    async fn relation_oid(&self, name: &str) -> Option<u32> {
        self.client()
            .query_one(
                "SELECT to_regclass($1)::oid FROM (SELECT 1) AS one",
                &[&name],
            )
            .await
            .expect("read the catalog")
            .get(0)
    }

    /// The definition and the validity of the index `name`, or `None` when
    /// no index has the name.
    async fn index_form(&self, name: &str) -> Option<(String, bool)> {
        self.client()
            .query_opt(
                "SELECT pg_get_indexdef(i.indexrelid), i.indisvalid FROM pg_index AS i \
                 WHERE i.indexrelid = to_regclass($1)",
                &[&name],
            )
            .await
            .expect("read the index")
            .map(|row| (row.get(0), row.get(1)))
    }
}

/// Every declared index name of the chain and of these tests is an unquoted
/// identifier whose build and claim names stay inside the identifier limit.
#[test]
fn every_declared_index_name_leaves_room_for_its_build_and_claim_names() {
    let exact = embedded_migrations()
        .iter()
        .flat_map(|migration| migration.exact_indexes.iter())
        .chain(STEP_EXACT.iter());
    for index in exact {
        assert!(
            index.name.len() <= MAX_STEP_INDEX_NAME_BYTES,
            "{}",
            index.name
        );
        for name in [index.name, index.table, index.build_name, index.claim_name] {
            assert!(crate::db::SqlIdentifier::parse(name).is_ok(), "{name}");
        }
    }
    let retired = embedded_migrations()
        .iter()
        .flat_map(|migration| migration.retired_indexes.iter())
        .chain(STEP_RETIRED.iter());
    for index in retired {
        assert!(
            index.name.len() <= MAX_STEP_INDEX_NAME_BYTES,
            "{}",
            index.name
        );
        for name in [index.name, index.table, index.claim_name] {
            assert!(crate::db::SqlIdentifier::parse(name).is_ok(), "{name}");
        }
    }
}

/// Python `TestExactIndexInstall::test_an_upgrade_keeps_each_exact_index_whose_shape_matches`:
/// an index whose name and form match the declaration is kept, not rebuilt.
#[tokio::test]
async fn an_index_step_keeps_an_exact_index_whose_form_matches() {
    let database = MigrationTestDatabase::create().await;
    database.install_baseline_only(ClientFamily::Rust).await;
    database
        .execute("CREATE INDEX horsies_test_step_idx ON horsies_tasks (queue_name, priority)")
        .await;
    let before = database.relation_oid("horsies_test_step_idx").await;
    assert!(before.is_some());

    database
        .apply_after_baseline(&step_chain(STEP_SCRIPT))
        .await
        .expect("apply migration 1001");

    assert_eq!(database.relation_oid("horsies_test_step_idx").await, before);
    assert_eq!(
        bookkeeping_rows(&database)
            .await
            .iter()
            .map(|row| row.0)
            .collect::<Vec<i64>>(),
        vec![1000, 1001]
    );
    database.drop().await;
}

/// Python `TestExactIndexInstall::test_an_upgrade_drops_a_build_that_an_earlier_upgrade_left`:
/// an invalid index under the name (an interrupted concurrent build) is
/// built again, and the build and claim indexes that an interrupted
/// replacement left are dropped.
#[tokio::test]
async fn an_index_step_builds_an_invalid_index_again_and_drops_the_leftovers() {
    let database = MigrationTestDatabase::create().await;
    database.install_baseline_only(ClientFamily::Rust).await;
    database
        .execute(
            "CREATE INDEX horsies_test_step_idx ON horsies_tasks (queue_name, priority); \
             UPDATE pg_index SET indisvalid = FALSE \
             WHERE indexrelid = 'horsies_test_step_idx'::regclass; \
             CREATE INDEX horsies_test_step_idx_build ON horsies_tasks (queue_name); \
             CREATE INDEX horsies_test_step_idx_claim ON horsies_tasks (priority);",
        )
        .await;
    let invalid = database.relation_oid("horsies_test_step_idx").await;
    assert_eq!(
        database
            .index_form("horsies_test_step_idx")
            .await
            .map(|form| form.1),
        Some(false)
    );

    database
        .apply_after_baseline(&step_chain(STEP_SCRIPT))
        .await
        .expect("apply migration 1001");

    let (definition, valid) = database
        .index_form("horsies_test_step_idx")
        .await
        .expect("the exact index exists");
    assert!(valid);
    assert!(definition.contains(STEP_EXACT_KEY), "{definition}");
    assert_ne!(
        database.relation_oid("horsies_test_step_idx").await,
        invalid
    );
    assert_eq!(
        database.relation_oid("horsies_test_step_idx_build").await,
        None
    );
    assert_eq!(
        database.relation_oid("horsies_test_step_idx_claim").await,
        None
    );
    database.drop().await;
}

/// Python `TestExactIndexInstall::test_a_replaced_index_keeps_its_name_while_the_old_one_drops`:
/// an index of the name with another form is replaced; each concurrent drop
/// of the step finds an index of the declared form under the name. An event
/// trigger records the form under the name at each `DROP INDEX`, through
/// dblink, so the recording writes nothing in the transaction of the drop
/// (`DROP INDEX CONCURRENTLY` must be its first action).
#[tokio::test]
async fn a_replaced_index_keeps_its_name_while_the_old_one_drops() {
    let database = MigrationTestDatabase::create().await;
    database.install_baseline_only(ClientFamily::Rust).await;
    database
        .execute(
            "CREATE INDEX horsies_test_step_idx ON horsies_tasks (queue_name); \
             CREATE EXTENSION IF NOT EXISTS dblink; \
             CREATE TABLE horsies_test_seen_at_drop (definition text NOT NULL);",
        )
        .await;
    let before = database.relation_oid("horsies_test_step_idx").await;
    let recorder = format!(
        "CREATE FUNCTION horsies_test_record_drop() RETURNS event_trigger \
         LANGUAGE plpgsql AS $$ \
         BEGIN \
             PERFORM dblink_exec({url}, format( \
                 'INSERT INTO horsies_test_seen_at_drop VALUES (%L)', \
                 coalesce(pg_get_indexdef(to_regclass('horsies_test_step_idx')), '<absent>'))); \
         END $$; \
         CREATE EVENT TRIGGER horsies_test_record_drop ON ddl_command_start \
         WHEN TAG IN ('DROP INDEX') EXECUTE FUNCTION horsies_test_record_drop();",
        url = sql_literal(database.database.url()),
    );
    database.execute(&recorder).await;

    database
        .apply_after_baseline(&step_chain(STEP_SCRIPT))
        .await
        .expect("apply migration 1001");

    let seen: Vec<String> = database
        .client()
        .query("SELECT definition FROM horsies_test_seen_at_drop", &[])
        .await
        .expect("read the recorded forms")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert!(!seen.is_empty(), "the step dropped no index");
    for definition in &seen {
        assert!(definition.contains(STEP_EXACT_KEY), "{seen:?}");
    }
    let after = database.relation_oid("horsies_test_step_idx").await;
    assert!(after.is_some());
    assert_ne!(after, before);
    assert_eq!(
        database.relation_oid("horsies_test_step_idx_build").await,
        None
    );
    assert_eq!(
        database.relation_oid("horsies_test_step_idx_claim").await,
        None
    );
    database.drop().await;
}

/// `text` as an SQL string literal.
fn sql_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// Python `TestRetiredClaimIndexes::test_a_failed_activation_keeps_the_retired_claim_indexes`:
/// a migration whose transaction fails keeps the indexes that it retires,
/// and no bookkeeping row is written; the next apply drops them after its
/// row commits.
#[tokio::test]
async fn a_failed_migration_keeps_the_indexes_that_it_retires() {
    let database = MigrationTestDatabase::create().await;
    database.install_baseline_only(ClientFamily::Rust).await;
    database
        .execute("CREATE INDEX horsies_test_retired_idx ON horsies_tasks (enqueued_at)")
        .await;

    let failed = database
        .apply_after_baseline(&step_chain(FAILING_STEP_SCRIPT))
        .await;

    assert!(
        matches!(failed, Err(SchemaInstallError::InMigration { .. })),
        "{failed:?}"
    );
    assert!(database
        .relation_oid("horsies_test_retired_idx")
        .await
        .is_some());
    assert_eq!(bookkeeping_rows(&database).await.len(), 1);

    database
        .apply_after_baseline(&step_chain(STEP_SCRIPT))
        .await
        .expect("apply migration 1001");

    assert_eq!(
        database.relation_oid("horsies_test_retired_idx").await,
        None
    );
    assert_eq!(
        database
            .relation_oid("horsies_test_retired_idx_claim")
            .await,
        None
    );
    assert_eq!(bookkeeping_rows(&database).await.len(), 2);
    database.drop().await;
}

/// A relation other than an index of the table holds the name of an exact
/// index: the migration is refused, and nothing of it is written.
#[tokio::test]
async fn an_index_name_held_by_another_relation_refuses_the_migration() {
    let database = MigrationTestDatabase::create().await;
    database.install_baseline_only(ClientFamily::Rust).await;
    database
        .execute("CREATE TABLE horsies_test_step_idx (id integer)")
        .await;

    let refused = database
        .apply_after_baseline(&step_chain(STEP_SCRIPT))
        .await;

    assert!(
        matches!(
            refused,
            Err(SchemaInstallError::Refused(
                SchemaRefusal::IndexNameHeldElsewhere {
                    version: 1001,
                    index: "horsies_test_step_idx",
                    table: "horsies_tasks",
                }
            ))
        ),
        "{refused:?}"
    );
    assert_eq!(bookkeeping_rows(&database).await.len(), 1);
    database.drop().await;
}

// ---- Migration 1001: the lifecycle record ----

/// The folder of the SQL files of the migrations after the baseline.
fn later_migration_folder() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations")
}

/// The list of later migrations holds every SQL file of `core/migrations/`,
/// in name order, each with the text on disk and a name that starts with its
/// version. A file added to the folder without a line in
/// `LATER_MIGRATION_FILES` fails here.
#[test]
fn later_migration_list_is_the_whole_folder() {
    let mut folder: Vec<String> = std::fs::read_dir(later_migration_folder())
        .expect("read the migrations folder")
        .map(|entry| {
            entry
                .expect("migrations folder entry")
                .file_name()
                .into_string()
                .expect("UTF-8 file name")
        })
        .filter(|name| name.ends_with(".sql"))
        .collect();
    folder.sort();
    let names: Vec<&str> = LATER_MIGRATION_FILES
        .iter()
        .map(|(_, name, _)| *name)
        .collect();
    assert_eq!(names, folder);
    for (version, name, text) in LATER_MIGRATION_FILES {
        let path = later_migration_folder().join(name);
        let on_disk = std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
        assert_eq!(text, on_disk, "{name}");
        assert!(name.starts_with(&format!("{version}_")), "{name}");
    }
}

/// Migration 1001 is the second link of the chain: it publishes no reader,
/// declares no index step, and its checksum is SHA-384 of its file.
/// Its text names no schema and holds no transaction control,
/// as the baseline's. The file list of the harnesses is the baseline files at
/// version 1000, then this file.
#[test]
fn the_lifecycle_record_is_the_second_migration_of_the_chain() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[0];
    let migration = &chain[1];
    assert_eq!(version, LIFECYCLE_RECORD_MIGRATION_VERSION);
    assert_eq!(migration.version, 1001);
    assert_eq!(migration.description, "lifecycle record");
    assert!(migration.admitted_families.is_empty());
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for line in text.lines() {
        let statement = line.trim().to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {line}"
        );
    }
    let files = migration_sql_file_texts();
    for ((file_version, file_name, file_text), (baseline_name, baseline_text)) in
        files.iter().zip(BASELINE_SQL_FILE_TEXTS)
    {
        assert_eq!(*file_version, BASELINE_MIGRATION_VERSION);
        assert_eq!(file_name, baseline_name);
        assert_eq!(file_text, baseline_text);
    }
    assert_eq!(
        files.get(BASELINE_SQL_FILE_TEXTS.len()),
        Some(&(version, name, text))
    );
}

/// Migration 1002 is the third link of the chain: it publishes no reader,
/// declares no index step, and its checksum is SHA-384 of its file.
/// Its text names no schema and holds no transaction control.
/// The file list of the harnesses holds this file after the file of 1001.
#[test]
fn the_start_command_fingerprint_is_the_third_migration_of_the_chain() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[1];
    let migration = &chain[2];
    assert_eq!(version, START_COMMAND_FINGERPRINT_MIGRATION_VERSION);
    assert_eq!(migration.version, 1002);
    assert_eq!(migration.description, "workflow start command fingerprint");
    assert!(migration.admitted_families.is_empty());
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for line in text.lines() {
        let statement = line.trim().to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {line}"
        );
    }
    let files = migration_sql_file_texts();
    assert_eq!(
        files.get(BASELINE_SQL_FILE_TEXTS.len() + 1),
        Some(&(version, name, text))
    );
}

/// Migration 1003 is the fourth link of the chain: it publishes no reader,
/// declares no index step, and its checksum is SHA-384 of its file.
/// Its text names no schema and holds no transaction control.
/// The file list of the harnesses holds this file after the file of 1002.
#[test]
fn the_attempt_cancelled_is_the_fourth_migration_of_the_chain() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[2];
    let migration = &chain[3];
    assert_eq!(version, ATTEMPT_CANCELLED_MIGRATION_VERSION);
    assert_eq!(migration.version, 1003);
    assert_eq!(migration.description, "attempt cancelled");
    assert!(migration.admitted_families.is_empty());
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for line in text.lines() {
        let statement = line.trim().to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {line}"
        );
    }
    let files = migration_sql_file_texts();
    assert_eq!(
        files.get(BASELINE_SQL_FILE_TEXTS.len() + 2),
        Some(&(version, name, text))
    );
}

/// Migration 1004 is the fifth link of the chain: it publishes no reader,
/// declares no index step, and its checksum is SHA-384 of its file.
/// Its text names no schema and holds no transaction control.
/// The file list of the harnesses holds this file after the file of 1003.
#[test]
fn the_worker_profile_name_is_the_fifth_migration_of_the_chain() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[3];
    let migration = &chain[4];
    assert_eq!(version, WORKER_PROFILE_NAME_MIGRATION_VERSION);
    assert_eq!(migration.version, 1004);
    assert_eq!(migration.description, "worker profile name");
    assert!(migration.admitted_families.is_empty());
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for line in text.lines() {
        let statement = line.trim().to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {line}"
        );
    }
    let files = migration_sql_file_texts();
    assert_eq!(
        files.get(BASELINE_SQL_FILE_TEXTS.len() + 3),
        Some(&(version, name, text))
    );
}

/// The position of migration 1005 in the embedded chain: the number of
/// migrations that a database before it holds.
fn claim_generation_by_status_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == CLAIM_GENERATION_BY_STATUS_MIGRATION_VERSION)
        .expect("migration 1005 is a link of the chain")
}

/// Migration 1005 is the sixth link of the chain: it publishes no reader,
/// declares no index step, and its checksum is SHA-384 of its file.
/// Its text names no schema and holds no transaction control.
/// The file list of the harnesses holds this file after the file of 1004,
/// and migration 1006 follows it.
#[test]
fn the_claim_generation_by_status_is_the_sixth_migration_of_the_chain() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[4];
    let migration = &chain[5];
    assert_eq!(claim_generation_by_status_position(), 5);
    assert_eq!(
        typescript_client_family_position(),
        claim_generation_by_status_position() + 1
    );
    assert_eq!(version, CLAIM_GENERATION_BY_STATUS_MIGRATION_VERSION);
    assert_eq!(migration.version, 1005);
    assert_eq!(migration.description, "claim generation by status");
    assert!(migration.admitted_families.is_empty());
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for line in text.lines() {
        let statement = line.trim().to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {line}"
        );
    }
    let files = migration_sql_file_texts();
    assert_eq!(
        files.get(BASELINE_SQL_FILE_TEXTS.len() + 4),
        Some(&(version, name, text))
    );
}

/// The position of migration 1006 in the embedded chain: the number of
/// migrations that a database before it holds.
fn typescript_client_family_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == TYPESCRIPT_CLIENT_FAMILY_MIGRATION_VERSION)
        .expect("migration 1006 is a link of the chain")
}

/// Migration 1006 is the seventh link of the chain: it publishes no reader,
/// declares no index step, and its checksum is SHA-384 of its file.
/// Its text names no schema and holds no transaction control.
/// The file list of the harnesses holds this file after the file of 1005,
/// and migration 1007 follows it. It admits `TYPESCRIPT`: in the install of
/// a TypeScript client its transaction writes the row `TYPESCRIPT`, after its
/// text; in the install of a Python or a Rust client it writes no family row.
#[test]
fn the_typescript_client_family_is_the_seventh_migration_of_the_chain() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[5];
    let migration = &chain[6];
    let position = typescript_client_family_position();
    assert_eq!(position, 6);
    assert_eq!(sub_workflow_failed_code_position(), position + 1);
    assert_eq!(version, TYPESCRIPT_CLIENT_FAMILY_MIGRATION_VERSION);
    assert_eq!(migration.version, 1006);
    assert_eq!(migration.description, "typescript client family");
    assert_eq!(
        migration.admitted_families,
        [ClientFamily::TypeScript].as_slice()
    );
    assert_eq!(
        family_row_at(chain, position, ClientFamily::TypeScript),
        FamilyRow::Written(ClientFamily::TypeScript)
    );
    for own in [ClientFamily::Python, ClientFamily::Rust] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for line in text.lines() {
        let statement = line.trim().to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {line}"
        );
    }
    let files = migration_sql_file_texts();
    assert_eq!(
        files.get(BASELINE_SQL_FILE_TEXTS.len() + 5),
        Some(&(version, name, text))
    );
}

/// The position of migration 1007 in the embedded chain: the number of
/// migrations that a database before it holds.
fn sub_workflow_failed_code_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == SUB_WORKFLOW_FAILED_CODE_MIGRATION_VERSION)
        .expect("migration 1007 is a link of the chain")
}

/// Migration 1007 is the eighth link of the chain: it publishes no reader,
/// declares no index step, admits no family, and its checksum is SHA-384 of
/// its file. Its text names no schema, holds no transaction control, and
/// writes the code text `SUB_WORKFLOW_FAILED` and not the text before it.
/// The file list of the harnesses holds this file after the file of 1006,
/// and migration 1008 follows it.
#[test]
fn the_sub_workflow_failed_code_is_the_eighth_migration_of_the_chain() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[6];
    let position = sub_workflow_failed_code_position();
    let migration = &chain[position];
    assert_eq!(position, 7);
    assert_eq!(
        retry_policy_keys_and_custom_category_position(),
        position + 1
    );
    assert_eq!(version, SUB_WORKFLOW_FAILED_CODE_MIGRATION_VERSION);
    assert_eq!(migration.version, 1007);
    assert_eq!(migration.description, "sub-workflow failed code");
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(text.contains("'SUB_WORKFLOW_FAILED'"));
    assert!(!text.contains("'SUBWORKFLOW_FAILED'"));
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for line in text.lines() {
        let statement = line.trim().to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {line}"
        );
    }
    let files = migration_sql_file_texts();
    assert_eq!(
        files.get(BASELINE_SQL_FILE_TEXTS.len() + 6),
        Some(&(version, name, text))
    );
}

/// A build whose chain ends before migration 1007 meets a database that
/// applied migration 1007: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_sub_workflow_failed_code_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = sub_workflow_failed_code_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: SUB_WORKFLOW_FAILED_CODE_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// The position of migration 1008 in the embedded chain: the number of
/// migrations that a database before it holds.
fn retry_policy_keys_and_custom_category_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| {
            migration.version == RETRY_POLICY_KEYS_AND_CUSTOM_CATEGORY_MIGRATION_VERSION
        })
        .expect("migration 1008 is a link of the chain")
}

/// Migration 1008 is the ninth link of the chain: it publishes no reader,
/// declares no index step, admits no client family, and its checksum is
/// SHA-384 of its file. Its text names no schema, holds no transaction
/// control and drops nothing: it replaces nine functions in place. The file
/// list of the harnesses holds this file after the file of 1007, and migration
/// 1009 follows it.
#[test]
fn the_retry_policy_keys_and_custom_category_is_the_ninth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[7];
    let position = retry_policy_keys_and_custom_category_position();
    let migration = &chain[position];
    assert_eq!(position, 8);
    assert_eq!(outputless_plain_result_position(), position + 1);
    assert_eq!(
        version,
        RETRY_POLICY_KEYS_AND_CUSTOM_CATEGORY_MIGRATION_VERSION
    );
    assert_eq!(migration.version, 1008);
    assert_eq!(
        migration.description,
        "retry policy keys and custom category"
    );
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for line in text
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
    {
        let statement = line.trim().to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {line}"
        );
        assert!(
            !statement.starts_with("DROP ") && !statement.starts_with("ALTER "),
            "the migration changes more than functions: {line}"
        );
    }
    assert_eq!(text.matches("\nCREATE OR REPLACE FUNCTION ").count(), 9);
    let files = migration_sql_file_texts();
    assert_eq!(
        files.get(BASELINE_SQL_FILE_TEXTS.len() + 7),
        Some(&(version, name, text))
    );
}

/// A build whose chain ends before migration 1008 meets a database that
/// applied migration 1008: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_retry_policy_keys_classifies_them_above_the_chain() {
    let chain = embedded_migrations();
    let position = retry_policy_keys_and_custom_category_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: RETRY_POLICY_KEYS_AND_CUSTOM_CATEGORY_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// The position of migration 1009 in the embedded chain: the number of
/// migrations that a database before it holds.
fn outputless_plain_result_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION)
        .expect("migration 1009 is a link of the chain")
}

/// Migration 1009 is the tenth link of the chain: it publishes no reader,
/// declares no index step, admits no client family, and its checksum is
/// SHA-384 of its file. Its text names no schema, holds no transaction
/// control, replaces four functions in place and drops one function: the
/// reader of the outputless envelope. The file list of the harnesses holds
/// this file after the file of 1008, and migration 1010 follows it.
#[test]
fn the_outputless_plain_result_is_the_tenth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[8];
    let position = outputless_plain_result_position();
    let migration = &chain[position];
    assert_eq!(position, 9);
    assert_eq!(
        terminalization_miss_claim_generation_position(),
        position + 1
    );
    assert_eq!(version, OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION);
    assert_eq!(migration.version, 1009);
    assert_eq!(migration.description, "outputless plain result");
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let statements: Vec<String> = text
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .map(|line| line.trim().to_uppercase())
        .collect();
    for statement in &statements {
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {statement}"
        );
        assert!(
            !statement.starts_with("ALTER "),
            "the migration alters more than functions: {statement}"
        );
    }
    let drops: Vec<&String> = statements
        .iter()
        .filter(|statement| statement.starts_with("DROP "))
        .collect();
    assert_eq!(
        drops,
        ["DROP FUNCTION HORSIES_WORKFLOW_OUTPUTLESS_RESULT(UUID);"]
    );
    assert_eq!(text.matches("\nCREATE OR REPLACE FUNCTION ").count(), 4);
    let files = migration_sql_file_texts();
    assert_eq!(
        files.get(BASELINE_SQL_FILE_TEXTS.len() + 8),
        Some(&(version, name, text))
    );
}

/// A build whose chain ends before migration 1009 meets a database that
/// applied migration 1009: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_outputless_plain_result_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = outputless_plain_result_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// The position of migration 1010 in the embedded chain: the number of
/// migrations that a database before it holds.
fn terminalization_miss_claim_generation_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| {
            migration.version == TERMINALIZATION_MISS_CLAIM_GENERATION_MIGRATION_VERSION
        })
        .expect("migration 1010 is a link of the chain")
}

/// Migration 1010 is the eleventh link of the chain: it publishes no reader,
/// declares no index step, admits no client family, and its checksum is
/// SHA-384 of its file. Its text names no schema, holds no transaction
/// control, drops nothing and alters no table: it replaces one function in
/// place, `horsies_terminalization_miss`. The file list of the harnesses
/// holds this file after the file of 1009, and migration 1011 follows it.
#[test]
fn the_terminalization_miss_claim_generation_is_the_eleventh_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[9];
    let position = terminalization_miss_claim_generation_position();
    let migration = &chain[position];
    assert_eq!(position, 10);
    assert_eq!(run_claim_states_position(), position + 1);
    assert_eq!(
        version,
        TERMINALIZATION_MISS_CLAIM_GENERATION_MIGRATION_VERSION
    );
    assert_eq!(migration.version, 1010);
    assert_eq!(
        migration.description,
        "terminalization miss claim generation"
    );
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let statements: Vec<String> = text
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .map(|line| line.trim().to_uppercase())
        .collect();
    for statement in &statements {
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {statement}"
        );
        assert!(
            !statement.starts_with("ALTER ") && !statement.starts_with("DROP "),
            "the migration does more than replace a function: {statement}"
        );
    }
    assert_eq!(text.matches("\nCREATE OR REPLACE FUNCTION ").count(), 1);
    assert_eq!(
        text.matches("\nCREATE OR REPLACE FUNCTION horsies_terminalization_miss(")
            .count(),
        1
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files.get(BASELINE_SQL_FILE_TEXTS.len() + 9),
        Some(&(version, name, text))
    );
}

/// A build whose chain ends before migration 1010 meets a database that
/// applied migration 1010: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_terminalization_miss_claim_generation_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = terminalization_miss_claim_generation_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: TERMINALIZATION_MISS_CLAIM_GENERATION_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// The position of migration 1011 in the embedded chain: the number of
/// migrations that a database before it holds.
fn run_claim_states_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == RUN_CLAIM_STATES_MIGRATION_VERSION)
        .expect("migration 1011 is a link of the chain")
}

/// Migration 1011 is the twelfth link of the chain: it publishes no reader,
/// declares no index step, admits no client family, and its checksum is
/// SHA-384 of its file. Its text names no schema, holds no transaction
/// control, drops nothing, alters nothing and replaces nothing: it creates
/// one function, `horsies_run_claim_states`. The file list of the harnesses
/// holds this file after the file of 1010, and migration 1012 follows it.
#[test]
fn the_run_claim_states_is_the_twelfth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[10];
    let position = run_claim_states_position();
    let migration = &chain[position];
    assert_eq!(position, 11);
    assert_eq!(release_line_position(), position + 1);
    assert_eq!(version, RUN_CLAIM_STATES_MIGRATION_VERSION);
    assert_eq!(migration.version, 1011);
    assert_eq!(migration.description, "run claim states");
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let statements: Vec<String> = text
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .map(|line| line.trim().to_uppercase())
        .collect();
    for statement in &statements {
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {statement}"
        );
        assert!(
            !statement.starts_with("ALTER ") && !statement.starts_with("DROP "),
            "the migration does more than add a function: {statement}"
        );
    }
    assert_eq!(text.matches("\nCREATE OR REPLACE FUNCTION ").count(), 0);
    assert_eq!(text.matches("\nCREATE FUNCTION ").count(), 1);
    assert_eq!(
        text.matches("\nCREATE FUNCTION horsies_run_claim_states(")
            .count(),
        1
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files.get(BASELINE_SQL_FILE_TEXTS.len() + 10),
        Some(&(version, name, text))
    );
}

/// A build whose chain ends before migration 1011 meets a database that
/// applied migration 1011: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_run_claim_states_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = run_claim_states_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: RUN_CLAIM_STATES_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// The position of migration 1012 in the embedded chain: the number of
/// migrations that a database before it holds.
fn release_line_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == RELEASE_LINE_MIGRATION_VERSION)
        .expect("migration 1012 is a link of the chain")
}

/// The functions that migration 1012 creates: the functions of the release
/// line, and the nine functions whose signature it changes after it dropped
/// their earlier form.
const RELEASE_LINE_CREATED_FUNCTIONS: [&str; 25] = [
    "horsies_release_line_advance_key",
    "horsies_release_line_fence_answer",
    "horsies_release_line_fence_stage",
    "horsies_release_line_fence_admitting",
    "horsies_release_line_fence_migrating",
    "horsies_release_line_fence",
    "horsies_release_line_admit_write",
    "horsies_release_line_state",
    "horsies_release_line_stage",
    "horsies_settle_first_line",
    "horsies_request_line_advance",
    "horsies_begin_line_migration",
    "horsies_settle_line_advance",
    "horsies_withdraw_line_advance",
    "horsies_take_worker_liveness",
    "horsies_end_worker_liveness",
    "horsies_live_workers_below_line",
    "horsies_unheld_worker_owners",
    "horsies_enqueue_task",
    "horsies_fire_schedule",
    "horsies_workflow_start",
    "horsies_cancel_task",
    "horsies_workflow_pause",
    "horsies_workflow_resume",
    "horsies_workflow_cancel",
];

/// The functions whose earlier form migration 1012 drops.
const RELEASE_LINE_DROPPED_FUNCTIONS: [&str; 9] = [
    "horsies_take_worker_liveness",
    "horsies_unheld_worker_owners",
    "horsies_enqueue_task",
    "horsies_fire_schedule",
    "horsies_workflow_start",
    "horsies_cancel_task",
    "horsies_workflow_pause",
    "horsies_workflow_resume",
    "horsies_workflow_cancel",
];

/// Migration 1012 is the thirteenth link of the chain: it publishes no reader,
/// declares no index step, admits no client family, and its checksum is
/// SHA-384 of its file. Its text names no schema and holds no transaction
/// control. It creates one table (`horsies_release_line`) and writes no row
/// (the install writes it: `line_settle_at`), alters only
/// `horsies_worker_liveness`, drops the earlier form of each function whose
/// signature it changes, and replaces no function in place at the top level
/// (the first settle and the two transitions replace the answer function of
/// the fence at run time). The file list of the harnesses holds this file
/// after the file of 1011, and migration 1013 follows it.
#[test]
fn the_release_line_is_the_thirteenth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[11];
    let position = release_line_position();
    let migration = &chain[position];
    assert_eq!(position, 12);
    assert_eq!(installation_position(), position + 1);
    assert_eq!(version, RELEASE_LINE_MIGRATION_VERSION);
    assert_eq!(migration.version, 1012);
    assert_eq!(migration.description, "release line");
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let statements: Vec<String> = text
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .map(|line| line.trim().to_uppercase())
        .collect();
    for statement in &statements {
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {statement}"
        );
        assert!(
            !statement.starts_with("ALTER ")
                || statement.starts_with("ALTER TABLE HORSIES_WORKER_LIVENESS"),
            "the migration alters more than horsies_worker_liveness: {statement}"
        );
    }
    assert_eq!(text.matches("\nCREATE OR REPLACE FUNCTION ").count(), 0);
    assert_eq!(
        text.matches("\nCREATE FUNCTION ").count(),
        RELEASE_LINE_CREATED_FUNCTIONS.len()
    );
    for function in RELEASE_LINE_CREATED_FUNCTIONS {
        assert_eq!(
            text.matches(&format!("\nCREATE FUNCTION {function}("))
                .count(),
            1,
            "{function}"
        );
    }
    assert_eq!(
        text.matches("\nDROP FUNCTION ").count(),
        RELEASE_LINE_DROPPED_FUNCTIONS.len()
    );
    for function in RELEASE_LINE_DROPPED_FUNCTIONS {
        assert_eq!(
            text.matches(&format!("\nDROP FUNCTION {function}("))
                .count(),
            1,
            "{function}"
        );
    }
    assert_eq!(text.matches("\nCREATE TABLE ").count(), 1);
    assert_eq!(
        text.matches("\nCREATE TABLE horsies_release_line (")
            .count(),
        1
    );
    assert_eq!(text.matches("\nINSERT INTO ").count(), 0);
    let files = migration_sql_file_texts();
    assert_eq!(
        files.get(BASELINE_SQL_FILE_TEXTS.len() + 11),
        Some(&(version, name, text))
    );
}

/// The transaction of the last migration of the chain writes the first
/// release line row, and only when migration 1012 is at or before it: every
/// chain that the install applies, cut at each length.
#[test]
fn only_the_last_migration_of_a_chain_from_1012_on_settles_the_line() {
    let chain = embedded_migrations();
    let creating = release_line_position();
    let own = crate::broker::release_line::RELEASE_LINE;
    for end in 1..=chain.len() {
        let written: Vec<usize> = (0..end)
            .filter(|position| {
                line_settle_at(&chain[..end], *position, ChainSettle::FirstLine(own))
                    == LineSettle::FirstLine(own)
            })
            .collect();
        let expected: Vec<usize> = match end > creating {
            true => vec![end - 1],
            false => vec![],
        };
        assert_eq!(written, expected, "a chain of {end}");
    }
}

// ---- The transactions of an apply ----

/// One transaction for each position from `from` up to `to` (not included).
fn one_transaction_each(from: usize, to: usize) -> Vec<std::ops::Range<usize>> {
    (from..to).map(|position| position..position + 1).collect()
}

/// A first install (an apply from position 0, migration 1000) runs
/// migrations 1000 through 1012 in its first transaction, and each later
/// migration in a transaction of its own.
#[test]
fn a_first_install_runs_migrations_1000_through_1012_in_one_transaction() {
    let chain = embedded_migrations();
    let end = release_line_position() + 1;
    assert_eq!(chain[0].version, BASELINE_MIGRATION_VERSION);
    assert_eq!(chain[end - 1].version, RELEASE_LINE_MIGRATION_VERSION);
    assert_eq!(
        first_transaction(chain, 0),
        FirstTransaction::ThroughReleaseLine { end }
    );

    let expected: Vec<std::ops::Range<usize>> = std::iter::once(0..end)
        .chain(one_transaction_each(end, chain.len()))
        .collect();
    assert_eq!(chain_transactions(chain, 0), expected);
}

/// An apply that starts after migration 1000 (the database holds the
/// bookkeeping table) runs each migration in a transaction of its own, from
/// every start; from the end of the chain it runs none.
#[test]
fn an_apply_after_migration_1000_runs_each_migration_in_its_own_transaction() {
    let chain = embedded_migrations();
    for first in 1..=chain.len() {
        assert_eq!(
            first_transaction(chain, first),
            FirstTransaction::OneMigration,
            "from {first}"
        );
        assert_eq!(
            chain_transactions(chain, first),
            one_transaction_each(first, chain.len()),
            "from {first}"
        );
    }
}

/// The chain of a build before the release line ends before migration
/// 1012: it runs each migration in a transaction of its own, also from
/// migration 1000.
#[test]
fn a_chain_before_the_release_line_runs_each_migration_in_its_own_transaction() {
    let chain = &embedded_migrations()[..release_line_position()];
    assert_eq!(first_transaction(chain, 0), FirstTransaction::OneMigration);
    assert_eq!(
        chain_transactions(chain, 0),
        one_transaction_each(0, chain.len())
    );
}

/// A migration of the first transaction of a first install that declares
/// index steps stops the apply before any statement: its index steps run
/// outside a transaction. The embedded chain holds none (a compile-time
/// assertion).
#[test]
#[should_panic(expected = "declares index steps")]
fn an_index_step_in_the_first_transaction_of_a_first_install_panics() {
    let mut chain = step_chain(STEP_SCRIPT);
    chain.push(EmbeddedMigration {
        version: RELEASE_LINE_MIGRATION_VERSION,
        description: "release line",
        script: SqlScript::new("test_release_line", "SELECT 1"),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
        checksum: [2; CHECKSUM_BYTES],
    });
    let _transactions = chain_transactions(&chain, 0);
}

/// The stored release line: state and settled line.
async fn stored_release_line(database: &MigrationTestDatabase) -> (String, i32) {
    let row = database
        .client()
        .query_one(
            "SELECT state, settled_line FROM horsies_release_line_state()",
            &[],
        )
        .await
        .expect("read the stored release line");
    (row.get(0), row.get(1))
}

/// A fresh install, and the install of `horsies upgrade` over a database
/// before migration 1012, settle the line of this build: the database admits
/// the writes of this build, whatever line the committed contract file
/// holds.
#[tokio::test]
async fn an_install_that_creates_the_line_table_settles_the_line_of_this_build() {
    let own = crate::broker::release_line::RELEASE_LINE;
    let fresh = MigrationTestDatabase::create().await;
    fresh
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("a fresh install");
    let before_1012 = MigrationTestDatabase::create().await;
    before_1012
        .install_first_migrations(ClientFamily::Rust, release_line_position())
        .await;
    before_1012
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migration 1012");

    for database in [&fresh, &before_1012] {
        assert_eq!(
            stored_release_line(database).await,
            ("SETTLED".to_owned(), own.as_sql())
        );
        let admitted: String = database
            .client()
            .query_one("SELECT horsies_release_line_fence($1)", &[&own.as_sql()])
            .await
            .expect("call the fence")
            .get(0);
        assert_eq!(admitted, "ADMITTED");
    }
    fresh.drop().await;
    before_1012.drop().await;
}

/// A build whose chain ends before migration 1012 meets a database that
/// applied migration 1012: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_release_line_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = release_line_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: RELEASE_LINE_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

// ---- The release line read of an installing broker ----

/// The longest a test waits for an install that must end without a lock
/// wait: far below [`INSTALL_LOCK_WAIT`].
const LINE_REFUSAL_WAIT: Duration = Duration::from_secs(20);

/// A database at the chain through migration 1012 whose line table holds
/// no row: an install that stopped after migration 1012. A later install
/// settles its own line there.
async fn database_with_no_settled_line() -> MigrationTestDatabase {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(ClientFamily::Rust, release_line_position() + 1)
        .await;
    database.execute("DELETE FROM horsies_release_line").await;
    database
}

/// Settles `line` as the first line of `database` on `session`, as the last
/// migration of another installer does.
async fn settle_first_line_on(session: &Client, line: i32) {
    let outcome: String = session
        .query_one("SELECT horsies_settle_first_line($1)", &[&line])
        .await
        .expect("settle the first line")
        .get(0);
    assert_eq!(outcome, "SETTLED");
}

/// The backend id of `session`.
async fn backend_of(session: &Client) -> i32 {
    session
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("read the backend id")
        .get(0)
}

/// Waits until a session of `database` other than this test's own and
/// `holder` last ran the try of the install lock: an installer that passed
/// its release line check before the lock and now polls for the lock.
async fn wait_for_an_installer_at_the_lock(database: &MigrationTestDatabase, holder: i32) {
    let until = tokio::time::Instant::now() + LINE_REFUSAL_WAIT;
    loop {
        let waiting: i64 = database
            .client()
            .query_one(
                "SELECT count(*) FROM pg_stat_activity
                 WHERE datname = current_database()
                   AND pid <> pg_backend_pid()
                   AND pid <> $1
                   AND query = $2",
                &[&holder, &TRY_INSTALL_LOCK.sql()],
            )
            .await
            .expect("read the sessions")
            .get(0);
        if waiting > 0 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "no installer reached the install lock"
        );
        sleep(Duration::from_millis(25)).await;
    }
}

/// Two installers. One of an older line holds the install lock. The broker
/// of this build reads the line before the lock (no line settled: it may
/// install), then waits for the lock. The other installer settles its own
/// line and releases the lock. The broker reads the line again under the
/// lock, before any migration, and is refused as not yet advanced: the
/// version table and the stored line are unchanged.
#[tokio::test]
async fn an_install_that_waited_for_the_lock_is_refused_by_the_line_another_installer_settled() {
    let database = database_with_no_settled_line().await;
    let rows_before = bookkeeping_rows(&database).await;
    let older = RELEASE_LINE.as_sql() - 1;
    let older_line = ReleaseLine::from_stored(older).expect("this build's line is above 1");
    let other_installer = database.hold_lock(install_lock_key()).await;
    let other_backend = backend_of(&other_installer).await;
    let broker = crate::broker::PostgresBroker::from_test_url(database.url(), ClientFamily::Rust);
    let installing = tokio::spawn(async move { broker.migrate().await });

    wait_for_an_installer_at_the_lock(&database, other_backend).await;
    settle_first_line_on(&other_installer, older).await;
    let _released = other_installer
        .execute("SELECT pg_advisory_unlock($1)", &[&install_lock_key()])
        .await
        .expect("release the install lock");
    let installed = tokio::time::timeout(LINE_REFUSAL_WAIT, installing)
        .await
        .expect("the install ends once the lock is free")
        .expect("the install task joins");

    match installed {
        Err(BrokerError::ReleaseLine(ReleaseLineRefusal::NotYetAdvanced {
            stored,
            own_line: own,
        })) => {
            assert_eq!(
                stored,
                crate::broker::release_line::StoredLine::Stage(LineStage::Settled {
                    line: older_line,
                })
            );
            assert_eq!(own, RELEASE_LINE);
        }
        other => panic!("expected the refusal of the line read under the lock, got {other:?}"),
    }
    assert_eq!(bookkeeping_rows(&database).await, rows_before);
    assert_eq!(
        stored_release_line(&database).await,
        ("SETTLED".to_owned(), older)
    );
    drop(other_installer);
    database.drop().await;
}

/// The broker of this build reads the line before the install lock and
/// before any migration: a database settled at a newer line refuses it at
/// once, while another installer holds the install lock, and nothing
/// changes.
#[tokio::test]
async fn an_installing_broker_is_refused_before_the_install_lock_and_any_migration() {
    let database = database_with_no_settled_line().await;
    let newer = RELEASE_LINE.as_sql() + 1;
    settle_first_line_on(database.client(), newer).await;
    let rows_before = bookkeeping_rows(&database).await;
    let _other_installer = database.hold_lock(install_lock_key()).await;
    let broker = crate::broker::PostgresBroker::from_test_url(database.url(), ClientFamily::Rust);

    let installed = tokio::time::timeout(LINE_REFUSAL_WAIT, broker.ensure_schema_initialized())
        .await
        .expect("the refusal does not wait for the install lock");

    match installed {
        Err(error @ BrokerError::ReleaseLine(ReleaseLineRefusal::Newer { own_line: own, .. })) => {
            assert_eq!(own, RELEASE_LINE);
            assert!(!error.is_retryable());
        }
        other => panic!("expected the refusal of a newer line, got {other:?}"),
    }
    assert_eq!(bookkeeping_rows(&database).await, rows_before);
    assert_eq!(
        stored_release_line(&database).await,
        ("SETTLED".to_owned(), newer)
    );
    database.drop().await;
}

// ---- A first operation during the first install of a database ----

/// The pause between two reads of its gate by an install held at a
/// migration ([`hold_the_install_at`]).
const INSTALL_GATE_POLL: Duration = Duration::from_millis(10);

/// The longest an install held at a migration waits for its gate, then
/// fails that migration: twice the wait of the test for the second first
/// operation at the install lock, so the gate opens first in a run that
/// passes.
const INSTALL_GATE_WAIT: Duration = Duration::from_secs(40);

/// Holds the install of the migration at `position` of the embedded chain
/// at its first DDL command, through an event trigger, until the test opens
/// the gate ([`open_the_install_gate`]): the install keeps the install lock,
/// its transaction stays open, and the transactions before it stay
/// committed (a first install runs migrations 1000 through 1012 in its first
/// transaction). The trigger counts
/// its runs for that migration in the sequence `install_gate_reached`
/// (`nextval` is not transactional, so the test sees it at once), and reads
/// the gate table `install_gate` again every [`INSTALL_GATE_POLL`] (a
/// volatile function takes a new snapshot for each statement). After
/// [`INSTALL_GATE_WAIT`] it fails the migration with SQLSTATE P0001. The
/// objects are not `horsies_` tables, so the install does not classify them.
async fn hold_the_install_at(database: &MigrationTestDatabase, position: usize) {
    let first_line = embedded_migrations()[position]
        .script
        .sql()
        .lines()
        .next()
        .expect("the text of a migration has a first line");
    let first_line = format!("{SCHEMA_CHANGE_STATEMENT_TIMEOUT_SQL}\n{first_line}");
    let polls = INSTALL_GATE_WAIT.as_millis() / INSTALL_GATE_POLL.as_millis();
    database
        .execute(
            "CREATE TABLE install_gate (open boolean NOT NULL);
             INSERT INTO install_gate VALUES (false);
             CREATE SEQUENCE install_gate_reached;",
        )
        .await;
    database
        .execute(&format!(
            "CREATE FUNCTION install_gate_hold() RETURNS event_trigger
             LANGUAGE plpgsql AS $$
             BEGIN
                 IF NOT starts_with(current_query(), {first_line}) THEN
                     RETURN;
                 END IF;
                 PERFORM nextval('install_gate_reached');
                 FOR poll IN 1..{polls} LOOP
                     IF (SELECT open FROM install_gate) THEN
                         RETURN;
                     END IF;
                     PERFORM pg_sleep({poll_seconds});
                 END LOOP;
                 RAISE EXCEPTION 'the install gate stayed closed';
             END
             $$",
            first_line = sql_literal(&first_line),
            poll_seconds = INSTALL_GATE_POLL.as_secs_f64(),
        ))
        .await;
    database
        .execute(
            "CREATE EVENT TRIGGER install_gate_hold ON ddl_command_start
             EXECUTE FUNCTION install_gate_hold()",
        )
        .await;
}

/// Waits until the install reached the gate of [`hold_the_install_at`].
async fn wait_until_the_install_is_held(database: &MigrationTestDatabase) {
    let until = tokio::time::Instant::now() + LINE_REFUSAL_WAIT;
    loop {
        let reached: bool = database
            .client()
            .query_one("SELECT is_called FROM install_gate_reached", &[])
            .await
            .expect("read the gate sequence")
            .get(0);
        if reached {
            return;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "the install never reached its gate"
        );
        sleep(Duration::from_millis(25)).await;
    }
}

/// Opens the gate of [`hold_the_install_at`]: the held install continues.
async fn open_the_install_gate(database: &MigrationTestDatabase) {
    database
        .execute("UPDATE install_gate SET open = true")
        .await;
}

/// Waits until an idle session of `database` other than this test's own
/// last ran the try of the install lock in share mode, or the `ROLLBACK`
/// that ends a try that found an install: a release line check whose
/// reading before the lock did not decide, which now waits for the lock.
/// While the install is held, its own session is active in its migration,
/// and no other session of the test ends a transaction with `ROLLBACK`.
/// Panics with the outcome of `check` when it ends first.
async fn wait_for_a_reader_at_the_lock(
    database: &MigrationTestDatabase,
    check: &mut tokio::task::JoinHandle<Result<(), BrokerError>>,
) {
    let until = tokio::time::Instant::now() + LINE_REFUSAL_WAIT;
    loop {
        if check.is_finished() {
            let ended = check.await.expect("the first operation task joins");
            panic!("the first operation ended before it waited for the install lock: {ended:?}");
        }
        let waiting: i64 = database
            .client()
            .query_one(
                "SELECT count(*) FROM pg_stat_activity
                 WHERE datname = current_database()
                   AND pid <> pg_backend_pid()
                   AND state = 'idle'
                   AND query IN ($1, 'ROLLBACK')",
                &[&TRY_INSTALL_LOCK_SHARED_IN_TRANSACTION.sql()],
            )
            .await
            .expect("read the sessions")
            .get(0);
        if waiting > 0 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "no first operation reached the install lock in share mode"
        );
        sleep(Duration::from_millis(25)).await;
    }
}

/// Waits until an idle session of `database` other than this test's own
/// last ran the try of the install lock in exclusive mode: an installing
/// first operation whose read before the lock admitted it, which now waits
/// for the lock of the install that holds it. The held install's own session
/// is active in its migration. Panics with the outcome of `check` when it
/// ends first.
async fn wait_for_an_installing_operation_at_the_lock(
    database: &MigrationTestDatabase,
    check: &mut tokio::task::JoinHandle<Result<(), BrokerError>>,
) {
    let until = tokio::time::Instant::now() + LINE_REFUSAL_WAIT;
    loop {
        if check.is_finished() {
            let ended = check.await.expect("the first operation task joins");
            panic!("the first operation ended before it waited for the install lock: {ended:?}");
        }
        let waiting: i64 = database
            .client()
            .query_one(
                "SELECT count(*) FROM pg_stat_activity
                 WHERE datname = current_database()
                   AND pid <> pg_backend_pid()
                   AND state = 'idle'
                   AND query = $1",
                &[&TRY_INSTALL_LOCK.sql()],
            )
            .await
            .expect("read the sessions")
            .get(0);
        if waiting > 0 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "no installing first operation reached the install lock"
        );
        sleep(Duration::from_millis(25)).await;
    }
}

/// The schema mode of the second first operation of
/// [`a_first_operation_during_a_first_install_is_admitted`].
#[derive(Clone, Copy, Debug)]
enum SecondOperation {
    /// `MigrateAndValidate`.
    Installs,
    /// `ObserveOnly`.
    Observes,
}

/// Two first operations on an empty database. The first installs: it takes
/// the install lock, runs migrations 1000 to 1011 in its first transaction,
/// and is held at the first DDL command of migration 1012, before that
/// transaction commits, so no other session sees a horsies table. The second
/// starts then, in `second` mode, and its read before the install lock finds
/// no horsies schema. A process that does not install is refused by that
/// reading, which does not decide: it waits for the install lock in share
/// mode. An installing process is admitted by it, and its install waits for
/// the install lock in exclusive mode. The test checks that it waits, then
/// lets the first install end: the first install settles this build's line,
/// and the second reads the settled line under the lock and is admitted.
/// Neither is refused, and the database holds the whole chain at this
/// build's line.
async fn a_first_operation_during_a_first_install_is_admitted(second: SecondOperation) {
    let database = MigrationTestDatabase::create().await;
    hold_the_install_at(&database, release_line_position()).await;
    let first_broker =
        crate::broker::PostgresBroker::from_test_url(database.url(), ClientFamily::Rust);
    let first = tokio::spawn(async move { first_broker.ensure_schema_initialized().await });
    wait_until_the_install_is_held(&database).await;
    assert!(!relation_exists(&database, MIGRATIONS_TABLE).await);
    assert!(!relation_exists(&database, "horsies_release_line").await);

    let second_broker = match second {
        SecondOperation::Installs => {
            crate::broker::PostgresBroker::from_test_url(database.url(), ClientFamily::Rust)
        }
        SecondOperation::Observes => crate::broker::PostgresBroker::from_test_url_observe_only(
            database.url(),
            ClientFamily::Rust,
        ),
    };
    let mut second_check =
        tokio::spawn(async move { second_broker.ensure_schema_initialized().await });
    match second {
        SecondOperation::Installs => {
            wait_for_an_installing_operation_at_the_lock(&database, &mut second_check).await;
        }
        SecondOperation::Observes => {
            wait_for_a_reader_at_the_lock(&database, &mut second_check).await;
        }
    }
    open_the_install_gate(&database).await;

    let first_ended = tokio::time::timeout(INSTALL_GATE_WAIT, first)
        .await
        .expect("the first install ends once its gate is open")
        .expect("the first install task joins");
    let second_ended = tokio::time::timeout(INSTALL_GATE_WAIT, second_check)
        .await
        .expect("the second first operation ends once the install lock is free")
        .expect("the second first operation task joins");

    first_ended.unwrap_or_else(|error| panic!("the first install: {error}"));
    second_ended.unwrap_or_else(|error| panic!("{second:?}: {error}"));
    assert_eq!(
        stored_release_line(&database).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql())
    );
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    database.drop().await;
}

/// Runs [`read_line_under_install_lock`] with `lock` on the session-work
/// pool of a new core handle on `database`, and closes the handle.
async fn read_under_lock(
    database: &MigrationTestDatabase,
    lock: InstallLockPlan,
) -> Result<LineReading, LockedLineReadError> {
    let handle = core_handle(database.url());
    let open = handle
        .pools()
        .expect("the statement layer accepts the test URL");
    let read =
        read_line_under_install_lock(open.pools().session_work(), lock, StatementLog::Off).await;
    drop(open);
    let _closed = handle.close().await;
    read
}

/// While an installer holds the install lock, the read under the lock in
/// share mode tries until its wait bound and ends with `InstallLock`, with
/// that bound: it reads nothing.
#[tokio::test]
async fn a_read_under_the_install_lock_ends_at_its_wait_while_an_installer_holds_the_lock() {
    let database = MigrationTestDatabase::create().await;
    let lock = test_lock();
    let installer = database.hold_lock(lock.key).await;

    let read = read_under_lock(&database, lock).await;

    assert!(
        matches!(read, Err(LockedLineReadError::InstallLock { waited }) if waited == lock.wait),
        "{read:?}"
    );
    drop(installer);
    database.drop().await;
}

/// A reader that holds the install lock in share mode keeps an installer
/// out: the installer's take ends at its wait bound. After the reader's
/// transaction ends, the installer takes the lock.
#[tokio::test]
async fn a_reader_in_share_mode_keeps_an_installer_from_the_install_lock() {
    let database = MigrationTestDatabase::create().await;
    let lock = test_lock();
    let reader = database.hold_lock_shared_in_transaction(lock.key).await;
    let handle = core_handle(database.url());
    let open = handle
        .pools()
        .expect("the statement layer accepts the test URL");
    let pool = open.pools().session_work();

    match LockSession::acquire(pool, lock, StatementLog::Off).await {
        Err(SchemaInstallError::Lock(InstallLockFailure::WaitBoundReached { waited })) => {
            assert_eq!(waited, lock.wait);
        }
        Err(other) => panic!("expected the wait bound of the installer, got {other:?}"),
        Ok(_session) => panic!("the installer took the lock while a reader held it"),
    }
    reader
        .batch_execute("ROLLBACK")
        .await
        .expect("end the reader's transaction");
    let session = LockSession::acquire(pool, lock, StatementLog::Off)
        .await
        .unwrap_or_else(|error| panic!("the installer takes the free lock: {error}"));
    session
        .release(lock.key, StatementLog::Off)
        .await
        .expect("release the install lock");

    drop(open);
    let _closed = handle.close().await;
    drop(reader);
    database.drop().await;
}

/// Two readers hold the install lock in share mode at once: the read under
/// the lock reads while another reader holds it. The read frees the lock
/// when its transaction ends: an installer then takes it at once.
#[tokio::test]
async fn two_readers_hold_the_install_lock_at_once_and_a_read_leaves_it_free() {
    let database = MigrationTestDatabase::create().await;
    let lock = test_lock();
    let other_reader = database.hold_lock_shared_in_transaction(lock.key).await;

    let read = read_under_lock(&database, lock).await;

    assert!(matches!(read, Ok(LineReading::NoSchema)), "{read:?}");
    other_reader
        .batch_execute("ROLLBACK")
        .await
        .expect("end the other reader's transaction");
    let free: bool = other_reader
        .query_one("SELECT pg_try_advisory_lock($1)", &[&lock.key])
        .await
        .expect("try the lock in exclusive mode")
        .get(0);
    assert!(free, "the read left the install lock held");
    drop(other_reader);
    database.drop().await;
}

/// The number of pauses of each sequence of
/// [`the_pauses_of_a_read_under_the_install_lock_grow_within_their_bounds`]:
/// past the doubling of the ceiling up to the longest pause.
const PAUSES_CHECKED: usize = 16;

/// The first `count` pauses of [`SharedTryPauses`], each at `share`.
fn pauses_at(share: JitterShare, count: usize) -> Vec<Duration> {
    let mut pauses = SharedTryPauses::new();
    (0..count).map(|_pause| pauses.next(share)).collect()
}

/// The pauses between the tries of the install lock in share mode. At the
/// jitter share 0 each pause is its floor; at the whole share each is its
/// ceiling, which doubles from the shortest pause (25 ms) to the longest
/// (250 ms) and stays there. At every share the first pause is the
/// shortest, every pause is within the shortest and the longest, and no
/// pause is shorter than the one before it. A random share is never above
/// the whole span.
#[test]
fn the_pauses_of_a_read_under_the_install_lock_grow_within_their_bounds() {
    let millis = |values: [u64; 6]| values.map(Duration::from_millis).to_vec();
    assert_eq!(
        pauses_at(JitterShare(0), 6),
        millis([25, 25, 50, 100, 125, 125]),
    );
    assert_eq!(
        pauses_at(JitterShare(JitterShare::WHOLE), 6),
        millis([25, 50, 100, 200, 250, 250]),
    );
    for thousandths in [0, 1, 250, 500, 750, 999, JitterShare::WHOLE] {
        let pauses = pauses_at(JitterShare(thousandths), PAUSES_CHECKED);
        assert_eq!(pauses[0], SHARED_TRY_SHORTEST_PAUSE, "{thousandths}");
        assert!(
            pauses.iter().all(
                |pause| (SHARED_TRY_SHORTEST_PAUSE..=SHARED_TRY_LONGEST_PAUSE).contains(pause)
            ),
            "{thousandths}: {pauses:?}"
        );
        assert!(
            pauses.windows(2).all(|pair| pair[0] <= pair[1]),
            "{thousandths}: {pauses:?}"
        );
    }
    let mut random = RandomPauseJitter;
    for _draw in 0..PAUSES_CHECKED {
        let JitterShare(thousandths) = random.next_share();
        assert!(thousandths <= JitterShare::WHOLE, "{thousandths}");
    }
}

/// A jitter source with one share for every pause, which counts its draws.
struct CountedJitter {
    share: JitterShare,
    draws: u32,
}

impl PauseJitter for CountedJitter {
    fn next_share(&mut self) -> JitterShare {
        self.draws += 1;
        self.share
    }
}

/// The wait of [`a_read_under_the_install_lock_backs_off_between_its_tries`]:
/// long enough that the ceiling of the pauses reaches the longest pause.
const BACKOFF_TEST_WAIT: Duration = Duration::from_secs(1);

/// The number of pauses at `share` that a read whose tries take no time
/// makes in `wait`: pauses of [`SharedTryPauses`] until their sum reaches
/// `wait`, the last one cut to the time left.
fn pauses_within(wait: Duration, share: JitterShare) -> u32 {
    let mut pauses = SharedTryPauses::new();
    let mut paused = Duration::ZERO;
    let mut count = 0;
    while paused < wait {
        paused += pauses.next(share);
        count += 1;
    }
    count
}

/// While an installer holds the install lock, the read under the lock in
/// share mode pauses between its tries by [`SharedTryPauses`]: it draws one
/// jitter share for each pause, and makes no more pauses than a read whose
/// tries take no time ([`pauses_within`]: 7 in 1 s at the whole share; a
/// poll of 25 ms pauses about 40 times). It ends at its wait.
#[tokio::test]
async fn a_read_under_the_install_lock_backs_off_between_its_tries() {
    let database = MigrationTestDatabase::create().await;
    let lock = test_lock().waited_for(BACKOFF_TEST_WAIT);
    let installer = database.hold_lock(lock.key).await;
    let mut jitter = CountedJitter {
        share: JitterShare(JitterShare::WHOLE),
        draws: 0,
    };
    let handle = core_handle(database.url());
    let open = handle
        .pools()
        .expect("the statement layer accepts the test URL");

    let read = read_line_under_install_lock_with(
        open.pools().session_work(),
        lock,
        StatementLog::Off,
        &mut jitter,
    )
    .await;

    drop(open);
    let _closed = handle.close().await;
    assert!(
        matches!(read, Err(LockedLineReadError::InstallLock { waited }) if waited == lock.wait),
        "{read:?}"
    );
    let most = pauses_within(lock.wait, jitter.share);
    assert!(
        (1..=most).contains(&jitter.draws),
        "{} pauses, at most {most}",
        jitter.draws
    );
    drop(installer);
    database.drop().await;
}

/// The request bound (`pool_timeout_seconds`) of the brokers of the tests of
/// the wait of a first operation for the install lock.
const SHORT_REQUEST_BOUND_SECONDS: u32 = 1;

/// How many request bounds
/// [`a_first_operation_that_installs_waits_past_its_request_bound_for_the_install_lock`]
/// waits before it checks that the first operation still waits.
const REQUEST_BOUNDS_WAITED_PAST: u32 = 3;

/// [`SHORT_REQUEST_BOUND_SECONDS`] as a duration.
fn short_request_bound() -> Duration {
    Duration::from_secs(u64::from(SHORT_REQUEST_BOUND_SECONDS))
}

/// A broker on `database` in the schema mode `mode` whose request bound is
/// [`SHORT_REQUEST_BOUND_SECONDS`].
async fn broker_with_short_request_bound(
    database: &MigrationTestDatabase,
    mode: crate::manifest::SchemaMode,
) -> crate::broker::PostgresBroker {
    let mut config = crate::core::config::PostgresConfig::from_database_url(database.url());
    config.pool_timeout_seconds = SHORT_REQUEST_BOUND_SECONDS;
    broker_of_config_in_mode(&config, mode).await
}

/// A first operation of a handle that does not install (`ObserveOnly`,
/// `AssumeInitialized`) on an empty database, while an installer holds the
/// install lock: its read under the install lock waits its own request
/// bound ([`SHORT_REQUEST_BOUND_SECONDS`]), not the wait of an installer,
/// then fails with the retryable `InstallLock(WaitBoundReached)` of that
/// bound. The database stays empty.
#[tokio::test]
async fn a_first_operation_that_does_not_install_waits_its_request_bound_for_the_install_lock() {
    let database = MigrationTestDatabase::create().await;
    let installer = database.hold_lock(install_lock_key()).await;
    for mode in [
        crate::manifest::SchemaMode::ObserveOnly,
        crate::manifest::SchemaMode::AssumeInitialized,
    ] {
        let broker = broker_with_short_request_bound(&database, mode).await;
        let started = tokio::time::Instant::now();
        let ended = tokio::time::timeout(LINE_REFUSAL_WAIT, broker.ensure_schema_initialized())
            .await
            .unwrap_or_else(|_elapsed| {
                panic!("{mode:?}: the first operation waited past its request bound")
            });
        let elapsed = started.elapsed();
        broker.close().await;
        match &ended {
            Err(
                error @ BrokerError::InstallLock(InstallLockFailure::WaitBoundReached { waited }),
            ) => {
                assert_eq!(*waited, short_request_bound(), "{mode:?}");
                assert!(error.is_retryable(), "{mode:?}");
            }
            other => panic!("{mode:?}: expected the wait bound of the request, got {other:?}"),
        }
        assert!(elapsed >= short_request_bound(), "{mode:?}: {elapsed:?}");
    }
    assert!(!relation_exists(&database, MIGRATIONS_TABLE).await);
    drop(installer);
    database.drop().await;
}

/// A first operation of a handle that installs, on a schema before the
/// release line (a 0.8.2 database), while an installer holds the install
/// lock: its read under the install lock waits past its own request bound
/// ([`SHORT_REQUEST_BOUND_SECONDS`]), as its install waits for the lock
/// ([`INSTALL_LOCK_WAIT`]). Once the installer frees the lock, the read takes
/// it, and its reading decides: a schema before the release line refuses
/// with `RELEASE_LINE_NOT_YET_ADVANCED`.
#[tokio::test]
async fn a_first_operation_that_installs_waits_past_its_request_bound_for_the_install_lock() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(ClientFamily::Rust, release_0_8_2_count())
        .await;
    let installer = database.hold_lock(install_lock_key()).await;
    let broker =
        broker_with_short_request_bound(&database, crate::manifest::SchemaMode::MigrateAndValidate)
            .await;
    let mut check = tokio::spawn(async move {
        let ended = broker.ensure_schema_initialized().await;
        broker.close().await;
        ended
    });

    wait_for_a_reader_at_the_lock(&database, &mut check).await;
    sleep(short_request_bound() * REQUEST_BOUNDS_WAITED_PAST).await;
    assert!(
        !check.is_finished(),
        "the installing first operation ended within {REQUEST_BOUNDS_WAITED_PAST} request bounds"
    );
    drop(installer);

    let ended = tokio::time::timeout(LINE_REFUSAL_WAIT, check)
        .await
        .expect("the first operation ends once the install lock is free")
        .expect("the first operation task joins");
    assert!(
        matches!(
            &ended,
            Err(BrokerError::ReleaseLine(ReleaseLineRefusal::NotYetAdvanced {
                stored: crate::broker::release_line::StoredLine::SchemaBeforeLine,
                own_line,
            })) if *own_line == RELEASE_LINE
        ),
        "{ended:?}"
    );
    database.drop().await;
}

#[tokio::test]
async fn an_installing_first_operation_during_a_first_install_waits_and_is_admitted() {
    a_first_operation_during_a_first_install_is_admitted(SecondOperation::Installs).await;
}

#[tokio::test]
async fn an_observing_first_operation_during_a_first_install_waits_and_is_admitted() {
    a_first_operation_during_a_first_install_is_admitted(SecondOperation::Observes).await;
}

/// The position of migration 1013 in the embedded chain: the number of
/// migrations that a database before it holds.
fn installation_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == INSTALLATION_MIGRATION_VERSION)
        .expect("migration 1013 is a link of the chain")
}

/// Migration 1013 is the fourteenth link of the chain: it publishes no
/// reader, declares no index step, admits no client family, and its checksum
/// is SHA-384 of its file. Its text names no schema, holds no transaction
/// control, drops nothing, alters nothing and replaces nothing: it creates
/// one table (`horsies_installation`), writes its one row with an id from
/// `gen_random_uuid()`, and creates one function
/// (`horsies_reset_installation`). The file list of the harnesses holds this
/// file after the file of 1012, and migration 1014 follows it.
#[test]
fn the_installation_is_the_fourteenth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[12];
    let position = installation_position();
    let migration = &chain[position];
    assert_eq!(position, 13);
    assert_eq!(key_horizon_position(), position + 1);
    assert_eq!(version, INSTALLATION_MIGRATION_VERSION);
    assert_eq!(migration.version, 1013);
    assert_eq!(migration.description, "installation");
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for statement in text
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .map(|line| line.trim().to_uppercase())
    {
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in ["ALTER ", "DROP ", "CREATE OR REPLACE "] {
            assert!(
                !statement.starts_with(refused),
                "the migration changes an existing object: {statement}"
            );
        }
    }
    assert_eq!(text.matches("\nCREATE TABLE ").count(), 1);
    assert_eq!(
        text.matches("\nCREATE TABLE horsies_installation (")
            .count(),
        1
    );
    assert_eq!(text.matches("\nCREATE FUNCTION ").count(), 1);
    assert_eq!(
        text.matches("\nCREATE FUNCTION horsies_reset_installation(")
            .count(),
        1
    );
    assert_eq!(text.matches("\nINSERT INTO ").count(), 1);
    assert_eq!(
        text.matches(
            "INSERT INTO horsies_installation (only_row, installation_id, recorded_at)\n\
             VALUES (true, gen_random_uuid(), statement_timestamp());"
        )
        .count(),
        1
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 12],
        (version, name, text)
    );
}

/// The position of migration 1014 in the embedded chain: the number of
/// migrations that a database before it holds.
fn key_horizon_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == KEY_HORIZON_MIGRATION_VERSION)
        .expect("migration 1014 is a link of the chain")
}

/// Migration 1014 is the fifteenth link of the chain: it publishes no
/// reader, declares no index step, admits no client family, and its checksum
/// is SHA-384 of its file. Its text names no schema and holds no transaction
/// control. It replaces one function in place
/// (`horsies_key_reservation_claim`, bound 1825 days), and replaces the CHECK
/// `horsies_key_reservations_window_range`: dropped, then added `NOT VALID`.
/// It validates nothing (migration 1015 does), creates nothing else and
/// writes no row. Migration 1015 follows it.
#[test]
fn the_key_horizon_is_the_fifteenth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[13];
    let position = key_horizon_position();
    let migration = &chain[position];
    assert_eq!(position, 14);
    assert_eq!(key_horizon_validate_position(), position + 1);
    assert_eq!(version, KEY_HORIZON_MIGRATION_VERSION);
    assert_eq!(migration.version, 1014);
    assert_eq!(migration.description, "key horizon");
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let statements: Vec<String> = text
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .map(|line| line.trim().to_uppercase())
        .collect();
    for statement in &statements {
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in ["CREATE TABLE", "CREATE INDEX", "UPDATE "] {
            assert!(
                !statement.starts_with(refused),
                "the migration does more than the bound: {statement}"
            );
        }
    }
    assert_eq!(text.matches("\nCREATE OR REPLACE FUNCTION ").count(), 1);
    assert_eq!(
        text.matches("\nCREATE OR REPLACE FUNCTION horsies_key_reservation_claim(")
            .count(),
        1
    );
    assert_eq!(text.matches("\nCREATE FUNCTION ").count(), 0);
    assert_eq!(
        text.matches("OR p_reservation_window > interval '1825 days' THEN")
            .count(),
        1
    );
    assert_eq!(text.matches("\nALTER TABLE ").count(), 2);
    assert!(
        !text.contains("VALIDATE CONSTRAINT"),
        "1015 validates the CHECK"
    );
    assert_eq!(
        text.matches(
            "\nALTER TABLE horsies_key_reservations DROP CONSTRAINT \
             horsies_key_reservations_window_range;"
        )
        .count(),
        1
    );
    assert_eq!(
        text.matches(
            "reservation_window > interval '0' AND reservation_window <= interval '1825 days'\n\
             ) NOT VALID;"
        )
        .count(),
        1
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 13],
        (version, name, text)
    );
}

/// The position of migration 1015 in the embedded chain.
fn key_horizon_validate_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == KEY_HORIZON_VALIDATE_MIGRATION_VERSION)
        .expect("migration 1015 is a link of the chain")
}

/// Migration 1015 is the sixteenth link of the chain: it publishes no
/// reader, declares no index step, admits no client family, and its checksum
/// is SHA-384 of its file. Its text names no schema, holds no transaction
/// control, and has one statement: the validation of the CHECK
/// `horsies_key_reservations_window_range`, in a transaction apart from the
/// ACCESS EXCLUSIVE of migration 1014. Migration 1016 follows it.
#[test]
fn the_key_horizon_validation_is_the_sixteenth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[14];
    let position = key_horizon_validate_position();
    let migration = &chain[position];
    assert_eq!(position, 15);
    assert_eq!(release_unstarted_attempt_position(), position + 1);
    assert_eq!(version, KEY_HORIZON_VALIDATE_MIGRATION_VERSION);
    assert_eq!(migration.version, 1015);
    assert_eq!(migration.description, "key horizon validate");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let statements: Vec<&str> = text
        .lines()
        .filter(|line| !line.trim_start().starts_with("--") && !line.trim().is_empty())
        .collect();
    assert_eq!(
        statements,
        ["ALTER TABLE horsies_key_reservations VALIDATE CONSTRAINT \
          horsies_key_reservations_window_range;"]
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 14],
        (version, name, text)
    );
}

/// The position of migration 1016 in the embedded chain: the number of
/// migrations that a database before it holds.
fn release_unstarted_attempt_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == RELEASE_UNSTARTED_ATTEMPT_MIGRATION_VERSION)
        .expect("migration 1016 is a link of the chain")
}

/// Migration 1016 is the seventeenth link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no table
/// (`Online`), and its checksum is SHA-384 of its file. Its text names no
/// schema, holds no transaction control, drops nothing, alters nothing,
/// replaces nothing and writes no row: it creates one function
/// (`horsies_release_unstarted_attempt`). Migration 1017 follows it.
#[test]
fn the_release_of_an_unstarted_attempt_is_the_seventeenth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[15];
    let position = release_unstarted_attempt_position();
    let migration = &chain[position];
    assert_eq!(position, 16);
    assert_eq!(workflow_settle_ended_node_position(), position + 1);
    assert_eq!(version, RELEASE_UNSTARTED_ATTEMPT_MIGRATION_VERSION);
    assert_eq!(migration.version, 1016);
    assert_eq!(migration.description, "release unstarted attempt");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for statement in text
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .map(|line| line.trim().to_uppercase())
    {
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in [
            "ALTER ",
            "DROP ",
            "CREATE OR REPLACE ",
            "CREATE TABLE ",
            "CREATE INDEX ",
            "INSERT ",
        ] {
            assert!(
                !statement.starts_with(refused),
                "the migration does more than add its function: {statement}"
            );
        }
    }
    assert_eq!(text.matches("\nCREATE FUNCTION ").count(), 1);
    assert_eq!(
        text.matches("\nCREATE FUNCTION horsies_release_unstarted_attempt(")
            .count(),
        1
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 15],
        (version, name, text)
    );
}

/// The position of migration 1017 in the embedded chain: the number of
/// migrations that a database before it holds.
fn workflow_settle_ended_node_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == WORKFLOW_SETTLE_ENDED_NODE_MIGRATION_VERSION)
        .expect("migration 1017 is a link of the chain")
}

/// Migration 1017 is the eighteenth link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no table
/// (`Online`), and its checksum is SHA-384 of its file. Its text names no
/// schema, holds no transaction control, and no top-level statement drops,
/// alters, creates a table or an index, or writes a row: it creates one
/// function (`horsies_workflow_settle_ended_node`) and replaces four in
/// place with their arguments and results
/// (`horsies_workflow_phase2_record_raise`, `horsies_start_attempt`,
/// `horsies_workflow_claimed_tasks_settle`,
/// `horsies_workflow_task_stop_before_start`). A top-level statement starts
/// at the first column; the statements of a function body are indented.
/// Migration 1018 follows it.
#[test]
fn the_settle_of_an_ended_workflow_node_is_the_eighteenth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[16];
    let position = workflow_settle_ended_node_position();
    let migration = &chain[position];
    assert_eq!(position, 17);
    assert_eq!(start_refusal_position(), position + 1);
    assert_eq!(version, WORKFLOW_SETTLE_ENDED_NODE_MIGRATION_VERSION);
    assert_eq!(migration.version, 1017);
    assert_eq!(migration.description, "workflow settle ended node");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for statement in text
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .map(|line| line.trim().to_uppercase())
    {
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {statement}"
        );
    }
    for statement in text
        .lines()
        .filter(|line| !line.starts_with("--") && !line.starts_with(' '))
        .map(str::to_uppercase)
    {
        for refused in [
            "ALTER ",
            "DROP ",
            "CREATE TABLE ",
            "CREATE INDEX ",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
        ] {
            assert!(
                !statement.starts_with(refused),
                "the migration does more than create and replace functions: {statement}"
            );
        }
    }
    assert_eq!(text.matches("\nCREATE FUNCTION ").count(), 1);
    assert_eq!(
        text.matches("\nCREATE FUNCTION horsies_workflow_settle_ended_node(")
            .count(),
        1
    );
    assert_eq!(text.matches("\nCREATE OR REPLACE FUNCTION ").count(), 4);
    for replaced in [
        "horsies_workflow_phase2_record_raise",
        "horsies_start_attempt",
        "horsies_workflow_claimed_tasks_settle",
        "horsies_workflow_task_stop_before_start",
    ] {
        assert_eq!(
            text.matches(&format!("\nCREATE OR REPLACE FUNCTION {replaced}("))
                .count(),
            1,
            "{replaced}"
        );
    }
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 16],
        (version, name, text)
    );
}

/// The position of migration 1018 in the embedded chain: the number of
/// migrations that a database before it holds.
fn start_refusal_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == START_REFUSAL_MIGRATION_VERSION)
        .expect("migration 1018 is a link of the chain")
}

/// Migration 1018 is the nineteenth link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no table
/// (`Online`), and its checksum is SHA-384 of its file. Its text names no
/// schema, holds no transaction control, alters no table, builds no index
/// and writes no row: it replaces `horsies_finish_failed_attempt` in place,
/// creates `horsies_charge_refused_start`, and drops and creates
/// `horsies_release_unstarted_attempt`. Migration 1019 follows it.
#[test]
fn the_start_refusal_is_the_nineteenth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[17];
    let position = start_refusal_position();
    let migration = &chain[position];
    assert_eq!(position, 18);
    assert_eq!(send_in_position(), position + 1);
    assert_eq!(version, START_REFUSAL_MIGRATION_VERSION);
    assert_eq!(migration.version, 1018);
    assert_eq!(migration.description, "start refusal");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for statement in text
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .map(|line| line.trim().to_uppercase())
    {
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {statement}"
        );
        // A function body inserts and updates rows; the file itself alters
        // no table and builds no index.
        for refused in ["ALTER ", "CREATE TABLE ", "CREATE INDEX "] {
            assert!(
                !statement.starts_with(refused),
                "the migration does more than change its functions: {statement}"
            );
        }
    }
    assert_eq!(
        text.matches("\nCREATE OR REPLACE FUNCTION horsies_finish_failed_attempt(")
            .count(),
        1
    );
    assert_eq!(
        text.matches("\nCREATE FUNCTION horsies_charge_refused_start(")
            .count(),
        1
    );
    assert_eq!(
        text.matches(
            "\nDROP FUNCTION horsies_release_unstarted_attempt(uuid, timestamp with time zone, text);"
        )
        .count(),
        1
    );
    assert_eq!(
        text.matches("\nCREATE FUNCTION horsies_release_unstarted_attempt(")
            .count(),
        1
    );
    assert_eq!(text.matches("\nCREATE FUNCTION ").count(), 2);
    assert_eq!(text.matches("\nDROP ").count(), 1);
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 17],
        (version, name, text)
    );
}

/// The position of migration 1019 in the embedded chain: the number of
/// migrations that a database before it holds.
fn send_in_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == SEND_IN_MIGRATION_VERSION)
        .expect("migration 1019 is a link of the chain")
}

/// The text of `horsies_key_reservation_claim` in the migration text
/// `text`: from its `CREATE OR REPLACE FUNCTION` line to the end of its
/// body.
fn key_claim_text_of(text: &str) -> &str {
    let start = text
        .find("\nCREATE OR REPLACE FUNCTION horsies_key_reservation_claim(")
        .expect("the migration replaces the key claim");
    let length = text[start..]
        .find("\n$$;")
        .expect("the key claim body ends");
    &text[start..start + length]
}

/// Migration 1019 is the twentieth link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no
/// existing table (`Online`), and its checksum is SHA-384 of its file. Its
/// text names no schema, holds no transaction control, drops nothing,
/// alters nothing and writes no row: it creates one table
/// (`horsies_command_answers`) with one index, and three functions
/// (`horsies_send_in`, `horsies_command_result`,
/// `horsies_command_answer_cleanup`), and it replaces one function in place
/// (`horsies_key_reservation_claim`, whose read of a found reservation is
/// `FOR KEY SHARE`, not `FOR UPDATE`). Migration 1020 follows it.
#[test]
fn the_send_in_the_caller_transaction_is_the_twentieth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[18];
    let position = send_in_position();
    let migration = &chain[position];
    assert_eq!(position, 19);
    assert_eq!(worker_capabilities_position(), position + 1);
    assert_eq!(version, SEND_IN_MIGRATION_VERSION);
    assert_eq!(migration.version, 1019);
    assert_eq!(migration.description, "send in");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for statement in text
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .map(|line| line.trim().to_uppercase())
    {
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&statement.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in ["ALTER ", "DROP "] {
            assert!(
                !statement.starts_with(refused),
                "the migration changes an existing object: {statement}"
            );
        }
        assert!(
            !statement.starts_with("CREATE OR REPLACE ")
                || statement
                    .starts_with("CREATE OR REPLACE FUNCTION HORSIES_KEY_RESERVATION_CLAIM("),
            "the migration replaces another object: {statement}"
        );
    }
    let claim = key_claim_text_of(text);
    assert!(claim.contains("\n        FOR KEY SHARE;\n"), "{claim}");
    assert!(!claim.contains("FOR UPDATE"), "{claim}");
    assert_eq!(text.matches("\nCREATE OR REPLACE ").count(), 1);
    assert_eq!(text.matches("\nCREATE TABLE ").count(), 1);
    assert_eq!(
        text.matches("\nCREATE TABLE horsies_command_answers (")
            .count(),
        1
    );
    assert_eq!(text.matches("\nCREATE INDEX ").count(), 1);
    assert_eq!(text.matches("\nCREATE FUNCTION ").count(), 3);
    for function in [
        "horsies_send_in(",
        "horsies_command_result(",
        "horsies_command_answer_cleanup(",
    ] {
        assert_eq!(
            text.matches(&format!("\nCREATE FUNCTION {function}"))
                .count(),
            1,
            "{function}"
        );
    }
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 18],
        (version, name, text)
    );
}

/// The position of migration 1020 in the embedded chain: the number of
/// migrations that a database before it holds.
fn worker_capabilities_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == WORKER_CAPABILITIES_MIGRATION_VERSION)
        .expect("migration 1020 is a link of the chain")
}

/// The lines of a migration text at the top level: the lines that are not
/// indented, not a comment and not blank. The statements of a function body
/// are indented, so they are not counted; its `DECLARE`, `BEGIN` and `END`
/// lines are.
fn top_level_lines(text: &str) -> Vec<&str> {
    text.lines()
        .filter(|line| {
            !line.is_empty()
                && !line.starts_with(' ')
                && !line.starts_with('-')
                && !line.starts_with(')')
                && !line.starts_with('$')
        })
        .collect()
}

/// Migration 1020 is the twenty-first link of the chain: it publishes no reader,
/// declares no index step, admits no client family, locks no table beyond a
/// catalog change (`Online`), and its checksum is SHA-384 of its file. Its
/// text names no schema, holds no transaction control, builds no index and
/// writes no row at the top level. It creates one table
/// (`horsies_worker_capabilities`), alters only `horsies_worker_liveness`,
/// drops four function forms (the five-argument take and the three claim
/// functions), creates six functions (the take, the drain flag, the three
/// claim functions and the return of unregistered claims) and replaces one
/// in place (`horsies_forget_ended_worker_liveness`). Migration 1021
/// follows it.
#[test]
fn the_worker_capabilities_is_the_twenty_first_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[19];
    let position = worker_capabilities_position();
    let migration = &chain[position];
    assert_eq!(position, 20);
    assert_eq!(rerun_in_position(), position + 1);
    assert_eq!(version, WORKER_CAPABILITIES_MIGRATION_VERSION);
    assert_eq!(migration.version, 1020);
    assert_eq!(migration.description, "worker capabilities");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let top_level = top_level_lines(text);
    for statement in &top_level {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in [
            "CREATE INDEX",
            "CREATE UNIQUE INDEX",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
        ] {
            assert!(
                !upper.starts_with(refused),
                "the migration does more than its tables and functions: {statement}"
            );
        }
    }
    let starting = |prefix: &str| {
        top_level
            .iter()
            .filter(|line| line.starts_with(prefix))
            .copied()
            .collect::<Vec<&str>>()
    };
    assert_eq!(
        starting("CREATE TABLE "),
        ["CREATE TABLE horsies_worker_capabilities ("]
    );
    assert_eq!(starting("ALTER "), ["ALTER TABLE horsies_worker_liveness"]);
    assert_eq!(
        starting("DROP "),
        [
            "DROP FUNCTION horsies_take_worker_liveness(text, integer, bigint, bigint, bigint);",
            "DROP FUNCTION horsies_claim(text, jsonb, jsonb, jsonb, boolean, jsonb, jsonb, integer, \
             integer, integer, integer, bigint, jsonb);",
            "DROP FUNCTION horsies_claim_candidates(integer, jsonb, jsonb, jsonb, jsonb, jsonb, \
             jsonb, integer, text, bigint);",
            "DROP FUNCTION horsies_claim_plan(integer, jsonb, jsonb, jsonb, jsonb, jsonb, jsonb, \
             integer);",
        ]
    );
    let created: Vec<&str> = starting("CREATE FUNCTION ")
        .iter()
        .map(|line| {
            line.trim_start_matches("CREATE FUNCTION ")
                .split('(')
                .next()
                .expect("a function name before its argument list")
        })
        .collect();
    assert_eq!(
        created,
        [
            "horsies_take_worker_liveness",
            "horsies_mark_worker_draining",
            "horsies_claim_plan",
            "horsies_claim_candidates",
            "horsies_claim",
            "horsies_release_unregistered_claims",
        ]
    );
    assert_eq!(
        starting("CREATE OR REPLACE FUNCTION "),
        ["CREATE OR REPLACE FUNCTION horsies_forget_ended_worker_liveness(p_batch_size integer) \
          RETURNS integer"]
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 19],
        (version, name, text)
    );
}

/// The position of migration 1021 in the embedded chain: the number of
/// migrations that a database before it holds.
fn rerun_in_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == RERUN_IN_MIGRATION_VERSION)
        .expect("migration 1021 is a link of the chain")
}

/// Migration 1021 is the twenty-second link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no table
/// beyond a catalog change (`Online`), and its checksum is SHA-384 of its
/// file. Its text names no schema, holds no transaction control, builds no
/// index and writes no row at the top level. It alters only
/// `horsies_command_answers` (the columns `answer_detail` and
/// `source_task_id`, and the answer shape CHECK dropped and added
/// `NOT VALID`), and it creates four
/// functions; it replaces none in place. Migration 1022 follows it.
#[test]
fn the_rerun_in_the_caller_transaction_is_the_twenty_second_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[20];
    let position = rerun_in_position();
    let migration = &chain[position];
    assert_eq!(position, 21);
    assert_eq!(version, RERUN_IN_MIGRATION_VERSION);
    assert_eq!(migration.version, 1021);
    assert_eq!(migration.description, "rerun in");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let top_level = top_level_lines(text);
    for statement in &top_level {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in [
            "CREATE INDEX",
            "CREATE UNIQUE INDEX",
            "CREATE TABLE",
            "CREATE OR REPLACE",
            "DROP ",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
        ] {
            assert!(
                !upper.starts_with(refused),
                "the migration does more than its column, its CHECK and its functions: {statement}"
            );
        }
    }
    let starting = |prefix: &str| {
        top_level
            .iter()
            .filter(|line| line.starts_with(prefix))
            .copied()
            .collect::<Vec<&str>>()
    };
    assert_eq!(
        starting("ALTER "),
        [
            "ALTER TABLE horsies_command_answers ADD COLUMN answer_detail text;",
            "ALTER TABLE horsies_command_answers ADD COLUMN source_task_id uuid;",
            "ALTER TABLE horsies_command_answers DROP CONSTRAINT horsies_command_answers_answer_shape;",
            "ALTER TABLE horsies_command_answers ADD CONSTRAINT horsies_command_answers_answer_shape CHECK (",
        ]
    );
    assert!(
        text.contains("\n) NOT VALID;\n"),
        "the CHECK is added NOT VALID"
    );
    let created: Vec<&str> = starting("CREATE FUNCTION ")
        .iter()
        .map(|line| {
            line.trim_start_matches("CREATE FUNCTION ")
                .split('(')
                .next()
                .expect("a function name before its argument list")
        })
        .collect();
    assert_eq!(
        created,
        [
            "horsies_rerun_in_read",
            "horsies_rerun_in",
            "horsies_rerun_in_refusal",
            "horsies_rerun_command_result",
        ]
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 20],
        (version, name, text)
    );
}

/// Migration 1022 is the twenty-third link of the chain: it only validates
/// the answer shape CHECK of migration 1021, in its own transaction
/// (`Online`: SHARE UPDATE EXCLUSIVE). Migration 1023 follows it.
#[test]
fn the_rerun_in_validate_is_the_twenty_third_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[21];
    let position = rerun_in_position() + 1;
    let migration = &chain[position];
    assert_eq!(position, 22);
    assert_eq!(version, RERUN_IN_VALIDATE_MIGRATION_VERSION);
    assert_eq!(migration.version, 1022);
    assert_eq!(migration.description, "rerun in validate");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        top_level_lines(text),
        ["ALTER TABLE horsies_command_answers VALIDATE CONSTRAINT \
          horsies_command_answers_answer_shape;"]
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 21],
        (version, name, text)
    );
}

/// Migration 1023 is the twenty-fourth link of the chain: it replaces
/// `horsies_require_history_leaf` in place with its arguments and result,
/// and does nothing else (`Online`: no table lock). It publishes no reader,
/// admits no client family, and its checksum is SHA-384 of its file.
/// Migration 1024 follows it.
#[test]
fn the_history_leaf_detached_is_the_twenty_fourth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[22];
    let position = rerun_in_position() + 2;
    let migration = &chain[position];
    assert_eq!(position, 23);
    assert_eq!(version, HISTORY_LEAF_DETACHED_MIGRATION_VERSION);
    assert_eq!(migration.version, 1023);
    assert_eq!(migration.description, "history leaf detached");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    assert_eq!(
        top_level_lines(text),
        [
            "CREATE OR REPLACE FUNCTION horsies_require_history_leaf(p_class_key text, \
             p_terminal_at timestamp with time zone) RETURNS void",
            "DECLARE",
            "BEGIN",
            "END",
        ]
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 22],
        (version, name, text)
    );
}

/// The position of migration 1024 in the embedded chain.
fn advance_self_healing_position() -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == ADVANCE_SELF_HEALING_MIGRATION_VERSION)
        .expect("migration 1024 is a link of the chain")
}

/// Migration 1024 is the twenty-fifth link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no table
/// beyond a catalog change (`Online`), and its checksum is SHA-384 of its
/// file. Its text names no schema, holds no transaction control, builds no
/// index and writes no row at the top level. It alters only
/// `horsies_release_line` (one nullable column, and the CHECK
/// `horsies_release_line_advance_records` added `NOT VALID`), replaces four
/// functions of the line in place, creates three and drops none. Migration
/// 1025 follows it.
#[test]
fn the_advance_self_healing_is_the_twenty_fifth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[23];
    let position = advance_self_healing_position();
    let migration = &chain[position];
    assert_eq!(position, 24);
    assert_eq!(version, ADVANCE_SELF_HEALING_MIGRATION_VERSION);
    assert_eq!(migration.version, 1024);
    assert_eq!(migration.description, "advance self healing");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let top_level = top_level_lines(text);
    for statement in &top_level {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in [
            "CREATE INDEX",
            "CREATE UNIQUE INDEX",
            "CREATE TABLE",
            "DROP ",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
        ] {
            assert!(
                !upper.starts_with(refused),
                "the migration does more than its columns, its CHECK and its functions: {statement}"
            );
        }
    }
    let starting = |prefix: &str| {
        top_level
            .iter()
            .filter(|line| line.starts_with(prefix))
            .copied()
            .collect::<Vec<&str>>()
    };
    assert_eq!(
        starting("ALTER "),
        [
            "ALTER TABLE horsies_release_line",
            "ALTER TABLE horsies_release_line",
        ]
    );
    assert!(
        text.contains("\n    ) NOT VALID;\n"),
        "the CHECK is added NOT VALID"
    );
    let names = |prefix: &str| -> Vec<String> {
        starting(prefix)
            .iter()
            .map(|line| {
                line.trim_start_matches(prefix)
                    .split('(')
                    .next()
                    .expect("a function name before its argument list")
                    .to_owned()
            })
            .collect()
    };
    assert_eq!(
        names("CREATE FUNCTION "),
        [
            "horsies_release_line_records",
            "horsies_withdraw_abandoned_line_advance",
            "horsies_record_line_migration_failure",
        ]
    );
    assert_eq!(
        names("CREATE OR REPLACE FUNCTION "),
        [
            "horsies_request_line_advance",
            "horsies_begin_line_migration",
            "horsies_settle_line_advance",
            "horsies_withdraw_line_advance",
        ]
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 23],
        (version, name, text)
    );
}

/// Migration 1025 is the twenty-sixth link of the chain: it only validates
/// the CHECK of migration 1024, in its own transaction (`Online`: SHARE
/// UPDATE EXCLUSIVE). Migration 1026 follows it.
#[test]
fn the_advance_self_healing_validate_is_the_twenty_sixth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[24];
    let position = advance_self_healing_position() + 1;
    let migration = &chain[position];
    assert_eq!(position, 25);
    assert_eq!(version, ADVANCE_SELF_HEALING_VALIDATE_MIGRATION_VERSION);
    assert_eq!(migration.version, 1025);
    assert_eq!(migration.description, "advance self healing validate");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        top_level_lines(text),
        ["ALTER TABLE horsies_release_line VALIDATE CONSTRAINT \
          horsies_release_line_advance_records;"]
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 24],
        (version, name, text)
    );
}

/// Migration 1026 is the twenty-seventh link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no table
/// (`Online`), and its checksum is SHA-384 of its file. Its text names no
/// schema, holds no transaction control, alters no table, builds no index
/// and writes no row at the top level: it drops the three claim functions
/// of migration 1020 and creates them again with the local taken count and
/// the live task ids. Migration 1027 follows it.
#[test]
fn the_claim_local_taken_is_the_twenty_seventh_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[25];
    let position = advance_self_healing_position() + 2;
    let migration = &chain[position];
    assert_eq!(position, 26);
    assert_eq!(version, CLAIM_LOCAL_TAKEN_MIGRATION_VERSION);
    assert_eq!(migration.version, 1026);
    assert_eq!(migration.description, "claim local taken");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let top_level = top_level_lines(text);
    for statement in &top_level {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in [
            "CREATE INDEX",
            "CREATE UNIQUE INDEX",
            "CREATE TABLE",
            "CREATE OR REPLACE",
            "ALTER ",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
        ] {
            assert!(
                !upper.starts_with(refused),
                "the migration does more than replace the claim functions: {statement}"
            );
        }
    }
    let starting = |prefix: &str| {
        top_level
            .iter()
            .filter(|line| line.starts_with(prefix))
            .copied()
            .collect::<Vec<&str>>()
    };
    assert_eq!(
        starting("DROP "),
        [
            "DROP FUNCTION horsies_claim(text, jsonb, jsonb, jsonb, boolean, jsonb, jsonb, integer, \
             integer, integer, integer, bigint, jsonb, text[]);",
            "DROP FUNCTION horsies_claim_candidates(integer, jsonb, jsonb, jsonb, jsonb, jsonb, \
             jsonb, integer, text, bigint, text[]);",
            "DROP FUNCTION horsies_claim_plan(integer, jsonb, jsonb, jsonb, jsonb, jsonb, jsonb, \
             integer, text[]);",
        ]
    );
    let created: Vec<&str> = starting("CREATE FUNCTION ")
        .iter()
        .map(|line| {
            line.trim_start_matches("CREATE FUNCTION ")
                .split('(')
                .next()
                .expect("a function name before its argument list")
        })
        .collect();
    assert_eq!(
        created,
        [
            "horsies_claim_plan",
            "horsies_claim_candidates",
            "horsies_claim",
        ]
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 25],
        (version, name, text)
    );
}

/// The function names of the top-level lines of `text` that start with
/// `prefix`, in file order.
fn function_names<'t>(text: &'t str, prefix: &str) -> Vec<&'t str> {
    top_level_lines(text)
        .into_iter()
        .filter_map(|line| line.strip_prefix(prefix))
        .map(|rest| {
            rest.split('(')
                .next()
                .expect("a function name before its argument list")
        })
        .collect()
}

/// Migration 1027 is the twenty-eighth link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no table
/// (`Online`), and its checksum is SHA-384 of its file. Its text names no
/// schema, holds no transaction control, drops and alters nothing, builds
/// no index and writes no row at the top level: it creates
/// `horsies_commit_waits_for_replication` and replaces ten functions in
/// place, each with its argument list and result. Migration 1028 follows it.
#[test]
fn the_commit_waits_for_replication_is_the_twenty_eighth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[26];
    let position = advance_self_healing_position() + 3;
    let migration = &chain[position];
    assert_eq!(position, 27);
    assert_eq!(version, COMMIT_WAITS_FOR_REPLICATION_MIGRATION_VERSION);
    assert_eq!(migration.version, 1027);
    assert_eq!(migration.description, "commit waits for replication");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for statement in top_level_lines(text) {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in [
            "CREATE INDEX",
            "CREATE UNIQUE INDEX",
            "CREATE TABLE",
            "DROP ",
            "ALTER ",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
        ] {
            assert!(
                !upper.starts_with(refused),
                "the migration does more than create and replace functions: {statement}"
            );
        }
    }
    assert_eq!(
        function_names(text, "CREATE FUNCTION "),
        ["horsies_commit_waits_for_replication"]
    );
    assert_eq!(
        function_names(text, "CREATE OR REPLACE FUNCTION "),
        [
            "horsies_terminalization_miss",
            "horsies_cancel_task",
            "horsies_workflow_node_apply",
            "horsies_enqueue_task",
            "horsies_insert_task_rows",
            "horsies_command_result",
            "horsies_rerun_command_result",
            "horsies_settle_first_line",
            "horsies_workflow_pause",
            "horsies_workflow_resume",
        ]
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 26],
        (version, name, text)
    );
}

/// Migration 1028 is the twenty-ninth link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no table
/// beyond a catalog change (`Online`), and its checksum is SHA-384 of its
/// file. Its text names no schema, holds no transaction control, builds no
/// index and writes no row. It alters only `horsies_schedule_state`: two
/// nullable columns with no default and no CHECK. Migration 1029 follows it.
#[test]
fn the_schedule_refused_fires_is_the_twenty_ninth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[27];
    let position = advance_self_healing_position() + 4;
    let migration = &chain[position];
    assert_eq!(position, 28);
    assert_eq!(version, SCHEDULE_REFUSED_FIRES_MIGRATION_VERSION);
    assert_eq!(migration.version, 1028);
    assert_eq!(migration.description, "schedule refused fires");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let statements = top_level_lines(text);
    for statement in &statements {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in ["CREATE ", "DROP ", "INSERT ", "UPDATE ", "DELETE "] {
            assert!(
                !upper.starts_with(refused),
                "the migration does more than add two columns: {statement}"
            );
        }
    }
    assert!(
        statements
            .iter()
            .any(|statement| statement.starts_with("ALTER TABLE horsies_schedule_state")),
        "the migration alters horsies_schedule_state"
    );
    for line in text.lines().filter(|line| !line.starts_with('-')) {
        let upper = line.to_uppercase();
        assert!(
            !upper.contains("CONSTRAINT") && !upper.contains("CHECK") && !upper.contains("DEFAULT"),
            "a constraint on an existing table is a contract change: {line}"
        );
    }
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 27],
        (version, name, text)
    );
}

/// Migration 1029 is the thirtieth link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no table
/// (`Online`), and its checksum is SHA-384 of its file. Its text names no
/// schema, holds no transaction control, creates, drops and alters nothing,
/// builds no index and writes no row at the top level: it replaces the two
/// command reads in place, each with its argument list and result. Each
/// answer that found a commit calls `horsies_commit_waits_for_replication`
/// once: `ANSWER` and `TASK` of `horsies_command_result`, `ANSWER`, `TASK`
/// and `TASK` from history of `horsies_rerun_command_result`. Migration 1030
/// follows it.
#[test]
fn the_command_read_waits_for_a_found_commit_is_the_thirtieth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[28];
    let position = advance_self_healing_position() + 5;
    let migration = &chain[position];
    assert_eq!(position, 29);
    assert_eq!(
        version,
        COMMAND_READ_WAITS_FOR_A_FOUND_COMMIT_MIGRATION_VERSION
    );
    assert_eq!(migration.version, 1029);
    assert_eq!(
        migration.description,
        "command read waits for a found commit"
    );
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for statement in top_level_lines(text) {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in [
            "CREATE INDEX",
            "CREATE UNIQUE INDEX",
            "CREATE TABLE",
            "CREATE FUNCTION",
            "DROP ",
            "ALTER ",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
        ] {
            assert!(
                !upper.starts_with(refused),
                "the migration does more than replace functions: {statement}"
            );
        }
    }
    assert_eq!(
        function_names(text, "CREATE OR REPLACE FUNCTION "),
        ["horsies_command_result", "horsies_rerun_command_result"]
    );
    assert_eq!(
        text.matches("PERFORM horsies_commit_waits_for_replication();")
            .count(),
        5,
        "one call in each answer that found a commit: ANSWER and TASK of the command read, \
         ANSWER, TASK and TASK from history of the rerun command read"
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 28],
        (version, name, text)
    );
}

/// Migration 1030 is the thirty-first link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no
/// existing table (`Online`), and its checksum is SHA-384 of its file. Its
/// text names no schema, holds no transaction control, alters, drops and
/// changes no existing object at the top level, builds no index and writes
/// no row: it creates the table `horsies_task_history_leaf_losses` and
/// replaces `horsies_create_partition_leaf` in place, with its argument list
/// and result. Migration 1031 follows it.
#[test]
fn the_history_leaf_losses_is_the_thirty_first_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[29];
    let position = advance_self_healing_position() + 6;
    let migration = &chain[position];
    assert_eq!(position, 30);
    assert_eq!(version, HISTORY_LEAF_LOSSES_MIGRATION_VERSION);
    assert_eq!(migration.version, 1030);
    assert_eq!(migration.description, "history leaf losses");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let statements = top_level_lines(text);
    for statement in &statements {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in [
            "CREATE INDEX",
            "CREATE UNIQUE INDEX",
            "CREATE FUNCTION",
            "DROP ",
            "ALTER ",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
        ] {
            assert!(
                !upper.starts_with(refused),
                "the migration does more than add a table and replace a function: {statement}"
            );
        }
    }
    assert_eq!(
        statements
            .iter()
            .filter(|statement| statement.starts_with("CREATE TABLE "))
            .collect::<Vec<_>>(),
        [&"CREATE TABLE horsies_task_history_leaf_losses ("]
    );
    assert_eq!(
        function_names(text, "CREATE OR REPLACE FUNCTION "),
        ["horsies_create_partition_leaf"]
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 29],
        (version, name, text)
    );
}

/// Migration 1031 is the thirty-second link of the chain: it publishes the
/// readers in its transaction, declares no index step, admits no client
/// family, locks no table (`Online`), and its checksum is SHA-384 of its
/// file. Its text names no schema, holds no transaction control, creates,
/// drops and alters no table, builds no index and writes no row at the top
/// level: it replaces `horsies_history_reader_stamp` and
/// `horsies_render_history_reader` in place, each with its argument list
/// and result. Migration 1032 follows it.
#[test]
fn the_history_readers_refuse_a_missing_leaf_is_the_thirty_second_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[30];
    let position = advance_self_healing_position() + 7;
    let migration = &chain[position];
    assert_eq!(position, 31);
    assert_eq!(
        version,
        HISTORY_READERS_REFUSE_A_MISSING_LEAF_MIGRATION_VERSION
    );
    assert_eq!(migration.version, 1031);
    assert_eq!(
        migration.description,
        "history readers refuse a missing leaf"
    );
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::PublishedWithMigration);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for statement in top_level_lines(text) {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in [
            "CREATE INDEX",
            "CREATE UNIQUE INDEX",
            "CREATE TABLE",
            "CREATE FUNCTION",
            "DROP ",
            "ALTER ",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
            "SELECT ",
        ] {
            assert!(
                !upper.starts_with(refused),
                "the migration does more than replace two functions: {statement}"
            );
        }
    }
    assert_eq!(
        function_names(text, "CREATE OR REPLACE FUNCTION "),
        [
            "horsies_history_reader_stamp",
            "horsies_render_history_reader"
        ]
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 30],
        (version, name, text)
    );
}

/// Migration 1032 is the thirty-third link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no table
/// (`Online`), and its checksum is SHA-384 of its file. Its text names no
/// schema, holds no transaction control, replaces, drops and alters
/// nothing, builds no index and writes no row at the top level: it creates
/// one function, `horsies_workflow_child_starts_defer`. Migration 1033
/// follows it.
#[test]
fn the_workflow_child_starts_defer_is_the_thirty_third_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[31];
    let position = advance_self_healing_position() + 8;
    let migration = &chain[position];
    assert_eq!(position, 32);
    assert_eq!(version, WORKFLOW_CHILD_STARTS_DEFER_MIGRATION_VERSION);
    assert_eq!(migration.version, 1032);
    assert_eq!(migration.description, "workflow child starts defer");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for statement in top_level_lines(text) {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in [
            "CREATE INDEX",
            "CREATE UNIQUE INDEX",
            "CREATE TABLE",
            "CREATE OR REPLACE ",
            "DROP ",
            "ALTER ",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
        ] {
            assert!(
                !upper.starts_with(refused),
                "the migration does more than add one function: {statement}"
            );
        }
    }
    assert_eq!(
        function_names(text, "CREATE FUNCTION "),
        ["horsies_workflow_child_starts_defer"]
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 31],
        (version, name, text)
    );
}

/// Migration 1033 is the thirty-fourth link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no table
/// beyond a catalog change (`Online`), and its checksum is SHA-384 of its
/// file. Its text names no schema, holds no transaction control, builds no
/// index and writes no row at the top level. It adds one nullable column
/// with no default and no CHECK to `horsies_tasks`, drops and creates the
/// return of unregistered claims, and replaces the start in place. Migration
/// 1034 follows it.
#[test]
fn the_no_capable_worker_grace_is_the_thirty_fourth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[32];
    let position = advance_self_healing_position() + 9;
    let migration = &chain[position];
    assert_eq!(position, 33);
    assert_eq!(version, NO_CAPABLE_WORKER_GRACE_MIGRATION_VERSION);
    assert_eq!(migration.version, 1033);
    assert_eq!(migration.description, "no capable worker grace");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let statements = top_level_lines(text);
    for statement in &statements {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in [
            "CREATE INDEX",
            "CREATE UNIQUE INDEX",
            "CREATE TABLE",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
        ] {
            assert!(
                !upper.starts_with(refused),
                "the migration does more than add a column and change two functions: {statement}"
            );
        }
    }
    assert_eq!(
        statements
            .iter()
            .filter(|statement| statement.starts_with("ALTER TABLE "))
            .copied()
            .collect::<Vec<_>>(),
        ["ALTER TABLE horsies_tasks"]
    );
    assert_eq!(
        function_names(text, "CREATE FUNCTION "),
        ["horsies_release_unregistered_claims"]
    );
    assert_eq!(
        function_names(text, "CREATE OR REPLACE FUNCTION "),
        ["horsies_start_attempt"]
    );
    for line in text
        .lines()
        .filter(|line| line.starts_with("ALTER TABLE") || line.starts_with("    ADD COLUMN"))
    {
        let upper = line.to_uppercase();
        assert!(
            !upper.contains("CONSTRAINT") && !upper.contains("CHECK") && !upper.contains("DEFAULT"),
            "a constraint on an existing table is a contract change: {line}"
        );
    }
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 32],
        (version, name, text)
    );
}

/// Migration 1034 is the thirty-fifth link of the chain: it publishes no reader,
/// declares no index step, admits no client family, locks no existing table
/// (`Online`), and its checksum is SHA-384 of its file. Its text names no
/// schema, holds no transaction control, drops and alters nothing, builds no
/// index outside its two new tables and writes no row at the top level: it
/// creates the sequence `horsies_notice_outbox_id`, the UNLOGGED tables
/// `horsies_notice_outbox` and `horsies_notice_overflow`, the functions
/// `horsies_owe_notice` and `horsies_send_owed_notices`, and replaces the
/// eleven functions that called `pg_notify` in place. Outside the drain no
/// function of the file calls `pg_notify`. The run tables migration follows
/// it.
#[test]
fn the_notices_after_the_commit_is_the_thirty_fifth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[33];
    let position = advance_self_healing_position() + 10;
    let migration = &chain[position];
    assert_eq!(position, 34);
    assert_eq!(version, NOTICES_AFTER_THE_COMMIT_MIGRATION_VERSION);
    assert_eq!(migration.version, 1034);
    assert_eq!(migration.description, "notices after the commit");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let statements = top_level_lines(text);
    for statement in &statements {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in [
            "CREATE INDEX",
            "CREATE UNIQUE INDEX",
            "DROP ",
            "ALTER ",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
        ] {
            assert!(
                !upper.starts_with(refused),
                "the migration does more than create its objects and replace functions: {statement}"
            );
        }
    }
    let created_relations: Vec<&str> = statements
        .iter()
        .filter(|statement| {
            statement.starts_with("CREATE SEQUENCE ")
                || statement.starts_with("CREATE UNLOGGED TABLE ")
                || statement.starts_with("CREATE TABLE ")
        })
        .copied()
        .collect();
    assert_eq!(
        created_relations,
        [
            "CREATE SEQUENCE horsies_notice_outbox_id AS bigint NO CYCLE;",
            "CREATE UNLOGGED TABLE horsies_notice_outbox (",
            "CREATE UNLOGGED TABLE horsies_notice_overflow (",
        ]
    );
    assert_eq!(
        function_names(text, "CREATE FUNCTION "),
        ["horsies_owe_notice", "horsies_send_owed_notices"]
    );
    assert_eq!(
        function_names(text, "CREATE OR REPLACE FUNCTION "),
        [
            "horsies_notify_task_changes",
            "horsies_notify_task_status_change",
            "horsies_notify_worker_state_change",
            "horsies_notify_workflow_status_change",
            "horsies_complete_task_fused",
            "horsies_finish_failed_attempt",
            "horsies_release_claims",
            "horsies_workflow_node_apply",
            "horsies_move_task_to_history",
            "horsies_move_tasks_to_history",
            "horsies_cancel_task",
        ]
    );
    let code_lines: Vec<&str> = text
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .collect();
    let notify_calls: Vec<&str> = code_lines
        .iter()
        .filter(|line| line.contains("pg_notify("))
        .map(|line| line.trim())
        .collect();
    assert_eq!(
        notify_calls,
        [
            "PERFORM pg_notify(v_notice.channel, v_notice.payload);",
            "PERFORM pg_notify(v_gap.channel, '');",
        ],
        "only the drain calls pg_notify"
    );
    assert_eq!(
        code_lines
            .iter()
            .map(|line| line.matches("horsies_owe_notice(").count())
            .sum::<usize>(),
        16 + 1,
        "the sixteen notices of the eleven functions, and the definition"
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 33],
        (version, name, text)
    );
}

/// Migration 1035 is the thirty-sixth link of the chain: it publishes no
/// reader, declares no index step outside its transaction, admits no client
/// family, and locks the six run tables (`Exclusive`: the renames and the
/// CHECK on the run state take ACCESS EXCLUSIVE and the CHECK reads every
/// run row). Its checksum is SHA-384 of its file. Its text names no schema
/// and holds no transaction control. It renames the six run tables, drops
/// and re-creates the functions that read them under their own names, and
/// creates and drops no table. Migration 1036 follows it.
#[test]
fn the_run_tables_is_the_thirty_sixth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[34];
    let position = advance_self_healing_position() + 11;
    let migration = &chain[position];
    assert_eq!(position, 35);
    assert_eq!(version, RUN_TABLES_MIGRATION_VERSION);
    assert_eq!(migration.version, 1035);
    assert_eq!(migration.description, "run tables");
    assert_eq!(migration.locking, MigrationLocking::Exclusive);
    assert_eq!(migration.contract, ContractChange::NeedsAdvance);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for statement in top_level_lines(text) {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in ["CREATE TABLE", "DROP TABLE", "INSERT ", "DELETE "] {
            assert!(
                !upper.starts_with(refused),
                "the migration creates, drops or writes a table: {statement}"
            );
        }
    }
    for (old, new) in [
        ("horsies_workflows", "horsies_runs"),
        ("horsies_workflow_tasks", "horsies_graph_nodes"),
        ("horsies_workflow_events", "horsies_run_events"),
        (
            "horsies_workflow_phase2_pending",
            "horsies_run_phase2_pending",
        ),
        (
            "horsies_workflow_phase2_quarantine",
            "horsies_run_phase2_quarantine",
        ),
        (
            "horsies_workflow_recovery_failures",
            "horsies_run_recovery_failures",
        ),
    ] {
        assert_eq!(
            text.matches(&format!("ALTER TABLE {old} RENAME TO {new};"))
                .count(),
            1,
            "the migration renames {old} to {new} once"
        );
    }
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 34],
        (version, name, text)
    );
}

/// Migration 1036 is the thirty-seventh link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no table
/// (`Online`: a rename and a function change the catalog only), and its
/// checksum is SHA-384 of its file. Its text names no schema and holds no
/// transaction control. At the top level it renames one type
/// (`horsies_workflow_step_row` to `horsies_run_advance_row`), renames
/// functions, and creates functions again with `CREATE OR REPLACE`; it
/// creates, drops and writes nothing else. Each renamed function is created
/// again under its new name after the renames; no new name holds the word
/// `workflow`; no function text of the file names an old notify channel.
/// The file list of the harnesses holds this file at its place.
#[test]
fn the_run_function_names_is_the_thirty_seventh_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[35];
    let position = advance_self_healing_position() + 12;
    let migration = &chain[position];
    assert_eq!(position, 36);
    assert_eq!(version, RUN_FUNCTION_NAMES_MIGRATION_VERSION);
    assert_eq!(migration.version, 1036);
    assert_eq!(migration.description, "run function names");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert_eq!(migration.contract, ContractChange::NeedsAdvance);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let mut renamed: Vec<(&str, &str)> = Vec::new();
    for statement in top_level_lines(text) {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in [
            "CREATE INDEX",
            "CREATE UNIQUE INDEX",
            "CREATE TABLE",
            "CREATE FUNCTION",
            "CREATE TRIGGER",
            "DROP ",
            "ALTER TABLE",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
        ] {
            assert!(
                !upper.starts_with(refused),
                "the migration does more than rename and replace functions: {statement}"
            );
        }
        if let Some(pair) = statement
            .strip_prefix("ALTER FUNCTION ")
            .and_then(|rest| rest.strip_suffix(';'))
            .and_then(|rest| rest.split_once(" RENAME TO "))
        {
            renamed.push(pair);
        }
    }
    assert_eq!(
        top_level_lines(text)
            .into_iter()
            .filter(|line| line.starts_with("ALTER TYPE "))
            .collect::<Vec<_>>(),
        ["ALTER TYPE horsies_workflow_step_row RENAME TO horsies_run_advance_row;"]
    );
    assert!(!renamed.is_empty(), "the migration renames functions");
    let created = function_names(text, "CREATE OR REPLACE FUNCTION ");
    let first_create = text
        .find("\nCREATE OR REPLACE FUNCTION ")
        .expect("the migration creates functions");
    let last_rename = text
        .rfind("\nALTER FUNCTION ")
        .expect("the migration renames functions");
    assert!(
        last_rename < first_create,
        "every rename comes before the creates"
    );
    for (old, new) in &renamed {
        assert!(
            created.contains(new),
            "{old} is renamed to {new}, which is not created again"
        );
        assert!(
            !new.split('_')
                .any(|word| matches!(word, "workflow" | "workflows" | "subworkflow")),
            "the new name {new} holds the word workflow"
        );
    }
    for old_channel in ["'workflow_done'", "'horsies_workflow_status'"] {
        assert!(
            !text.contains(old_channel),
            "the migration sends on {old_channel}"
        );
    }
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 35],
        (version, name, text)
    );
}

/// Migration 1037 is the thirty-eighth link of the chain: it publishes the
/// history readers again (the provenance reader returns the origin),
/// declares no index step, admits no client family, takes the exclusive
/// lock, and its checksum is SHA-384 of its file. Its text names no schema
/// and holds no transaction control; at the top level it creates, drops,
/// inserts and deletes no table. Each function that it drops is created
/// again in its function section, except the staged provenance reader,
/// which the reader publication creates, and the functions of the
/// stored-code and stored-key rewrites (`horsies_stored_*`), which it
/// creates (`CREATE FUNCTION`) and drops. The file list of the harnesses
/// holds this file at its place.
#[test]
fn the_task_origin_is_the_thirty_eighth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[36];
    let position = advance_self_healing_position() + 13;
    let migration = &chain[position];
    assert_eq!(position, 37);
    assert_eq!(version, TASK_ORIGIN_MIGRATION_VERSION);
    assert_eq!(migration.version, 1037);
    assert_eq!(migration.description, "task origin");
    assert_eq!(migration.locking, MigrationLocking::Exclusive);
    assert_eq!(migration.contract, ContractChange::NeedsAdvance);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::PublishedWithMigration);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for statement in top_level_lines(text) {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in ["CREATE TABLE", "DROP TABLE", "INSERT ", "DELETE "] {
            assert!(
                !upper.starts_with(refused),
                "the migration creates, drops or writes a table: {statement}"
            );
        }
    }
    let created = function_names(text, "CREATE OR REPLACE FUNCTION ");
    let mut rewrite_functions = function_names(text, "CREATE FUNCTION ");
    rewrite_functions.sort_unstable();
    assert!(
        rewrite_functions
            .iter()
            .all(|name| name.starts_with("horsies_stored_")),
        "{rewrite_functions:?}"
    );
    for map in ["horsies_stored_code_renames", "horsies_stored_key_renames"] {
        assert!(rewrite_functions.contains(&map), "{rewrite_functions:?}");
    }
    let all_dropped = function_names(text, "DROP FUNCTION ");
    let (mut dropped_rewrite, dropped): (Vec<&str>, Vec<&str>) = all_dropped
        .into_iter()
        .filter(|name| !name.starts_with("IF EXISTS "))
        .partition(|name| rewrite_functions.contains(name));
    dropped_rewrite.sort_unstable();
    assert_eq!(dropped_rewrite, rewrite_functions);
    assert_eq!(dropped.len(), 11, "{dropped:?}");
    for name in &dropped {
        assert!(
            created.contains(name),
            "{name} is dropped and not created again"
        );
    }
    assert_eq!(
        function_names(text, "DROP FUNCTION IF EXISTS "),
        ["horsies_task_provenance_staged"]
    );
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 36],
        (version, name, text)
    );
}

/// The start functions that migration 1038 drops by their argument types
/// and creates again with the tolerance kind and list of each node.
const ALLOW_FAILED_ONLY_START_FUNCTIONS: [&str; 5] = [
    "horsies_run_start",
    "horsies_run_child_start",
    "horsies_run_start_tree",
    "horsies_run_start_nodes",
    "horsies_run_tree_check",
];

/// Migration 1038 is the thirty-ninth link of the chain: it publishes no
/// reader, declares no index step, admits no client family, locks no table
/// (`Online`: functions replaced, dropped and created), and its checksum is
/// SHA-384 of its file. Its text names no schema and holds no transaction
/// control; at the top level it creates, alters, drops and writes no table
/// and builds no index. It replaces the readiness function in place, drops
/// the five start functions and the monitoring run read and creates each
/// again, and creates the list check of the tree check. The file list of
/// the harnesses holds this file at its place.
#[test]
fn the_allow_failed_only_is_the_thirty_ninth_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = LATER_MIGRATION_FILES[37];
    let position = advance_self_healing_position() + 14;
    let migration = &chain[position];
    assert_eq!(position, 38);
    assert_eq!(version, ALLOW_FAILED_ONLY_MIGRATION_VERSION);
    assert_eq!(migration.version, 1038);
    assert_eq!(migration.description, "allow failed only");
    assert_eq!(migration.locking, MigrationLocking::Online);
    assert_eq!(migration.contract, ContractChange::NeedsAdvance);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(family_row_at(chain, position, own), FamilyRow::NotWritten);
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    for statement in top_level_lines(text) {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in [
            "CREATE TABLE",
            "ALTER TABLE",
            "DROP TABLE",
            "CREATE INDEX",
            "CREATE UNIQUE INDEX",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
        ] {
            assert!(
                !upper.starts_with(refused),
                "the migration changes a table or an index: {statement}"
            );
        }
    }
    assert_eq!(
        function_names(text, "CREATE OR REPLACE FUNCTION "),
        ["horsies_run_promote_level"]
    );
    let mut dropped = function_names(text, "DROP FUNCTION ");
    dropped.sort_unstable();
    let mut expected_dropped: Vec<&str> = ALLOW_FAILED_ONLY_START_FUNCTIONS.to_vec();
    expected_dropped.push("horsies_monitoring_run");
    expected_dropped.sort_unstable();
    assert_eq!(dropped, expected_dropped);
    let mut created = function_names(text, "CREATE FUNCTION ");
    created.sort_unstable();
    let mut expected_created = expected_dropped.clone();
    expected_created.push("horsies_run_is_ascending_index_list");
    expected_created.sort_unstable();
    assert_eq!(created, expected_created);
    let files = migration_sql_file_texts();
    assert_eq!(
        files[BASELINE_SQL_FILE_TEXTS.len() + 37],
        (version, name, text)
    );
}

/// After the chain, each start function of migration 1038 has one form,
/// which takes the tolerance kind and list of each node, and no function
/// takes the boolean slot; the monitoring run read returns the kind and the
/// list in place of the boolean.
#[tokio::test]
async fn the_allow_failed_only_start_forms_replace_the_boolean_forms() {
    let pool = crate::test_support::migrated_pool().await;
    let forms: Vec<(String, String)> = crate::test_support::sql::query_as(
        "SELECT p.proname::text, pg_get_function_identity_arguments(p.oid)
         FROM pg_proc p
         WHERE p.pronamespace = current_schema()::regnamespace AND p.proname = ANY($1)
         ORDER BY p.proname",
    )
    .bind(
        ALLOW_FAILED_ONLY_START_FUNCTIONS
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<String>>(),
    )
    .fetch_all(&pool)
    .await
    .expect("read the start forms");
    let mut names: Vec<&str> = forms.iter().map(|(name, _)| name.as_str()).collect();
    names.dedup();
    assert_eq!(names.len(), forms.len(), "one form per function: {forms:?}");
    assert_eq!(forms.len(), ALLOW_FAILED_ONLY_START_FUNCTIONS.len());
    for (name, arguments) in &forms {
        assert!(
            arguments.contains(
                "p_node_allow_failed_dependencies text[], p_node_allow_failed_dependency_indices text[]"
            ),
            "{name}: {arguments}"
        );
    }
    let (boolean_forms,): (i64,) = crate::test_support::sql::query_as(
        "SELECT count(*) FROM pg_proc p
         WHERE p.pronamespace = current_schema()::regnamespace
           AND 'p_node_allow_failed_deps' = ANY(p.proargnames)",
    )
    .fetch_one(&pool)
    .await
    .expect("count the boolean forms");
    assert_eq!(boolean_forms, 0);
    let (result,): (String,) = crate::test_support::sql::query_as(
        "SELECT pg_get_function_result('horsies_monitoring_run(uuid)'::regprocedure)",
    )
    .fetch_one(&pool)
    .await
    .expect("read the monitoring run result");
    assert!(
        result
            .contains("allow_failed_dependencies text, allow_failed_dependency_indices integer[]"),
        "{result}"
    );
    assert!(!result.contains("allow_failed_deps"), "{result}");
}

/// The tables that migration 1039 creates.
const RUN_ACTION_RECORDS_TABLES: [&str; 2] = ["horsies_run_actions", "horsies_graph_node_actions"];

/// Migration 1039 is the newest link of the chain: it publishes no reader,
/// declares no index step, admits no client family, takes the exclusive lock
/// (CHECKs validated on two existing tables, an index built on
/// `horsies_runs`, the cancelled runs written), and its checksum is SHA-384
/// of its file. Its text names no schema and holds no transaction control.
/// At the top level it creates the two action tables and drops no table,
/// inserts and deletes no row, writes only `horsies_runs` (the cancel policy
/// of the cancelled runs), replaces `horsies_run_cancel` in place, and drops
/// the five start functions and creates each again with the action slot.
/// The file list of the harnesses ends with this file.
#[test]
fn the_run_action_records_is_the_newest_migration() {
    let chain = embedded_migrations();
    let (version, name, text) = *LATER_MIGRATION_FILES
        .last()
        .expect("the chain has migrations after the baseline");
    let migration = chain.last().expect("the chain is not empty");
    assert_eq!(chain.len(), LATER_MIGRATION_FILES.len() + 1);
    assert_eq!(chain.len() - 1, advance_self_healing_position() + 15);
    assert_eq!(version, RUN_ACTION_RECORDS_MIGRATION_VERSION);
    assert_eq!(migration.version, 1039);
    assert_eq!(migration.description, "run action records");
    assert_eq!(migration.locking, MigrationLocking::Exclusive);
    assert_eq!(migration.contract, ContractChange::NeedsAdvance);
    assert!(migration.admitted_families.is_empty());
    for own in [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ] {
        assert_eq!(
            family_row_at(chain, chain.len() - 1, own),
            FamilyRow::NotWritten
        );
    }
    assert_eq!(migration.readers, ReaderPublication::NotPublished);
    assert!(migration.exact_indexes.is_empty());
    assert!(migration.retired_indexes.is_empty());
    assert_eq!(migration.script.sql(), text);
    assert_eq!(
        migration.checksum.as_slice(),
        Sha384::digest(text.as_bytes()).as_slice()
    );
    assert_eq!(
        expected_schema_version(),
        RUN_ACTION_RECORDS_MIGRATION_VERSION
    );
    assert!(
        !text.contains("public."),
        "the migration names the public schema"
    );
    let mut created_tables: Vec<&str> = Vec::new();
    for statement in top_level_lines(text) {
        let upper = statement.to_uppercase();
        assert!(
            !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"].contains(&upper.as_str()),
            "the migration holds transaction control: {statement}"
        );
        for refused in ["DROP TABLE", "INSERT ", "DELETE "] {
            assert!(
                !upper.starts_with(refused),
                "the migration drops a table or inserts or deletes rows: {statement}"
            );
        }
        if upper.starts_with("UPDATE ") {
            assert_eq!(statement, "UPDATE horsies_runs", "the one write");
        }
        if let Some(rest) = statement.strip_prefix("CREATE TABLE ") {
            created_tables.push(rest.trim_end_matches(" ("));
        }
    }
    assert_eq!(created_tables, RUN_ACTION_RECORDS_TABLES);
    assert_eq!(
        function_names(text, "CREATE OR REPLACE FUNCTION "),
        ["horsies_run_cancel"]
    );
    let mut expected: Vec<&str> = ALLOW_FAILED_ONLY_START_FUNCTIONS.to_vec();
    expected.sort_unstable();
    for (statement, kind) in [
        ("DROP FUNCTION ", "dropped"),
        ("CREATE FUNCTION ", "created"),
    ] {
        let mut names = function_names(text, statement);
        names.sort_unstable();
        assert_eq!(names, expected, "the {kind} functions");
    }
    let files = migration_sql_file_texts();
    assert_eq!(
        files.len(),
        BASELINE_SQL_FILE_TEXTS.len() + LATER_MIGRATION_FILES.len()
    );
    assert_eq!(files.last(), Some(&(version, name, text)));
}

/// The run rows that a database settled at the line before this build's
/// holds: a top-level workflow in each of the seven stored states; eight
/// nodes of the RUNNING workflow, one in each node state, node 1 with
/// failed dependencies allowed and node 7 a sub-workflow node; two run
/// events and three node events of it; a pending record and a quarantine
/// record of node 5, a pending record of node 4; and a recovery failure.
const RUN_ROWS_BEFORE_THE_RUN_TABLES: &str = "
INSERT INTO horsies_workflows (
    id, name, definition_key, status, on_error, output_task_index, success_policy, result, error,
    parent_workflow_id, parent_task_index, root_workflow_id, depth, sent_at, created_at, started_at,
    completed_at, updated_at, trace_carrier, trace_id, command_fingerprint_version, command_fingerprint
)
SELECT s.id::uuid, 'line2.' || lower(s.status), NULL, s.status, 'fail', NULL, NULL, NULL, NULL,
       NULL, NULL, s.id::uuid, 0, now(), now(), now(),
       CASE WHEN s.status IN ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED') THEN now() END, now(), NULL, NULL,
       NULL, NULL
FROM (VALUES
    ('00000000-0000-4000-8000-00000000c001', 'PENDING'),
    ('00000000-0000-4000-8000-00000000c002', 'RUNNING'),
    ('00000000-0000-4000-8000-00000000c003', 'PAUSED'),
    ('00000000-0000-4000-8000-00000000c004', 'COMPLETED'),
    ('00000000-0000-4000-8000-00000000c005', 'FAILED'),
    ('00000000-0000-4000-8000-00000000c006', 'CANCELLED'),
    ('00000000-0000-4000-8000-00000000c007', 'EXPIRED')
) AS s(id, status);
INSERT INTO horsies_workflow_tasks (
    id, workflow_id, task_index, node_id, task_name, input, queue_name, priority, dependencies, args_from,
    workflow_ctx_from, allow_failed_deps, join_type, min_success, task_options, max_retries, execution,
    good_until, retention_class_key, downstream_subworkflow, status, task_id, is_subworkflow, sub_workflow_id,
    sub_workflow_name, sub_definition_key, sub_workflow_params, sub_workflow_summary, result, error,
    created_at, started_at, completed_at
)
SELECT ('00000000-0000-4000-8000-00000000c1' || lpad(n.position::text, 2, '0'))::uuid,
       '00000000-0000-4000-8000-00000000c002', n.position, 'n' || n.position, 'line2.task', '{}', 'default', 50,
       '{}', NULL, NULL, n.position = 1, 'all', NULL, NULL,
       CASE WHEN n.sub THEN NULL ELSE 0 END, CASE WHEN n.sub THEN NULL ELSE 'ISOLATED' END, NULL,
       CASE WHEN n.sub THEN NULL ELSE 'forever' END, 'NONE', n.status, NULL, n.sub, NULL,
       CASE WHEN n.sub THEN 'line2.child' END, NULL, CASE WHEN n.sub THEN 'NOT_GIVEN' END, NULL, NULL, NULL,
       now(), NULL, NULL
FROM (VALUES
    (0, 'PENDING', FALSE), (1, 'READY', FALSE), (2, 'ENQUEUED', FALSE), (3, 'RUNNING', FALSE),
    (4, 'COMPLETED', FALSE), (5, 'FAILED', FALSE), (6, 'SKIPPED', FALSE), (7, 'PENDING', TRUE)
) AS n(position, status, sub);
INSERT INTO horsies_workflow_events (
    workflow_id, event_id, event_kind, occurred_at, workflow_node_row_id, task_id, history_class,
    terminalization_kind
) VALUES
    ('00000000-0000-4000-8000-00000000c002', nextval('horsies_workflow_event_id'), 'WORKFLOW_PAUSED', now(),
     NULL, NULL, NULL, NULL),
    ('00000000-0000-4000-8000-00000000c002', nextval('horsies_workflow_event_id'), 'WORKFLOW_RESUMED', now(),
     NULL, NULL, NULL, NULL),
    ('00000000-0000-4000-8000-00000000c002', nextval('horsies_workflow_event_id'), 'NODE_READY', now(),
     '00000000-0000-4000-8000-00000000c101', NULL, NULL, NULL),
    ('00000000-0000-4000-8000-00000000c002', nextval('horsies_workflow_event_id'), 'NODE_ENQUEUED', now(),
     '00000000-0000-4000-8000-00000000c102', NULL, NULL, NULL),
    ('00000000-0000-4000-8000-00000000c002', nextval('horsies_workflow_event_id'), 'TASK_MOVED', now(),
     '00000000-0000-4000-8000-00000000c104', '00000000-0000-4000-8000-00000000c204', 'forever',
     'COMPLETE_LOCKED');
INSERT INTO horsies_workflow_phase2_quarantine (
    task_id, workflow_id, workflow_node_row_id, terminalization_kind, terminal_at, retention_class_key,
    history_schema_version, result_envelope_version, result_payload, result_digest, quarantined_at
) VALUES (
    '00000000-0000-4000-8000-00000000c205', '00000000-0000-4000-8000-00000000c002',
    '00000000-0000-4000-8000-00000000c105', 'FAIL_RUNNING', now(), 'forever', 1, 1, convert_to('{}', 'UTF8'),
    sha256(convert_to('{}', 'UTF8')), now()
);
INSERT INTO horsies_workflow_phase2_pending (
    task_id, workflow_id, workflow_node_row_id, terminalization_kind, recovery_source, history_class,
    history_anchor, history_schema_version, result_digest, quarantine_task_id, created_at, attempt_count,
    last_attempt_at, last_failure_class
) VALUES
    ('00000000-0000-4000-8000-00000000c204', '00000000-0000-4000-8000-00000000c002',
     '00000000-0000-4000-8000-00000000c104', 'COMPLETE_LOCKED', 'HISTORY', 'forever', now(), 1,
     sha256(convert_to('{}', 'UTF8')), NULL, now(), 0, NULL, NULL),
    ('00000000-0000-4000-8000-00000000c205', '00000000-0000-4000-8000-00000000c002',
     '00000000-0000-4000-8000-00000000c105', 'FAIL_RUNNING', 'QUARANTINE', NULL, NULL, 1,
     sha256(convert_to('{}', 'UTF8')), '00000000-0000-4000-8000-00000000c205', now(), 0, NULL, NULL);
INSERT INTO horsies_workflow_recovery_failures (
    workflow_id, failed_passes, last_pass_id, first_failed_at, last_failed_at, last_case, last_task_index,
    last_error_type
) VALUES (
    '00000000-0000-4000-8000-00000000c002', 1, '00000000-0000-4000-8000-00000000c301', now(), now(),
    'pending_terminal_deps', 0, 'WorkflowNotFound'
);
";

/// The value of the first column of each row of `query`, as text.
async fn first_column_texts(database: &MigrationTestDatabase, query: &str) -> Vec<String> {
    database
        .client()
        .query(query, &[])
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"))
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// A database settled at the line before this build's that holds run rows
/// gets the run-tables migration through an advance. Each run is a GRAPH
/// run whose graph is built: PENDING and RUNNING become ACTIVE, and no run
/// holds a blocked reason, a detail, an intended end, a run key, a start
/// input or a concurrency scope. Each node keeps its state; the boolean
/// failure tolerance maps true to ALL and false to NONE, and the node
/// holds no new fact. The pause and the resume events become RUN_PAUSED
/// and RUN_RESUMED with the run-level link kept; the node events keep no
/// link. Each phase-2 record is of origin GRAPH_NODE with its node row.
/// Every CHECK and foreign key of the six tables is validated, the link
/// is a plain column under its ON DELETE CASCADE key, and the partial
/// indexes keep their predicates.
#[tokio::test]
async fn a_database_before_the_run_tables_gets_its_rows_mapped_to_the_run_facts() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(
            ClientFamily::Rust,
            position_of_version(RELEASE_LINE_START_MIGRATION_VERSION),
        )
        .await;
    database.execute(RUN_ROWS_BEFORE_THE_RUN_TABLES).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the run-tables migration over the run rows");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT name || ' ' || status || ' ' || form || ' ' || build_stage || ' '
                 || num_nonnulls(blocked_reason, blocked_detail, intended_end, run_key, start_input,
                                 start_input_digest, concurrency_scope)
             FROM horsies_runs ORDER BY name",
        )
        .await,
        [
            "line2.cancelled CANCELLED GRAPH BUILT 0",
            "line2.completed COMPLETED GRAPH BUILT 0",
            "line2.expired EXPIRED GRAPH BUILT 0",
            "line2.failed FAILED GRAPH BUILT 0",
            "line2.paused PAUSED GRAPH BUILT 0",
            "line2.pending ACTIVE GRAPH BUILT 0",
            "line2.running ACTIVE GRAPH BUILT 0",
        ],
    );
    assert_eq!(
        first_column_texts(
            &database,
            "SELECT node_index || ' ' || status || ' ' || node_kind || ' ' || allow_failed_dependencies || ' '
                 || num_nonnulls(allow_failed_dependency_indices, publish_status_key, sleep_duration,
                                 sleep_until, signal_type, signal_timeout)
             FROM horsies_graph_nodes ORDER BY node_index",
        )
        .await,
        [
            "0 PENDING TASK NONE 0",
            "1 READY TASK ALL 0",
            "2 ENQUEUED TASK NONE 0",
            "3 RUNNING TASK NONE 0",
            "4 COMPLETED TASK NONE 0",
            "5 FAILED TASK NONE 0",
            "6 SKIPPED TASK NONE 0",
            "7 PENDING CHILD_GRAPH NONE 0",
        ],
    );
    assert_eq!(
        first_column_texts(
            &database,
            "SELECT event_kind || ' ' || (run_level_run_id IS NOT DISTINCT FROM run_id)::text || ' '
                 || (run_level_run_id IS NULL)::text || ' '
                 || num_nonnulls(blocked_reason, operator_reason, signal_dedup_key, status_key)
             FROM horsies_run_events ORDER BY event_id",
        )
        .await,
        [
            "RUN_PAUSED true false 0",
            "RUN_RESUMED true false 0",
            "NODE_READY false true 0",
            "NODE_ENQUEUED false true 0",
            "TASK_MOVED false true 0",
        ],
    );
    assert_eq!(
        first_column_texts(
            &database,
            "SELECT 'pending ' || task_origin || ' ' || (graph_node_row_id IS NOT NULL)::text
             FROM horsies_run_phase2_pending
             UNION ALL
             SELECT 'quarantine ' || task_origin || ' ' || (graph_node_row_id IS NOT NULL)::text
             FROM horsies_run_phase2_quarantine
             ORDER BY 1",
        )
        .await,
        [
            "pending GRAPH_NODE true",
            "pending GRAPH_NODE true",
            "quarantine GRAPH_NODE true",
        ],
    );
    assert_eq!(
        first_column_texts(
            &database,
            "SELECT conrelid::regclass::text || ' ' || conname FROM pg_constraint
             WHERE conrelid IN (
                 'horsies_runs'::regclass, 'horsies_graph_nodes'::regclass, 'horsies_run_events'::regclass,
                 'horsies_run_phase2_pending'::regclass, 'horsies_run_phase2_quarantine'::regclass,
                 'horsies_run_recovery_failures'::regclass
             )
               AND contype IN ('c', 'f') AND NOT convalidated
             ORDER BY 1",
        )
        .await,
        Vec::<String>::new(),
        "every CHECK and foreign key of the run tables is validated",
    );
    assert_eq!(
        first_column_texts(
            &database,
            "SELECT a.attgenerated::text || ' ' || pg_get_constraintdef(c.oid)
             FROM pg_attribute AS a
             JOIN pg_constraint AS c
               ON c.conrelid = a.attrelid AND c.conname = 'horsies_run_events_run_fkey'
             WHERE a.attrelid = 'horsies_run_events'::regclass AND a.attname = 'run_level_run_id'",
        )
        .await,
        [" FOREIGN KEY (run_level_run_id) REFERENCES horsies_runs(id) ON DELETE CASCADE"],
    );
    assert_eq!(
        first_column_texts(
            &database,
            "SELECT i.indexrelid::regclass::text || ' ' || pg_get_expr(i.indpred, i.indrelid)
             FROM pg_index AS i
             WHERE i.indexrelid IN (
                 'idx_horsies_runs_active_graph_recovery_scan'::regclass,
                 'horsies_run_events_run_idx'::regclass,
                 'horsies_run_phase2_pending_run_idx'::regclass,
                 'horsies_run_phase2_quarantine_run_idx'::regclass
             )
             ORDER BY 1",
        )
        .await,
        [
            "horsies_run_events_run_idx (run_level_run_id IS NOT NULL)",
            "horsies_run_phase2_pending_run_idx (graph_node_row_id IS NULL)",
            "horsies_run_phase2_quarantine_run_idx (graph_node_row_id IS NULL)",
            "idx_horsies_runs_active_graph_recovery_scan ((status = 'ACTIVE'::text) AND (form = 'GRAPH'::text))",
        ],
    );
    assert_eq!(
        first_column_texts(
            &database,
            "SELECT conrelid::regclass::text || ' ' || confrelid::regclass::text FROM pg_constraint
             WHERE contype = 'f'
               AND conrelid IN ('horsies_run_phase2_pending'::regclass, 'horsies_run_phase2_quarantine'::regclass)
             ORDER BY 1",
        )
        .await,
        [
            "horsies_run_phase2_pending horsies_graph_nodes",
            "horsies_run_phase2_pending horsies_run_phase2_quarantine",
            "horsies_run_phase2_quarantine horsies_graph_nodes",
        ],
        "a phase-2 record with no node row has no key to the run row",
    );
    database.drop().await;
}

/// The definition of `function` in `text`: from its `CREATE FUNCTION` or
/// `CREATE OR REPLACE FUNCTION` header to the line `terminator` that ends
/// its body (included), or `None` when `text` does not define it.
fn function_definition<'t>(text: &'t str, function: &str, terminator: &str) -> Option<&'t str> {
    let start = [
        format!("\nCREATE FUNCTION {function}("),
        format!("\nCREATE OR REPLACE FUNCTION {function}("),
    ]
    .iter()
    .find_map(|header| text.find(header.as_str()))?
        + 1;
    let length = text[start..]
        .find(&format!("\n{terminator}\n"))
        .expect("the definition ends with its terminator line")
        + 1
        + terminator.len();
    Some(&text[start..start + length])
}

/// The lines of `old` that `new` does not keep and the lines of `new` that
/// `old` does not have, by a longest common subsequence of the lines. Pure.
fn changed_lines<'t>(old: &'t str, new: &'t str) -> (Vec<&'t str>, Vec<&'t str>) {
    let old: Vec<&str> = old.lines().collect();
    let new: Vec<&str> = new.lines().collect();
    // kept[i][j]: the longest common subsequence of old[i..] and new[j..].
    let mut kept = vec![vec![0_usize; new.len() + 1]; old.len() + 1];
    for i in (0..old.len()).rev() {
        for j in (0..new.len()).rev() {
            kept[i][j] = match old[i] == new[j] {
                true => kept[i + 1][j + 1] + 1,
                false => kept[i + 1][j].max(kept[i][j + 1]),
            };
        }
    }
    let (mut removed, mut added) = (Vec::new(), Vec::new());
    let (mut i, mut j) = (0, 0);
    while i < old.len() && j < new.len() {
        match (old[i] == new[j], kept[i + 1][j] >= kept[i][j + 1]) {
            (true, _) => {
                i += 1;
                j += 1;
            }
            (false, true) => {
                removed.push(old[i]);
                i += 1;
            }
            (false, false) => {
                added.push(new[j]);
                j += 1;
            }
        }
    }
    removed.extend_from_slice(&old[i..]);
    added.extend_from_slice(&new[j..]);
    (removed, added)
}

/// The definition of `function` before migration 1031 (the newest earlier
/// file that defines it) and in migration 1031.
fn definitions_around_1031(function: &str, terminator: &str) -> (&'static str, &'static str) {
    let files = migration_sql_file_texts();
    let position = files
        .iter()
        .position(|(version, _name, _text)| {
            *version == HISTORY_READERS_REFUSE_A_MISSING_LEAF_MIGRATION_VERSION
        })
        .expect("migration 1031 is a file of the chain");
    let (earlier, from_1031) = files.split_at(position);
    let previous = earlier
        .iter()
        .rev()
        .find_map(|(_version, _name, text)| function_definition(text, function, terminator))
        .expect("an earlier file defines the function");
    let replaced = function_definition(from_1031[0].2, function, terminator)
        .expect("migration 1031 defines it");
    (previous, replaced)
}

/// Each function that migration 1031 re-creates differs from its previous
/// definition in the chain only by the intended lines. The renderer: the
/// header becomes `CREATE OR REPLACE`; the history section opens a block
/// (`BEGIN`) after its format string opens, so the live probe stays before
/// it; the block ends with the handler of `undefined_table` that raises
/// `55H01`; the format takes the reader signature as its fourth argument.
/// The stamp: the header, and renderer version 2 becomes 3.
#[test]
fn migration_1031_changes_only_the_intended_lines_of_each_function() {
    let (previous, replaced) =
        definitions_around_1031("horsies_render_history_reader", "$renderer$;");
    let (removed, added) = changed_lines(previous, replaced);
    assert_eq!(
        removed,
        [
            "CREATE FUNCTION horsies_render_history_reader(p_reader text) RETURNS text",
            "    END IF;$section$,",
            "            v_pruned, COALESCE(v_fallback, ''), v_any_id",
        ]
    );
    assert_eq!(
        added,
        [
            "CREATE OR REPLACE FUNCTION horsies_render_history_reader(p_reader text) RETURNS text",
            "    BEGIN",
            "    END IF;",
            "    EXCEPTION WHEN undefined_table THEN",
            "        RAISE EXCEPTION 'history leaf missing: %s probes a leaf whose relation does not exist'",
            "            USING ERRCODE = '55H01', DETAIL = SQLERRM,",
            "                HINT = 'The next coverage pass creates the leaf again or publishes the readers without it.';",
            "    END;$section$,",
            "            v_pruned, COALESCE(v_fallback, ''), v_any_id,",
            "            (SELECT s.signature FROM horsies_history_reader_signatures() AS s WHERE s.reader = p_reader)",
        ]
    );
    assert_eq!(
        replaced
            .matches("            $section$\n    BEGIN\n    v_birth_at := horsies_uuid7_birth(p_task_id);")
            .count(),
        1,
        "the block opens at the start of the history section, after the live probe"
    );
    assert_eq!(
        replaced.matches("\nBEGIN%s%s\n    %s\nEND\n").count(),
        1,
        "the reader body is the live probe, the history section, then the absence"
    );

    let (previous, replaced) = definitions_around_1031("horsies_history_reader_stamp", "$$;");
    let (removed, added) = changed_lines(previous, replaced);
    assert_eq!(
        removed,
        [
            "CREATE FUNCTION horsies_history_reader_stamp() RETURNS text",
            "    SELECT 'horsies:manifest:2:' || encode(sha256(convert_to(COALESCE(",
        ]
    );
    assert_eq!(
        added,
        [
            "CREATE OR REPLACE FUNCTION horsies_history_reader_stamp() RETURNS text",
            "    SELECT 'horsies:manifest:3:' || encode(sha256(convert_to(COALESCE(",
        ]
    );
}

/// The stamp of each published reader, by its signature.
async fn reader_stamps(database: &MigrationTestDatabase) -> Vec<String> {
    database
        .client()
        .query(
            "SELECT COALESCE(obj_description(to_regprocedure(s.signature), 'pg_proc'), '-') \
             FROM horsies_history_reader_signatures() AS s ORDER BY s.signature",
            &[],
        )
        .await
        .expect("read the reader stamps")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The SQLSTATE of one guard call of a new id, or `OK`.
async fn guard_sqlstate(database: &MigrationTestDatabase) -> String {
    match database
        .client()
        .query_one(
            "SELECT horsies_task_history_duplicate_staged(gen_random_uuid())",
            &[],
        )
        .await
    {
        Ok(_row) => "OK".to_owned(),
        Err(error) => error.code().map_or_else(
            || format!("no SQLSTATE: {error}"),
            |code| code.code().to_owned(),
        ),
    }
}

/// An upgrade from the last migration of the line before this build's through
/// migration 1031, with readers of renderer version 2 that name a leaf:
/// migration 1031 publishes the readers in its transaction, so right after
/// it, before any coverage pass, each reader carries version 3, and a leaf
/// dropped out of band then is refused with `55H01`, where the readers of
/// version 2 failed with `42P01`. The upgrade stops at 1031: later
/// migrations of the advance publish the readers again, and a test through
/// them would not see a 1031 that publishes nothing.
#[tokio::test]
async fn an_upgrade_to_1031_publishes_readers_that_refuse_a_missing_leaf() {
    let database = MigrationTestDatabase::create().await;
    const {
        assert!(
            RELEASE_LINE_START_MIGRATION_VERSION
                < HISTORY_READERS_REFUSE_A_MISSING_LEAF_MIGRATION_VERSION
        );
    }
    database
        .install_first_migrations(
            ClientFamily::Rust,
            position_of_version(RELEASE_LINE_START_MIGRATION_VERSION),
        )
        .await;
    database
        .client()
        .batch_execute(
            "SELECT * FROM horsies_register_retention_classes('{7}', 6::smallint); \
             SELECT * FROM horsies_create_history_leaf('standard_7d', \
                 date_trunc('day', now(), 'UTC') + interval '1 day'); \
             SELECT * FROM horsies_create_history_leaf('standard_7d', \
                 date_trunc('day', now(), 'UTC') + interval '2 days');",
        )
        .await
        .expect("create two leaves and publish the readers of version 2");
    let before = reader_stamps(&database).await;
    assert_eq!(before.len(), 4);
    assert!(
        before
            .iter()
            .all(|stamp| stamp.starts_with("horsies:manifest:2:")),
        "{before:?}"
    );
    database
        .client()
        .batch_execute(
            "DO $$ BEGIN EXECUTE format('DROP TABLE %I', horsies_history_leaf_name('standard_7d', \
                 date_trunc('day', now(), 'UTC') + interval '1 day')); END $$",
        )
        .await
        .expect("drop a leaf under the readers of version 2");
    assert_eq!(guard_sqlstate(&database).await, "42P01");

    database
        .apply_embedded(
            ClientFamily::Rust,
            position_of_version(RELEASE_LINE_START_MIGRATION_VERSION),
            position_of_version(HISTORY_READERS_REFUSE_A_MISSING_LEAF_MIGRATION_VERSION) + 1,
        )
        .await;

    let after = reader_stamps(&database).await;
    assert!(
        after
            .iter()
            .all(|stamp| stamp.starts_with("horsies:manifest:3:")),
        "{after:?}"
    );
    assert_eq!(
        guard_sqlstate(&database).await,
        "OK",
        "the publication of the migration leaves out the leaf that was already gone"
    );
    database
        .client()
        .batch_execute(
            "DO $$ BEGIN EXECUTE format('DROP TABLE %I', horsies_history_leaf_name('standard_7d', \
                 date_trunc('day', now(), 'UTC') + interval '2 days')); END $$",
        )
        .await
        .expect("drop a leaf under the readers of version 3");
    assert_eq!(guard_sqlstate(&database).await, "55H01");
    database.drop().await;
}

/// Rows of a database before the run tables that store built-in codes with
/// their old text: a run result and run errors, a node result with a child
/// summary, node retry lists and a quarantine record that a pending record
/// names by its digest. Beside them: a user key that ends in the code key, a
/// built-in code that keeps its text, a retry list with no old code, and an
/// old code text that is a plain value.
const STORED_CODES_BEFORE_THE_RUN_TABLES: &str = r#"
INSERT INTO horsies_workflows (
    id, name, definition_key, status, on_error, output_task_index, success_policy, result, error,
    parent_workflow_id, parent_task_index, root_workflow_id, depth, sent_at, created_at, started_at,
    completed_at, updated_at, trace_carrier, trace_id, command_fingerprint_version, command_fingerprint
)
SELECT s.id::uuid, s.name, NULL, s.status, 'fail', NULL, NULL, s.result, s.error, NULL, NULL, s.id::uuid, 0,
       now(), now(), now(), now(), now(), NULL, NULL, NULL, NULL
FROM (VALUES
    ('00000000-0000-4000-8000-00000000e001', 'codes.failed', 'FAILED',
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_OUTPUT_SKIPPED"},"data":{"output_task_index":0},"message":"m"}}',
     '{"error_code":{"__builtin_task_code__":"WORKFLOW_SUCCESS_CASE_NOT_MET"},"message":"m","data":null}'),
    ('00000000-0000-4000-8000-00000000e002', 'codes.completed', 'COMPLETED',
     '{"__h_task_result__":true,"ok":{"x\"__builtin_task_code__":"WORKFLOW_FAILED"},"err":null}', NULL),
    ('00000000-0000-4000-8000-00000000e003', 'codes.expired', 'EXPIRED', NULL,
     '{"error_code":{"__builtin_task_code__":"WORKFLOW_EXPIRED"},"message":"m","data":{"policy":"p"}}'),
    ('00000000-0000-4000-8000-00000000e004', 'codes.kept', 'FAILED', NULL,
     '{"error_code":{"__builtin_task_code__":"UNHANDLED_EXCEPTION"},"message":"m","data":null}')
) AS s(id, name, status, result, error);
INSERT INTO horsies_workflow_tasks (
    id, workflow_id, task_index, node_id, task_name, input, queue_name, priority, dependencies, args_from,
    workflow_ctx_from, allow_failed_deps, join_type, min_success, task_options, max_retries, execution,
    good_until, retention_class_key, downstream_subworkflow, status, task_id, is_subworkflow, sub_workflow_id,
    sub_workflow_name, sub_definition_key, sub_workflow_params, sub_workflow_summary, result, error,
    created_at, started_at, completed_at
)
SELECT ('00000000-0000-4000-8000-00000000e1' || lpad(n.position::text, 2, '0'))::uuid,
       '00000000-0000-4000-8000-00000000e001', n.position, 'n' || n.position, 'codes.task', '{}', 'default', 50,
       '{}', NULL, NULL, FALSE, 'all', NULL, n.options, 0, 'ISOLATED', NULL, 'forever', 'NONE', n.status, NULL,
       FALSE, NULL, NULL, NULL, NULL, NULL, n.result, NULL, now(), NULL, NULL
FROM (VALUES
    (0, 'FAILED', NULL,
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"SUB_WORKFLOW_FAILED"},"data":null,"message":"m","sub_workflow_id":"00000000-0000-4000-8000-00000000e00a","sub_workflow_summary":{"status":"FAILED","output":null,"total_nodes":1,"completed_nodes":0,"failed_nodes":1,"skipped_nodes":0,"error_summary":"m"}}}'),
    (1, 'PENDING', '{"retry_policy":{"max_retries":1,"intervals_seconds":[1],"retry_for":["WORKFLOW_FAILED","TASK_EXCEPTION","SUBWORKFLOW_LOAD_FAILED"]},"timeout_ms":null}', NULL),
    (2, 'PENDING', '{"retry_policy":{"max_retries":1,"intervals_seconds":[1],"retry_for":["TASK_EXCEPTION"]},"note":"WORKFLOW_FAILED"}', NULL),
    (3, 'FAILED', NULL,
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_RECOVERY_LIMIT_REACHED"},"data":{"case":"x"},"message":"m"}}'),
    (4, 'COMPLETED', NULL, '{"__h_task_result__":true,"ok":"WORKFLOW_FAILED","err":null}')
) AS n(position, status, options, result);
INSERT INTO horsies_workflow_phase2_quarantine (
    task_id, workflow_id, workflow_node_row_id, terminalization_kind, terminal_at, retention_class_key,
    history_schema_version, result_envelope_version, result_payload, result_digest, quarantined_at
)
SELECT q.id::uuid, '00000000-0000-4000-8000-00000000e001', q.node::uuid, 'FAIL_RUNNING', now(), 'forever', 1, 1,
       convert_to(q.payload, 'UTF8'), sha256(convert_to(q.payload, 'UTF8')), now()
FROM (VALUES
    ('00000000-0000-4000-8000-00000000e200', '00000000-0000-4000-8000-00000000e100',
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_ENQUEUE_FAILED"},"data":null,"message":"m"}}'),
    ('00000000-0000-4000-8000-00000000e203', '00000000-0000-4000-8000-00000000e103',
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"TASK_EXCEPTION"},"data":null,"message":"m"}}')
) AS q(id, node, payload);
INSERT INTO horsies_workflow_phase2_pending (
    task_id, workflow_id, workflow_node_row_id, terminalization_kind, recovery_source, history_class,
    history_anchor, history_schema_version, result_digest, quarantine_task_id, created_at, attempt_count,
    last_attempt_at, last_failure_class
)
SELECT q.task_id, q.workflow_id, q.workflow_node_row_id, 'FAIL_RUNNING', 'QUARANTINE', NULL, NULL, 1,
       q.result_digest, q.task_id, now(), 0, NULL, NULL
FROM horsies_workflow_phase2_quarantine AS q;
"#;

/// Rows of a database before the run tables that store a custom code with
/// the new text of a renamed built-in code at each place that the
/// custom-code check reads, once each: the plain error_code of a run result,
/// a run error, a node result (inside the ok value), a node retry list, a
/// task input, a task retry list, an attempt, a quarantine record, and in
/// the history the code column, the result, an attempt archive of version 1
/// and of version 2, and the retry list of a stored rerun input; and an
/// attempt archive of version 3, which the check does not read. Beside
/// them: a built-in code object with an old text, a new code text in a
/// message and as a plain value, a data key named error_code, and an
/// escaped NUL in a stored JSON text. The rows hold only the columns of
/// migration 1009, the end of the chain of 0.8.2.
const CUSTOM_CODES_BEFORE_THE_RUN_TABLES: &str = r#"
INSERT INTO horsies_workflows (
    id, name, definition_key, status, on_error, output_task_index, success_policy, result, error,
    parent_workflow_id, parent_task_index, root_workflow_id, depth, sent_at, created_at, started_at,
    completed_at, updated_at, trace_carrier, trace_id, command_fingerprint_version, command_fingerprint
) VALUES (
    '00000000-0000-4000-8000-00000000d001', 'custom.failed', NULL, 'FAILED', 'fail', NULL, NULL,
    '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":"RUN_PAUSED","data":{"error_code":"RUN_FAILED"},"message":"m"}}',
    '{"error_code":"RUN_FAILED","message":"m","data":{"note":"\u0000"}}',
    NULL, NULL, '00000000-0000-4000-8000-00000000d001', 0, now(), now(), now(), now(), now(), NULL, NULL, NULL, NULL
);
INSERT INTO horsies_workflow_tasks (
    id, workflow_id, task_index, node_id, task_name, input, queue_name, priority, dependencies, args_from,
    workflow_ctx_from, allow_failed_deps, join_type, min_success, task_options, max_retries, execution,
    good_until, retention_class_key, downstream_subworkflow, status, task_id, is_subworkflow, sub_workflow_id,
    sub_workflow_name, sub_definition_key, sub_workflow_params, sub_workflow_summary, result, error,
    created_at, started_at, completed_at
)
SELECT ('00000000-0000-4000-8000-00000000d1' || lpad(n.position::text, 2, '0'))::uuid,
       '00000000-0000-4000-8000-00000000d001', n.position, 'n' || n.position, 'custom.task', '{}', 'default', 50,
       '{}', NULL, NULL, FALSE, 'all', NULL, n.options, 0, 'ISOLATED', NULL, 'forever', 'NONE', n.status, NULL,
       FALSE, NULL, NULL, NULL, NULL, NULL, n.result, NULL, now(), NULL, NULL
FROM (VALUES
    (0, 'COMPLETED', NULL,
     '{"__h_task_result__":true,"ok":{"child":{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":"CHILD_RUN_FAILED","data":null,"message":"m"}}},"err":null}'),
    (1, 'PENDING', '{"retry_policy":{"max_retries":1,"intervals_seconds":[1],"retry_for":["RUN_EXPIRED","TASK_EXCEPTION"]}}', NULL),
    (2, 'FAILED', NULL,
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_FAILED"},"data":null,"message":"m"}}')
) AS n(position, status, options, result);
INSERT INTO horsies_tasks (
    id, task_name, queue_name, priority, input, task_options, execution, retention_class_key, sent_at,
    created_at, command_fingerprint_version, command_fingerprint, idempotency_key_digest, status,
    enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at, started_at, finalizing_at,
    finalizing_by_worker_id, worker_pid, worker_hostname, worker_process_name, retry_count, max_retries,
    next_retry_at, good_until, is_workflow_task, updated_at, retain_rerun_input, rerun_of_task_id,
    rerun_root_task_id, trace_carrier, trace_id
) VALUES (
    '00000000-0000-4000-8000-00000000d201', 'custom.task', 'default', 100,
    '{"dep":{"__h_taskresult_envelope__":true,"source_task_name":"custom.dep","source_definition_key":null,"inner":{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":"RUN_CANCELLED","data":null,"message":"m"}}}}',
    '{"retry_policy":{"max_retries":2,"intervals_seconds":[1,1],"retry_for":["CHILD_GRAPH_LOAD_FAILED"]}}',
    'ISOLATED', 'forever', now(), now(), 1, sha256('custom'::bytea), NULL, 'PENDING',
    now(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 2, 2,
    NULL, NULL, FALSE, now(), FALSE, NULL, NULL, NULL, NULL
);
INSERT INTO horsies_task_attempts (
    task_id, attempt, outcome, will_retry, started_at, finished_at, error_code, error_message,
    failed_reason, worker_id, worker_hostname, worker_pid, worker_process_name
) VALUES
    ('00000000-0000-4000-8000-00000000d201', 1, 'FAILED', TRUE, now(), now(), 'RUN_START_INCOMPLETE', 'm',
     NULL, 'w', 'h', 1, 'p'),
    ('00000000-0000-4000-8000-00000000d201', 2, 'FAILED', TRUE, now(), now(), 'BOOM', 'RUN_FAILED', NULL, 'w', 'h',
     1, 'p');
INSERT INTO horsies_workflow_phase2_quarantine (
    task_id, workflow_id, workflow_node_row_id, terminalization_kind, terminal_at, retention_class_key,
    history_schema_version, result_envelope_version, result_payload, result_digest, quarantined_at
)
SELECT '00000000-0000-4000-8000-00000000d202', '00000000-0000-4000-8000-00000000d001',
       '00000000-0000-4000-8000-00000000d100', 'FAIL_RUNNING', now(), 'forever', 1, 1, p.payload, sha256(p.payload),
       now()
FROM (SELECT convert_to(
    '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":"RUN_NOT_FOUND","data":null,"message":"m"}}',
    'UTF8'
) AS payload) AS p;
INSERT INTO horsies_task_history (
    task_id, task_name, queue_name, priority, command_fingerprint_version, command_fingerprint,
    retention_class_key, is_workflow_task, workflow_id, rerun_of_task_id, rerun_root_task_id,
    sent_at, created_at, enqueued_at, claimed_at, started_at, good_until, terminal_at, status,
    terminalization_kind, retry_count, max_retries, last_claimed_worker_id, last_worker_hostname,
    last_worker_pid, last_worker_process_name, error_code, final_failed_reason, result_envelope_version,
    result_payload, result_digest, history_schema_version, attempt_archive_version, attempt_snapshot,
    attempt_snapshot_digest, rerun_input_disposition, rerun_input_version, rerun_input_digest, rerun_input_inline
)
SELECT h.id::uuid, 'custom.task', 'default', 100, 1, sha256('custom'::bytea), 'forever', FALSE, NULL, NULL, NULL,
       now(), now(), now(), now(), now(), NULL, now(), h.status, h.kind, 0, 0, 'w', 'h', 1, 'p', h.error_code,
       NULL, 1, h.payload, sha256(h.payload), 1, h.archive_version, h.snapshot, sha256(h.snapshot),
       h.disposition, h.rerun_version, sha256(h.rerun), h.rerun
FROM (VALUES
    ('00000000-0000-4000-8000-00000000d301', 'FAILED', 'FAIL_RUNNING', 'RUN_SUCCESS_CASE_NOT_MET',
     convert_to('{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":"RUN_SUCCESS_CASE_NOT_MET","data":null,"message":"m"}}', 'UTF8'),
     2::smallint,
     convert_to('[[[1,"FAILED",false,1,2,"RUN_OUTPUT_SKIPPED","RUN_FAILED in a message",null,"w","h",1,"p",1,null,null,null,null,null,null,null,null]],null]', 'UTF8'),
     'INLINE', 1::smallint,
     convert_to('{"input":{"note":"\u0000"},"options":{"retry_policy":{"max_retries":1,"intervals_seconds":[1],"retry_for":["RUN_RECOVERY_LIMIT_REACHED"]}}}', 'UTF8')),
    ('00000000-0000-4000-8000-00000000d302', 'COMPLETED', 'COMPLETE_LOCKED', NULL,
     convert_to('{"__h_task_result__":true,"ok":"RUN_FAILED","err":null}', 'UTF8'),
     1::smallint,
     convert_to('[[1,"FAILED",true,1,2,"CHILD_GRAPH_DEPTH_LIMIT_REACHED","m",null,"w","h",1,"p"],[2,"COMPLETED",false,1,2,null,null,null,"w","h",1,"p"]]', 'UTF8'),
     'NEVER_ELIGIBLE', NULL::smallint, NULL::bytea),
    ('00000000-0000-4000-8000-00000000d303', 'COMPLETED', 'COMPLETE_LOCKED', NULL,
     convert_to('{"__h_task_result__":true,"ok":1,"err":null}', 'UTF8'),
     3::smallint,
     convert_to('{"attempts":[[1,"FAILED",true,1,2,"RUN_FAILED","m"]]}', 'UTF8'),
     'NEVER_ELIGIBLE', NULL::smallint, NULL::bytea)
) AS h(id, status, kind, error_code, payload, archive_version, snapshot, disposition, rerun_version, rerun);
"#;

/// Each finding of the custom-code check in
/// [`CUSTOM_CODES_BEFORE_THE_RUN_TABLES`], in its order, as the refusal of
/// the run-table migration and the error of `horsies upgrade` write it.
const CUSTOM_CODES_FOUND: [&str; 14] = [
    "RUN_START_INCOMPLETE in horsies_task_attempts.error_code (1 rows)",
    "CHILD_GRAPH_DEPTH_LIMIT_REACHED in horsies_task_history.attempt_snapshot (1 rows)",
    "RUN_OUTPUT_SKIPPED in horsies_task_history.attempt_snapshot (1 rows)",
    "attempt archive version 3, which the check does not read, in \
     horsies_task_history.attempt_snapshot (1 rows)",
    "RUN_SUCCESS_CASE_NOT_MET in horsies_task_history.error_code (1 rows)",
    "RUN_RECOVERY_LIMIT_REACHED in horsies_task_history.rerun_input_inline (1 rows)",
    "RUN_SUCCESS_CASE_NOT_MET in horsies_task_history.result_payload (1 rows)",
    "RUN_CANCELLED in horsies_tasks.input (1 rows)",
    "CHILD_GRAPH_LOAD_FAILED in horsies_tasks.task_options (1 rows)",
    "RUN_NOT_FOUND in horsies_workflow_phase2_quarantine.result_payload (1 rows)",
    "CHILD_RUN_FAILED in horsies_workflow_tasks.result (1 rows)",
    "RUN_EXPIRED in horsies_workflow_tasks.task_options (1 rows)",
    "RUN_FAILED in horsies_workflows.error (1 rows)",
    "RUN_PAUSED in horsies_workflows.result (1 rows)",
];

/// The findings of an upgrade that the custom-code check ended, each as
/// its error text. Panics on any other end.
fn custom_code_findings_of(
    ended: Result<
        crate::broker::release_line::UpgradeOutcome,
        crate::broker::release_line::UpgradeError,
    >,
) -> Vec<String> {
    match ended {
        Err(crate::broker::release_line::UpgradeError::CustomCodeCheckRefused { findings }) => {
            findings.iter().map(ToString::to_string).collect()
        }
        other => panic!("expected the custom-code refusal, got {other:?}"),
    }
}

/// A database settled at the line before this build's, at its last
/// migration (before [`RELEASE_LINE_START_MIGRATION_VERSION`], so before the
/// run tables), that holds `rows`.
async fn database_before_the_run_tables_with(rows: &str) -> MigrationTestDatabase {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(
            ClientFamily::Rust,
            position_of_version(RELEASE_LINE_START_MIGRATION_VERSION),
        )
        .await;
    database.execute(rows).await;
    database
}

/// The server error with which the run-table migration in `stopped` was
/// refused. Asserts that the migration rolled back: the workflow tables
/// keep their names.
async fn run_tables_refusal(
    database: &MigrationTestDatabase,
    stopped: Result<(), SchemaInstallError>,
) -> tokio_postgres::error::DbError {
    let refusal = match stopped {
        Err(SchemaInstallError::InMigration {
            version,
            failure: StatementFailure::StatementRefused { cause, .. },
        }) if version == RUN_TABLES_MIGRATION_VERSION => cause.server_error().clone(),
        other => panic!("expected the refusal of the run-table migration, got {other:?}"),
    };
    assert!(relation_exists(database, "horsies_workflows").await);
    assert!(!relation_exists(database, "horsies_runs").await);
    refusal
}

/// The run-table migration writes the new text of each renamed built-in
/// code object of a run result and a run error, byte for byte in place. A
/// user key that ends in the code key, a built-in code that keeps its text
/// and a run with no code stay as they were.
#[tokio::test]
async fn the_run_tables_migration_writes_the_new_code_texts_of_the_runs() {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_RUN_TABLES).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the run-tables migration over the stored codes");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT r.name || ' ' || c.place || ' ' || coalesce(c.value, '-')
             FROM horsies_runs AS r
             CROSS JOIN LATERAL (VALUES ('result', r.result), ('error', r.error)) AS c(place, value)
             ORDER BY r.name, c.place DESC",
        )
        .await,
        [
            r#"codes.completed result {"__h_task_result__":true,"ok":{"x\"__builtin_task_code__":"WORKFLOW_FAILED"},"err":null}"#,
            "codes.completed error -",
            "codes.expired result -",
            r#"codes.expired error {"error_code":{"__builtin_task_code__":"RUN_EXPIRED"},"message":"m","data":{"policy":"p"}}"#,
            r#"codes.failed result {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"RUN_OUTPUT_SKIPPED"},"data":{"output_task_index":0},"message":"m"}}"#,
            r#"codes.failed error {"error_code":{"__builtin_task_code__":"RUN_SUCCESS_CASE_NOT_MET"},"message":"m","data":null}"#,
            "codes.kept result -",
            r#"codes.kept error {"error_code":{"__builtin_task_code__":"UNHANDLED_EXCEPTION"},"message":"m","data":null}"#,
        ],
    );
    database.drop().await;
}

/// The run-table migration writes the new text of each renamed built-in
/// code object of a node result (a child failure included) and of each
/// retry_for element of the node task options, in place. A retry
/// list with no old code, an old code text outside the retry list and an
/// old code text that is a plain value stay as they were.
#[tokio::test]
async fn the_run_tables_migration_writes_the_new_code_texts_of_the_nodes() {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_RUN_TABLES).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the run-tables migration over the stored codes");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT node_index || ' ' || coalesce(result, '-') || ' ' || coalesce(task_options, '-')
             FROM horsies_graph_nodes ORDER BY node_index",
        )
        .await,
        [
            r#"0 {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"CHILD_RUN_FAILED"},"data":null,"message":"m","child_run_id":"00000000-0000-4000-8000-00000000e00a","child_run_summary":{"status":"FAILED","output":null,"total_nodes":1,"completed_nodes":0,"failed_nodes":1,"skipped_nodes":0,"error_summary":"m"}}} -"#,
            r#"1 - {"retry_policy":{"max_retries":1,"intervals_seconds":[1],"retry_for":["RUN_FAILED","TASK_EXCEPTION","CHILD_GRAPH_LOAD_FAILED"]},"timeout_ms":null}"#,
            r#"2 - {"retry_policy":{"max_retries":1,"intervals_seconds":[1],"retry_for":["TASK_EXCEPTION"]},"note":"WORKFLOW_FAILED"}"#,
            r#"3 {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"RUN_RECOVERY_LIMIT_REACHED"},"data":{"case":"x"},"message":"m"}} -"#,
            r#"4 {"__h_task_result__":true,"ok":"WORKFLOW_FAILED","err":null} -"#,
        ],
    );
    database.drop().await;
}

/// The run-table migration writes the new code text into a quarantine
/// payload, its digest is the digest of the new payload, and the pending
/// record that names the quarantine record carries the same digest. A
/// quarantine payload with no old code keeps its bytes and its digest.
#[tokio::test]
async fn the_run_tables_migration_writes_the_new_code_texts_of_a_quarantine_record_and_its_digests()
{
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_RUN_TABLES).await;
    let digests_before = first_column_texts(
        &database,
        "SELECT task_id::text || ' ' || encode(result_digest, 'hex')
         FROM horsies_workflow_phase2_quarantine ORDER BY task_id",
    )
    .await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the run-tables migration over the stored codes");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT q.task_id::text || ' ' || convert_from(q.result_payload, 'UTF8') || ' '
                 || (q.result_digest = sha256(q.result_payload))::text || ' '
                 || (p.result_digest = q.result_digest)::text
             FROM horsies_run_phase2_quarantine AS q
             JOIN horsies_run_phase2_pending AS p ON p.quarantine_task_id = q.task_id
             ORDER BY q.task_id",
        )
        .await,
        [
            r#"00000000-0000-4000-8000-00000000e200 {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"RUN_ENQUEUE_FAILED"},"data":null,"message":"m"}} true true"#,
            r#"00000000-0000-4000-8000-00000000e203 {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"TASK_EXCEPTION"},"data":null,"message":"m"}} true true"#,
        ],
    );
    let digests_after = first_column_texts(
        &database,
        "SELECT task_id::text || ' ' || encode(result_digest, 'hex')
         FROM horsies_run_phase2_quarantine ORDER BY task_id",
    )
    .await;
    assert_ne!(digests_after[0], digests_before[0]);
    assert_eq!(digests_after[1], digests_before[1]);
    database.drop().await;
}

/// A built-in code object with an old text in a form that no writer writes
/// (white space inside the object) is left by the rewrite; the end check
/// of the run-table migration names its place and the migration rolls back.
#[tokio::test]
async fn an_old_code_text_that_the_rewrite_leaves_stops_the_run_tables_migration() {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_RUN_TABLES).await;
    database
        .execute(
            r#"UPDATE horsies_workflows
               SET error = '{"error_code":{ "__builtin_task_code__" : "WORKFLOW_FAILED" },"message":"m","data":null}'
               WHERE name = 'codes.kept'"#,
        )
        .await;

    let stopped = database.advance_install(ClientFamily::Rust).await;

    let refusal = run_tables_refusal(&database, stopped).await;
    assert_eq!(refusal.code(), &SqlState::DATA_EXCEPTION, "{refusal}");
    assert_eq!(
        refusal.message(),
        "a stored built-in code with its old text is left after the code rewrite: horsies_runs.error (1 rows)",
    );
    database.drop().await;
}

/// A node retry list with an old code text in a form that no writer writes
/// (white space after the separators) stops the run-table migration with
/// the node and the list, and the migration rolls back.
#[tokio::test]
async fn a_retry_list_not_in_the_compact_form_stops_the_run_tables_migration() {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_RUN_TABLES).await;
    database
        .execute(
            r#"UPDATE horsies_workflow_tasks
               SET task_options = '{"retry_policy": {"retry_for": ["WORKFLOW_FAILED"]}}'
               WHERE task_index = 2"#,
        )
        .await;

    let stopped = database.advance_install(ClientFamily::Rust).await;

    let refusal = run_tables_refusal(&database, stopped).await;
    assert_eq!(refusal.code(), &SqlState::DATA_EXCEPTION, "{refusal}");
    assert_eq!(
        refusal.message(),
        r#"the retry_for list of the node 00000000-0000-4000-8000-00000000e102 is not in the compact form that the code rewrite reads: ["WORKFLOW_FAILED"]"#,
    );
    database.drop().await;
}

/// A node retry list with an old code text and white space inside the
/// list, after a compact `"retry_for":`, stops the run-table migration: the
/// rebuild of the list with no change differs from the stored list, so a
/// rewrite would change bytes other than the code. The migration rolls
/// back.
#[tokio::test]
async fn a_retry_list_with_white_space_inside_it_stops_the_run_tables_migration() {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_RUN_TABLES).await;
    database
        .execute(
            r#"UPDATE horsies_workflow_tasks
               SET task_options = '{"retry_policy":{"retry_for":["WORKFLOW_FAILED", "TASK_EXCEPTION"]}}'
               WHERE task_index = 2"#,
        )
        .await;

    let stopped = database.advance_install(ClientFamily::Rust).await;

    let refusal = run_tables_refusal(&database, stopped).await;
    assert_eq!(refusal.code(), &SqlState::DATA_EXCEPTION, "{refusal}");
    assert_eq!(
        refusal.message(),
        r#"the retry_for list of the node 00000000-0000-4000-8000-00000000e102 is not in the compact form that the code rewrite reads: ["WORKFLOW_FAILED", "TASK_EXCEPTION"]"#,
    );
    database.drop().await;
}

/// A stored custom code with the new text of a renamed built-in code, at
/// each place that the custom-code check reads, and an attempt archive of a
/// version that the check does not read, stop the run-table migration at
/// its first step: the refusal names each code or archive version, its
/// place and its row count, and the migration rolls back.
#[tokio::test]
async fn a_custom_code_named_as_a_built_in_code_stops_the_run_tables_migration() {
    let database = database_before_the_run_tables_with(CUSTOM_CODES_BEFORE_THE_RUN_TABLES).await;

    let stopped = database.advance_install(ClientFamily::Rust).await;

    let refusal = run_tables_refusal(&database, stopped).await;
    assert_eq!(refusal.code(), &SqlState::CHECK_VIOLATION, "{refusal}");
    assert_eq!(
        refusal.message(),
        format!(
            "custom error codes have the text of a built-in code of this release, or the check \
             cannot read their place: {}",
            CUSTOM_CODES_FOUND.join("; ")
        ),
    );
    database.drop().await;
}

/// `horsies upgrade` runs the custom-code check of the run-table migration
/// read-only before any write: on a database that holds a custom code with
/// the new text of a renamed built-in code at each place and an attempt
/// archive of a version that the check does not read, the run ends with
/// each finding, its place and its row count, and the stored line and the
/// applied migrations stay as they were.
#[tokio::test]
async fn an_upgrade_over_a_custom_code_named_as_a_built_in_code_writes_nothing() {
    let database = database_before_the_run_tables_with(CUSTOM_CODES_BEFORE_THE_RUN_TABLES).await;
    let line_before = stored_release_line(&database).await;

    let ended = run_upgrade_on(database.url(), &tokio_util::sync::CancellationToken::new()).await;

    assert_eq!(custom_code_findings_of(ended), CUSTOM_CODES_FOUND);
    assert_eq!(stored_release_line(&database).await, line_before);
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(position_of_version(RELEASE_LINE_START_MIGRATION_VERSION))
    );
    database.drop().await;
}

/// Rows of a database before the task origin, on top of
/// [`RUN_ROWS_BEFORE_THE_RUN_TABLES`]: a plain and a graph node live task,
/// history rows of a plain task, of graph node tasks of run `c002` with each
/// renamed terminalization kind, and of an orphan graph node task with no
/// run link; two TASK_MOVED events with a renamed kind; and a refused rerun
/// answer with the detail `WORKFLOW_TASK`.
const TASK_ROWS_BEFORE_THE_TASK_ORIGIN: &str = "
INSERT INTO horsies_tasks (
    id, task_name, queue_name, priority, input, task_options, execution, retention_class_key, sent_at,
    created_at, command_fingerprint_version, command_fingerprint, idempotency_key_digest, status,
    enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at, started_at, finalizing_at,
    finalizing_by_worker_id, worker_pid, worker_hostname, worker_process_name, retry_count, max_retries,
    next_retry_at, good_until, is_workflow_task, updated_at, retain_rerun_input, rerun_of_task_id,
    rerun_root_task_id, trace_carrier, trace_id
)
SELECT t.id::uuid, 'origin.' || t.label, 'default', 100, '{}', NULL, 'ISOLATED', 'forever', now(), now(),
       CASE WHEN t.workflow THEN NULL ELSE 1 END,
       CASE WHEN t.workflow THEN NULL ELSE sha256(t.label::bytea) END,
       NULL, 'PENDING', now(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, NULL, NULL,
       t.workflow, now(), TRUE, NULL, NULL, NULL, NULL
FROM (VALUES
    ('00000000-0000-4000-8000-00000000d001', 'plain', FALSE),
    ('00000000-0000-4000-8000-00000000d002', 'node', TRUE)
) AS t(id, label, workflow);
INSERT INTO horsies_task_history (
    task_id, task_name, queue_name, priority, command_fingerprint_version, command_fingerprint,
    retention_class_key, is_workflow_task, workflow_id, rerun_of_task_id, rerun_root_task_id,
    sent_at, created_at, enqueued_at, claimed_at, started_at, good_until, terminal_at, status,
    terminalization_kind, retry_count, max_retries, last_claimed_worker_id, last_worker_hostname,
    last_worker_pid, last_worker_process_name, error_code, final_failed_reason, result_envelope_version,
    result_payload, result_digest, history_schema_version, attempt_archive_version, attempt_snapshot,
    attempt_snapshot_digest, rerun_input_disposition, rerun_input_version, rerun_input_digest,
    rerun_input_inline
)
SELECT h.id::uuid, 'origin.' || h.label, 'default', 100,
       CASE WHEN h.workflow THEN NULL ELSE 1 END,
       CASE WHEN h.workflow THEN NULL ELSE sha256(h.label::bytea) END,
       'forever', h.workflow, h.workflow_id::uuid, NULL, NULL,
       now(), now(), now(), NULL, NULL, NULL, now(), 'CANCELLED',
       h.kind, 0, 0, NULL, NULL, NULL, NULL, 'TASK_CANCELLED', NULL, 1,
       NULL, NULL, 1, 2, convert_to('[[],[null,null,null]]', 'UTF8'),
       sha256(convert_to('[[],[null,null,null]]', 'UTF8')), h.disposition, NULL, NULL, NULL
FROM (VALUES
    ('00000000-0000-4000-8000-00000000d101', 'plain', FALSE, NULL, 'CANCEL_ADMIN', 'DECLINED_BY_POLICY'),
    ('00000000-0000-4000-8000-00000000d102', 'sweep', TRUE, '00000000-0000-4000-8000-00000000c002',
     'WORKFLOW_CANCEL_WORKFLOW', 'NEVER_ELIGIBLE'),
    ('00000000-0000-4000-8000-00000000d103', 'claim', TRUE, '00000000-0000-4000-8000-00000000c002',
     'WORKFLOW_CANCEL_CLAIM', 'NEVER_ELIGIBLE'),
    ('00000000-0000-4000-8000-00000000d104', 'batch', TRUE, '00000000-0000-4000-8000-00000000c002',
     'WORKFLOW_CANCEL_CLAIM_BATCH', 'NEVER_ELIGIBLE'),
    ('00000000-0000-4000-8000-00000000d105', 'pause', TRUE, '00000000-0000-4000-8000-00000000c002',
     'PAUSE_ABANDON_WORKFLOW', 'NEVER_ELIGIBLE'),
    ('00000000-0000-4000-8000-00000000d106', 'orphan', TRUE, NULL, 'CANCEL_ORPHAN', 'NEVER_ELIGIBLE')
) AS h(id, label, workflow, workflow_id, kind, disposition);
INSERT INTO horsies_workflow_events (
    workflow_id, event_id, event_kind, occurred_at, workflow_node_row_id, task_id, history_class,
    terminalization_kind
) VALUES
    ('00000000-0000-4000-8000-00000000c002', nextval('horsies_workflow_event_id'), 'TASK_MOVED', now(),
     '00000000-0000-4000-8000-00000000c106', '00000000-0000-4000-8000-00000000d102', 'forever',
     'WORKFLOW_CANCEL_WORKFLOW'),
    ('00000000-0000-4000-8000-00000000c002', nextval('horsies_workflow_event_id'), 'TASK_MOVED', now(),
     '00000000-0000-4000-8000-00000000c107', '00000000-0000-4000-8000-00000000d105', 'forever',
     'PAUSE_ABANDON_WORKFLOW');
INSERT INTO horsies_command_answers (
    command_id, command_kind, answer, subject_task_id, recorded_at, expires_at, answer_detail, source_task_id
) VALUES (
    '00000000-0000-4000-8000-00000000d201', 'TASK_RERUN', 'NOT_ELIGIBLE', NULL, now(), NULL, 'WORKFLOW_TASK',
    '00000000-0000-4000-8000-00000000d102'
);
";

/// A database before the run tables that holds task rows gets the task
/// origin through the advance (1035, 1036 and 1037). The boolean maps true
/// to GRAPH_NODE and false to PLAIN; no live row gets a run link, a schedule
/// slot or a NULL input. A history row keeps its run link (`workflow_id` is
/// `run_id`), and each renamed kind takes its run name, in history and in
/// the TASK_MOVED events. The answer detail `WORKFLOW_TASK` is
/// `NOT_A_PLAIN_TASK`. Every CHECK and foreign key of the four tables is
/// validated, and the orphan scan index reads `task_origin`.
#[tokio::test]
async fn a_database_before_the_task_origin_gets_its_rows_mapped_to_the_origin() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(
            ClientFamily::Rust,
            position_of_version(RELEASE_LINE_START_MIGRATION_VERSION),
        )
        .await;
    database.execute(RUN_ROWS_BEFORE_THE_RUN_TABLES).await;
    database.execute(TASK_ROWS_BEFORE_THE_TASK_ORIGIN).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the task origin migration over the task rows");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT task_name || ' ' || task_origin || ' '
                 || num_nonnulls(run_id, schedule_name, scheduled_for) || ' ' || num_nulls(input) || ' '
                 || num_nonnulls(command_fingerprint, command_fingerprint_version)
             FROM horsies_tasks WHERE task_name LIKE 'origin.%' ORDER BY task_name",
        )
        .await,
        ["origin.node GRAPH_NODE 0 0 0", "origin.plain PLAIN 0 0 2"],
    );
    assert_eq!(
        first_column_texts(
            &database,
            "SELECT task_name || ' ' || task_origin || ' ' || coalesce(run_id::text, 'none') || ' '
                 || terminalization_kind || ' ' || rerun_input_disposition
             FROM horsies_task_history ORDER BY task_name",
        )
        .await,
        [
            "origin.batch GRAPH_NODE 00000000-0000-4000-8000-00000000c002 RUN_CANCEL_CLAIM_BATCH NEVER_ELIGIBLE",
            "origin.claim GRAPH_NODE 00000000-0000-4000-8000-00000000c002 RUN_CANCEL_CLAIM NEVER_ELIGIBLE",
            "origin.orphan GRAPH_NODE none CANCEL_ORPHAN NEVER_ELIGIBLE",
            "origin.pause GRAPH_NODE 00000000-0000-4000-8000-00000000c002 PAUSE_ABANDON_SWEEP NEVER_ELIGIBLE",
            "origin.plain PLAIN none CANCEL_ADMIN DECLINED_BY_POLICY",
            "origin.sweep GRAPH_NODE 00000000-0000-4000-8000-00000000c002 RUN_CANCEL_SWEEP NEVER_ELIGIBLE",
        ],
    );
    assert_eq!(
        first_column_texts(
            &database,
            "SELECT coalesce(task_id::text, 'none') || ' ' || terminalization_kind
             FROM horsies_run_events WHERE event_kind = 'TASK_MOVED' ORDER BY event_id",
        )
        .await,
        [
            "00000000-0000-4000-8000-00000000c204 COMPLETE_LOCKED",
            "00000000-0000-4000-8000-00000000d102 RUN_CANCEL_SWEEP",
            "00000000-0000-4000-8000-00000000d105 PAUSE_ABANDON_SWEEP",
        ],
    );
    assert_eq!(
        first_column_texts(
            &database,
            "SELECT answer || ' ' || answer_detail FROM horsies_command_answers",
        )
        .await,
        ["NOT_ELIGIBLE NOT_A_PLAIN_TASK"],
    );
    assert_eq!(
        first_column_texts(
            &database,
            "SELECT conrelid::regclass::text || ' ' || conname FROM pg_constraint
             WHERE (
                 conrelid IN (
                     'horsies_tasks'::regclass, 'horsies_run_events'::regclass,
                     'horsies_command_answers'::regclass
                 )
                 OR conrelid IN (SELECT relid FROM pg_partition_tree('horsies_task_history'))
             )
               AND contype IN ('c', 'f') AND NOT convalidated
             ORDER BY 1",
        )
        .await,
        Vec::<String>::new(),
        "every CHECK and foreign key of the four tables is validated",
    );
    assert_eq!(
        first_column_texts(
            &database,
            "SELECT (position('task_origin = ''GRAPH_NODE''' IN pg_get_expr(i.indpred, i.indrelid)) > 0)::text
             FROM pg_index AS i
             WHERE i.indexrelid = 'idx_horsies_tasks_orphan_recovery_scan'::regclass",
        )
        .await,
        ["true"],
    );
    database.drop().await;
}

/// Rows of a database before the run tables that store built-in codes with
/// their old text at the places of the task origin migration: a graph node
/// task input with code objects (a dependency result and a context result)
/// and a user key that ends in the code key; a plain task retry list with
/// an old code and an old code text outside the list; attempt rows; history
/// rows of a plain and of graph node tasks with a result, an attempt archive
/// of version 1 and 2 and a rerun input that hold old codes; an orphan
/// cancel with `WORKFLOW_CHECK_FAILED` and a custom code of the same text on
/// another kind; an archive whose digest is not its own; and two pending
/// records that name a history result, one with its digest and one with
/// another digest.
const STORED_CODES_BEFORE_THE_TASK_ORIGIN: &str = r##"
INSERT INTO horsies_workflows (
    id, name, definition_key, status, on_error, output_task_index, success_policy, result, error,
    parent_workflow_id, parent_task_index, root_workflow_id, depth, sent_at, created_at, started_at,
    completed_at, updated_at, trace_carrier, trace_id, command_fingerprint_version, command_fingerprint
) VALUES (
    '00000000-0000-4000-8000-00000000f001', 'codes.run', NULL, 'RUNNING', 'fail', NULL, NULL, NULL, NULL,
    NULL, NULL, '00000000-0000-4000-8000-00000000f001', 0, now(), now(), now(), NULL, now(), NULL, NULL, NULL, NULL
);
INSERT INTO horsies_workflow_tasks (
    id, workflow_id, task_index, node_id, task_name, input, queue_name, priority, dependencies, args_from,
    workflow_ctx_from, allow_failed_deps, join_type, min_success, task_options, max_retries, execution,
    good_until, retention_class_key, downstream_subworkflow, status, task_id, is_subworkflow, sub_workflow_id,
    sub_workflow_name, sub_definition_key, sub_workflow_params, sub_workflow_summary, result, error,
    created_at, started_at, completed_at
)
SELECT ('00000000-0000-4000-8000-00000000f1' || lpad(n.position::text, 2, '0'))::uuid,
       '00000000-0000-4000-8000-00000000f001', n.position, 'n' || n.position, 'codes.task', '{}', 'default', 50,
       '{}', NULL, NULL, FALSE, 'all', NULL, NULL, 0, 'ISOLATED', NULL, 'forever', 'NONE', 'FAILED', NULL,
       FALSE, NULL, NULL, NULL, NULL, NULL, NULL, NULL, now(), NULL, NULL
FROM generate_series(0, 1) AS n(position);
INSERT INTO horsies_tasks (
    id, task_name, queue_name, priority, input, task_options, execution, retention_class_key, sent_at,
    created_at, command_fingerprint_version, command_fingerprint, idempotency_key_digest, status,
    enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at, started_at, finalizing_at,
    finalizing_by_worker_id, worker_pid, worker_hostname, worker_process_name, retry_count, max_retries,
    next_retry_at, good_until, is_workflow_task, updated_at, retain_rerun_input, rerun_of_task_id,
    rerun_root_task_id, trace_carrier, trace_id
)
SELECT t.id::uuid, 'codes.' || t.label, 'default', 100, t.input, t.options, 'ISOLATED', 'forever', now(), now(),
       CASE WHEN t.node THEN NULL ELSE 1 END,
       CASE WHEN t.node THEN NULL ELSE sha256(t.label::bytea) END,
       NULL, 'PENDING', now(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0, 1, NULL, NULL,
       t.node, now(), TRUE, NULL, NULL, NULL, NULL
FROM (VALUES
    ('00000000-0000-4000-8000-00000000f201', 'node', TRUE,
     '{"__h_workflow_ctx__":{"results_by_id":{"n0":{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_ENQUEUE_FAILED"},"data":null,"message":"m"}}}},"dep":{"__h_taskresult_envelope__":{"inner":{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"SUB_WORKFLOW_FAILED"},"data":null,"message":"m"}}}},"x\"__builtin_task_code__":"WORKFLOW_FAILED"}',
     NULL),
    ('00000000-0000-4000-8000-00000000f202', 'plain', FALSE, '{"a":"WORKFLOW_FAILED"}',
     '{"retry_policy":{"max_retries":1,"intervals_seconds":[1],"retry_for":["WORKFLOW_FAILED","TASK_EXCEPTION"]},"note":"WORKFLOW_PAUSED"}'),
    ('00000000-0000-4000-8000-00000000f203', 'kept', FALSE, '{"a":1}',
     '{"retry_policy":{"max_retries":1,"intervals_seconds":[1],"retry_for":["TASK_EXCEPTION"]}}')
) AS t(id, label, node, input, options);
INSERT INTO horsies_task_attempts (
    task_id, attempt, outcome, will_retry, started_at, finished_at, error_code, error_message, failed_reason,
    worker_id, worker_hostname, worker_pid, worker_process_name
) VALUES
    ('00000000-0000-4000-8000-00000000f202', 1, 'FAILED', TRUE, now(), now(), 'WORKFLOW_FAILED', 'm', NULL,
     'w', 'h', 1, 'p'),
    ('00000000-0000-4000-8000-00000000f203', 1, 'FAILED', TRUE, now(), now(), 'TASK_EXCEPTION', 'm', NULL,
     'w', 'h', 1, 'p');
INSERT INTO horsies_task_history (
    task_id, task_name, queue_name, priority, command_fingerprint_version, command_fingerprint,
    retention_class_key, is_workflow_task, workflow_id, rerun_of_task_id, rerun_root_task_id,
    sent_at, created_at, enqueued_at, claimed_at, started_at, good_until, terminal_at, status,
    terminalization_kind, retry_count, max_retries, last_claimed_worker_id, last_worker_hostname,
    last_worker_pid, last_worker_process_name, error_code, final_failed_reason, result_envelope_version,
    result_payload, result_digest, history_schema_version, attempt_archive_version, attempt_snapshot,
    attempt_snapshot_digest, rerun_input_disposition, rerun_input_version, rerun_input_digest,
    rerun_input_inline
)
SELECT h.id::uuid, 'codes.' || h.label, 'default', 100,
       CASE WHEN h.node THEN NULL ELSE 1 END,
       CASE WHEN h.node THEN NULL ELSE sha256(h.label::bytea) END,
       'forever', h.node, CASE WHEN h.node AND h.kind <> 'CANCEL_ORPHAN' THEN '00000000-0000-4000-8000-00000000f001'::uuid END,
       NULL, NULL, now(), now(), now(), NULL, NULL, NULL, now(), h.status, h.kind, 0, 0, NULL, NULL, NULL, NULL,
       h.code, NULL, 1,
       convert_to(h.payload, 'UTF8'), COALESCE(sha256(convert_to(h.payload, 'UTF8')), NULL), 1, h.archive_version,
       convert_to(h.archive, 'UTF8'),
       CASE WHEN h.archive_digest_holds THEN sha256(convert_to(h.archive, 'UTF8')) ELSE sha256('x'::bytea) END,
       CASE WHEN h.rerun IS NULL THEN CASE WHEN h.node THEN 'NEVER_ELIGIBLE' ELSE 'DECLINED_BY_POLICY' END ELSE 'INLINE' END,
       CASE WHEN h.rerun IS NOT NULL THEN 1 END, sha256(convert_to(h.rerun, 'UTF8')), convert_to(h.rerun, 'UTF8')
FROM (VALUES
    ('00000000-0000-4000-8000-00000000f301', 'plain.failed', FALSE, 'FAILED', 'FAIL_RUNNING', 'SUB_WORKFLOW_FAILED',
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"SUB_WORKFLOW_FAILED"},"data":null,"message":"m"}}',
     2::smallint,
     '[[[1,"FAILED",false,1,2,"SUB_WORKFLOW_FAILED","m \"WORKFLOW_FAILED\"",null,"w","h",1,"p",null,null,null,null,null,null,null,null,null]],null]',
     TRUE,
     '{"input":{"a":"WORKFLOW_FAILED"},"options":{"retry_policy":{"max_retries":1,"intervals_seconds":[1],"retry_for":["WORKFLOW_FAILED"]}}}'),
    ('00000000-0000-4000-8000-00000000f302', 'node.failed', TRUE, 'FAILED', 'FAIL_RUNNING', 'WORKFLOW_ENQUEUE_FAILED',
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_ENQUEUE_FAILED"},"data":null,"message":"m"}}',
     1::smallint, '[[1,"FAILED",false,1,2,"WORKFLOW_ENQUEUE_FAILED","m",null,"w","h",1,"p"]]', FALSE, NULL),
    ('00000000-0000-4000-8000-00000000f303', 'node.mismatch', TRUE, 'FAILED', 'FAIL_RUNNING', 'WORKFLOW_FAILED',
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_FAILED"},"data":null,"message":"m"}}',
     2::smallint, '[[],[null,null,null]]', TRUE, NULL),
    ('00000000-0000-4000-8000-00000000f304', 'node.orphan', TRUE, 'CANCELLED', 'CANCEL_ORPHAN', 'WORKFLOW_CHECK_FAILED',
     NULL, 2::smallint, '[[],[null,null,null]]', TRUE, NULL),
    ('00000000-0000-4000-8000-00000000f305', 'plain.custom', FALSE, 'FAILED', 'FAIL_RUNNING', 'WORKFLOW_CHECK_FAILED',
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":"WORKFLOW_CHECK_FAILED","data":null,"message":"m"}}',
     2::smallint,
     '[[[1,"FAILED",false,1,2,"WORKFLOW_CHECK_FAILED","m",null,"w","h",1,"p",null,null,null,null,null,null,null,null,null]],null]',
     TRUE, NULL)
) AS h(id, label, node, status, kind, code, payload, archive_version, archive, archive_digest_holds, rerun);
INSERT INTO horsies_workflow_phase2_pending (
    task_id, workflow_id, workflow_node_row_id, terminalization_kind, recovery_source, history_class,
    history_anchor, history_schema_version, result_digest, quarantine_task_id, created_at, attempt_count,
    last_attempt_at, last_failure_class
)
SELECT h.task_id, '00000000-0000-4000-8000-00000000f001', p.node::uuid, 'FAIL_RUNNING', 'HISTORY', 'forever',
       h.terminal_at, 1, CASE WHEN p.digest_holds THEN h.result_digest ELSE sha256('other'::bytea) END, NULL, now(),
       0, NULL, NULL
FROM (VALUES
    ('00000000-0000-4000-8000-00000000f302', '00000000-0000-4000-8000-00000000f100', TRUE),
    ('00000000-0000-4000-8000-00000000f303', '00000000-0000-4000-8000-00000000f101', FALSE)
) AS p(task_id, node, digest_holds)
JOIN horsies_task_history AS h ON h.task_id = p.task_id::uuid;
"##;

/// The server error with which the task origin migration in `stopped` was
/// refused. Asserts that the migration rolled back: the live task table
/// keeps its boolean.
async fn task_origin_refusal(
    database: &MigrationTestDatabase,
    stopped: Result<(), SchemaInstallError>,
) -> tokio_postgres::error::DbError {
    let refusal = match stopped {
        Err(SchemaInstallError::InMigration {
            version,
            failure: StatementFailure::StatementRefused { cause, .. },
        }) if version == TASK_ORIGIN_MIGRATION_VERSION => cause.server_error().clone(),
        other => panic!("expected the refusal of the task origin migration, got {other:?}"),
    };
    assert_eq!(
        first_column_texts(
            database,
            "SELECT column_name::text FROM information_schema.columns
             WHERE table_name = 'horsies_tasks' AND column_name IN ('is_workflow_task', 'task_origin')",
        )
        .await,
        ["is_workflow_task"],
    );
    refusal
}

/// The task origin migration writes the new text of each renamed built-in
/// code object of a live task input (a dependency result and a context
/// result) and of each retry_for element of the task options, in place. A
/// user key that ends in the code key, an old code text that is a plain
/// value or sits outside the retry list, and a retry list with no old code
/// stay as they were.
#[tokio::test]
async fn the_task_origin_migration_writes_the_new_code_texts_of_the_live_tasks() {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_TASK_ORIGIN).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the task origin migration over the stored codes");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT task_name || ' ' || coalesce(input, '-') || ' ' || coalesce(task_options, '-')
             FROM horsies_tasks WHERE task_name LIKE 'codes.%' ORDER BY task_name",
        )
        .await,
        [
            r#"codes.kept {"a":1} {"retry_policy":{"max_retries":1,"intervals_seconds":[1],"retry_for":["TASK_EXCEPTION"]}}"#,
            r#"codes.node {"__h_graph_context__":{"results_by_id":{"n0":{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"RUN_ENQUEUE_FAILED"},"data":null,"message":"m"}}}},"dep":{"__h_taskresult_envelope__":{"inner":{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"CHILD_RUN_FAILED"},"data":null,"message":"m"}}}},"x\"__builtin_task_code__":"WORKFLOW_FAILED"} -"#,
            r#"codes.plain {"a":"WORKFLOW_FAILED"} {"retry_policy":{"max_retries":1,"intervals_seconds":[1],"retry_for":["RUN_FAILED","TASK_EXCEPTION"]},"note":"WORKFLOW_PAUSED"}"#,
        ],
    );
    database.drop().await;
}

/// The task origin migration writes the new text of an attempt code that
/// is a renamed built-in code; another code stays.
#[tokio::test]
async fn the_task_origin_migration_writes_the_new_code_texts_of_the_attempt_rows() {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_TASK_ORIGIN).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the task origin migration over the stored codes");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT t.task_name || ' ' || a.attempt || ' ' || a.error_code
             FROM horsies_task_attempts AS a
             JOIN horsies_tasks AS t ON t.id = a.task_id
             WHERE t.task_name LIKE 'codes.%'
             ORDER BY t.task_name",
        )
        .await,
        ["codes.kept 1 TASK_EXCEPTION", "codes.plain 1 RUN_FAILED"],
    );
    database.drop().await;
}

/// The task origin migration writes the new code object into a history
/// result, and its digest is the digest of the new result. A pending record
/// that held the digest of the old result holds the digest of the new one;
/// a pending record with another digest keeps it (the mismatch stays). A
/// result with a custom code of an old text stays.
#[tokio::test]
async fn the_task_origin_migration_writes_the_new_code_texts_of_the_history_results_and_their_digests(
) {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_TASK_ORIGIN).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the task origin migration over the stored codes");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT task_name || ' ' || coalesce(convert_from(result_payload, 'UTF8'), '-') || ' '
                 || coalesce((result_digest = sha256(result_payload))::text, '-')
             FROM horsies_task_history WHERE task_name LIKE 'codes.%' ORDER BY task_name",
        )
        .await,
        [
            r#"codes.node.failed {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"RUN_ENQUEUE_FAILED"},"data":null,"message":"m"}} true"#,
            r#"codes.node.mismatch {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"RUN_FAILED"},"data":null,"message":"m"}} true"#,
            "codes.node.orphan - -",
            r#"codes.plain.custom {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":"WORKFLOW_CHECK_FAILED","data":null,"message":"m"}} true"#,
            r#"codes.plain.failed {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"CHILD_RUN_FAILED"},"data":null,"message":"m"}} true"#,
        ],
    );
    assert_eq!(
        first_column_texts(
            &database,
            "SELECT h.task_name || ' ' || CASE
                     WHEN p.result_digest = h.result_digest THEN 'history digest'
                     WHEN p.result_digest = sha256('other'::bytea) THEN 'own digest'
                     ELSE 'another digest'
                 END
             FROM horsies_run_phase2_pending AS p
             JOIN horsies_task_history AS h ON h.task_id = p.task_id
             ORDER BY h.task_name",
        )
        .await,
        [
            "codes.node.failed history digest",
            "codes.node.mismatch own digest"
        ],
    );
    database.drop().await;
}

/// The task origin migration writes the new text of a history error code
/// that is a renamed built-in code, and `RUN_CHECK_FAILED` for
/// `WORKFLOW_CHECK_FAILED` on an orphan kind. The same text on another kind
/// is a custom code and stays.
#[tokio::test]
async fn the_task_origin_migration_writes_the_new_code_texts_of_the_history_error_codes() {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_TASK_ORIGIN).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the task origin migration over the stored codes");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT task_name || ' ' || terminalization_kind || ' ' || coalesce(error_code, '-')
             FROM horsies_task_history WHERE task_name LIKE 'codes.%' ORDER BY task_name",
        )
        .await,
        [
            "codes.node.failed FAIL_RUNNING RUN_ENQUEUE_FAILED",
            "codes.node.mismatch FAIL_RUNNING RUN_FAILED",
            "codes.node.orphan CANCEL_ORPHAN RUN_CHECK_FAILED",
            "codes.plain.custom FAIL_RUNNING WORKFLOW_CHECK_FAILED",
            "codes.plain.failed FAIL_RUNNING CHILD_RUN_FAILED",
        ],
    );
    database.drop().await;
}

/// The task origin migration writes the new text of the code of each
/// attempt of a history attempt archive, of version 1 and 2, with every
/// other byte kept (an old code text inside a message stays). The digest
/// is the digest of the new archive; a digest that was not the digest of
/// the old archive is kept.
#[tokio::test]
async fn the_task_origin_migration_writes_the_new_code_texts_of_the_history_attempt_archives() {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_TASK_ORIGIN).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the task origin migration over the stored codes");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT task_name || ' ' || attempt_archive_version || ' ' || convert_from(attempt_snapshot, 'UTF8')
                 || ' ' || CASE
                     WHEN attempt_snapshot_digest = sha256(attempt_snapshot) THEN 'own digest'
                     WHEN attempt_snapshot_digest = sha256('x'::bytea) THEN 'kept digest'
                     ELSE 'another digest'
                 END
             FROM horsies_task_history WHERE task_name LIKE 'codes.%' ORDER BY task_name",
        )
        .await,
        [
            r#"codes.node.failed 1 [[1,"FAILED",false,1,2,"RUN_ENQUEUE_FAILED","m",null,"w","h",1,"p"]] kept digest"#,
            "codes.node.mismatch 2 [[],[null,null,null]] own digest",
            "codes.node.orphan 2 [[],[null,null,null]] own digest",
            r#"codes.plain.custom 2 [[[1,"FAILED",false,1,2,"WORKFLOW_CHECK_FAILED","m",null,"w","h",1,"p",null,null,null,null,null,null,null,null,null]],null] own digest"#,
            r#"codes.plain.failed 2 [[[1,"FAILED",false,1,2,"CHILD_RUN_FAILED","m \"WORKFLOW_FAILED\"",null,"w","h",1,"p",null,null,null,null,null,null,null,null,null]],null] own digest"#,
        ],
    );
    database.drop().await;
}

/// The task origin migration writes the new text of each retry_for element
/// of the options of a history rerun input, and the digest of the new
/// envelope. The input of the envelope stays, an old code text in it
/// included.
#[tokio::test]
async fn the_task_origin_migration_writes_the_new_code_texts_of_the_history_rerun_inputs() {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_TASK_ORIGIN).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the task origin migration over the stored codes");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT task_name || ' ' || convert_from(rerun_input_inline, 'UTF8') || ' '
                 || (rerun_input_digest = sha256(rerun_input_inline))::text
             FROM horsies_task_history
             WHERE task_name LIKE 'codes.%' AND rerun_input_inline IS NOT NULL
             ORDER BY task_name",
        )
        .await,
        [
            r#"codes.plain.failed {"input":{"a":"WORKFLOW_FAILED"},"options":{"retry_policy":{"max_retries":1,"intervals_seconds":[1],"retry_for":["RUN_FAILED"]}}} true"#,
        ],
    );
    database.drop().await;
}

/// Rows of a database before the run tables that store renamed keys with
/// their old text at the places of the task origin migration: a graph node
/// task input with the context and meta keys and a dependency result whose
/// engine error has its data form; a plain task input with user keys of an
/// old text (one key that ends in an engine key); a history result with an
/// engine error and its data form, which a pending record names by its
/// digest; and a history result of a custom code whose data holds old keys.
const STORED_KEYS_BEFORE_THE_TASK_ORIGIN: &str = r#"
INSERT INTO horsies_workflows (
    id, name, definition_key, status, on_error, output_task_index, success_policy, result, error,
    parent_workflow_id, parent_task_index, root_workflow_id, depth, sent_at, created_at, started_at,
    completed_at, updated_at, trace_carrier, trace_id, command_fingerprint_version, command_fingerprint
) VALUES (
    '00000000-0000-4000-8000-00000000f401', 'keys.run', NULL, 'RUNNING', 'fail', NULL, NULL, NULL, NULL,
    NULL, NULL, '00000000-0000-4000-8000-00000000f401', 0, now(), now(), now(), NULL, now(), NULL, NULL, NULL, NULL
);
INSERT INTO horsies_workflow_tasks (
    id, workflow_id, task_index, node_id, task_name, input, queue_name, priority, dependencies, args_from,
    workflow_ctx_from, allow_failed_deps, join_type, min_success, task_options, max_retries, execution,
    good_until, retention_class_key, downstream_subworkflow, status, task_id, is_subworkflow, sub_workflow_id,
    sub_workflow_name, sub_definition_key, sub_workflow_params, sub_workflow_summary, result, error,
    created_at, started_at, completed_at
) VALUES (
    '00000000-0000-4000-8000-00000000f410', '00000000-0000-4000-8000-00000000f401', 0, 'n0', 'keys.up', '{}',
    'default', 50, '{}', NULL, NULL, FALSE, 'all', NULL, NULL, 0, 'ISOLATED', NULL, 'forever', 'NONE', 'FAILED',
    NULL, FALSE, NULL, NULL, NULL, NULL, NULL, NULL, NULL, now(), NULL, NULL
);
INSERT INTO horsies_tasks (
    id, task_name, queue_name, priority, input, task_options, execution, retention_class_key, sent_at,
    created_at, command_fingerprint_version, command_fingerprint, idempotency_key_digest, status,
    enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at, started_at, finalizing_at,
    finalizing_by_worker_id, worker_pid, worker_hostname, worker_process_name, retry_count, max_retries,
    next_retry_at, good_until, is_workflow_task, updated_at, retain_rerun_input, rerun_of_task_id,
    rerun_root_task_id, trace_carrier, trace_id
)
SELECT t.id::uuid, 'keys.' || t.label, 'default', 100, t.input, NULL, 'ISOLATED', 'forever', now(), now(),
       CASE WHEN t.node THEN NULL ELSE 1 END,
       CASE WHEN t.node THEN NULL ELSE sha256(t.label::bytea) END,
       NULL, 'PENDING', now(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, NULL, NULL,
       t.node, now(), TRUE, NULL, NULL, NULL, NULL
FROM (VALUES
    ('00000000-0000-4000-8000-00000000f402', 'down', TRUE,
     '{"dep":{"__h_taskresult_envelope__":true,"source_task_name":"keys.up","inner":{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_ENQUEUE_FAILED"},"data":{"workflow_id":"00000000-0000-4000-8000-00000000f401","task_index":0},"message":"m"}}},"__h_workflow_ctx__":{"workflow_id":"00000000-0000-4000-8000-00000000f401","task_index":1,"task_name":"keys.down","results_by_id":{"n0":{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_ENQUEUE_FAILED"},"data":{"workflow_id":"00000000-0000-4000-8000-00000000f401","task_index":0},"message":"m"}}},"task_name_by_id":{"n0":"keys.up"},"definition_key_by_id":{"n0":null},"summaries_by_id":{}},"__h_workflow_meta__":{"workflow_id":"00000000-0000-4000-8000-00000000f401","task_index":1,"task_name":"keys.down"}}'),
    ('00000000-0000-4000-8000-00000000f403', 'plain', FALSE,
     '{"workflow_id":"u","task_index":1,"y\"__h_workflow_ctx__":{"workflow_id":"u"}}')
) AS t(id, label, node, input);
INSERT INTO horsies_task_history (
    task_id, task_name, queue_name, priority, command_fingerprint_version, command_fingerprint,
    retention_class_key, is_workflow_task, workflow_id, rerun_of_task_id, rerun_root_task_id,
    sent_at, created_at, enqueued_at, claimed_at, started_at, good_until, terminal_at, status,
    terminalization_kind, retry_count, max_retries, last_claimed_worker_id, last_worker_hostname,
    last_worker_pid, last_worker_process_name, error_code, final_failed_reason, result_envelope_version,
    result_payload, result_digest, history_schema_version, attempt_archive_version, attempt_snapshot,
    attempt_snapshot_digest, rerun_input_disposition, rerun_input_version, rerun_input_digest,
    rerun_input_inline
)
SELECT h.id::uuid, 'keys.' || h.label, 'default', 100,
       CASE WHEN h.node THEN NULL ELSE 1 END,
       CASE WHEN h.node THEN NULL ELSE sha256(h.label::bytea) END,
       'forever', h.node, CASE WHEN h.node THEN '00000000-0000-4000-8000-00000000f401'::uuid END,
       NULL, NULL, now(), now(), now(), NULL, NULL, NULL, now(), 'FAILED', 'FAIL_RUNNING', 0, 0, NULL, NULL, NULL,
       NULL, h.code, NULL, 1, convert_to(h.payload, 'UTF8'), sha256(convert_to(h.payload, 'UTF8')), 1, 1::smallint,
       convert_to('[[1,"FAILED",false,1,2,"' || h.code || '","m",null,"w","h",1,"p"]]', 'UTF8'),
       sha256(convert_to('[[1,"FAILED",false,1,2,"' || h.code || '","m",null,"w","h",1,"p"]]', 'UTF8')),
       CASE WHEN h.node THEN 'NEVER_ELIGIBLE' ELSE 'DECLINED_BY_POLICY' END, NULL, NULL, NULL
FROM (VALUES
    ('00000000-0000-4000-8000-00000000f404', 'node.failed', TRUE, 'WORKFLOW_ENQUEUE_FAILED',
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_ENQUEUE_FAILED"},"data":{"workflow_id":"00000000-0000-4000-8000-00000000f401","task_index":0},"message":"m"}}'),
    ('00000000-0000-4000-8000-00000000f405', 'plain.custom', FALSE, 'KEYS_CUSTOM',
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":"KEYS_CUSTOM","data":{"workflow_id":"u","task_index":1},"message":"m"}}')
) AS h(id, label, node, code, payload);
INSERT INTO horsies_workflow_phase2_pending (
    task_id, workflow_id, workflow_node_row_id, terminalization_kind, recovery_source, history_class,
    history_anchor, history_schema_version, result_digest, quarantine_task_id, created_at, attempt_count,
    last_attempt_at, last_failure_class
)
SELECT h.task_id, '00000000-0000-4000-8000-00000000f401', '00000000-0000-4000-8000-00000000f410', 'FAIL_RUNNING',
       'HISTORY', 'forever', h.terminal_at, 1, h.result_digest, NULL, now(), 0, NULL, NULL
FROM horsies_task_history AS h
WHERE h.task_id = '00000000-0000-4000-8000-00000000f404';
"#;

/// The task origin migration writes the new keys of a graph node task input:
/// the context and meta keys, the run and node keys in them, and the keys
/// of the error data of an engine code in each dependency result. The user
/// keys of a plain task input stay.
#[tokio::test]
async fn the_task_origin_migration_writes_the_new_keys_of_the_live_tasks() {
    let database = database_before_the_run_tables_with(STORED_KEYS_BEFORE_THE_TASK_ORIGIN).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the task origin migration over the stored keys");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT task_name || ' ' || input FROM horsies_tasks WHERE task_name LIKE 'keys.%' ORDER BY task_name",
        )
        .await,
        [
            r#"keys.down {"dep":{"__h_taskresult_envelope__":true,"source_task_name":"keys.up","inner":{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"RUN_ENQUEUE_FAILED"},"data":{"run_id":"00000000-0000-4000-8000-00000000f401","node_index":0},"message":"m"}}},"__h_graph_context__":{"run_id":"00000000-0000-4000-8000-00000000f401","node_index":1,"task_name":"keys.down","results_by_id":{"n0":{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"RUN_ENQUEUE_FAILED"},"data":{"run_id":"00000000-0000-4000-8000-00000000f401","node_index":0},"message":"m"}}},"task_name_by_id":{"n0":"keys.up"},"definition_key_by_id":{"n0":null},"summaries_by_id":{}},"__h_graph_meta__":{"run_id":"00000000-0000-4000-8000-00000000f401","node_index":1,"task_name":"keys.down"}}"#,
            r#"keys.plain {"workflow_id":"u","task_index":1,"y\"__h_workflow_ctx__":{"workflow_id":"u"}}"#,
        ],
    );
    database.drop().await;
}

/// The task origin migration writes the new keys of the error data of an
/// engine code in a history result, with the digest of the new result; the
/// pending record that named the old digest takes the new one. The data of
/// a custom code keeps its keys.
#[tokio::test]
async fn the_task_origin_migration_writes_the_new_keys_of_the_history_results_and_their_digests() {
    let database = database_before_the_run_tables_with(STORED_KEYS_BEFORE_THE_TASK_ORIGIN).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the task origin migration over the stored keys");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT h.task_name || ' ' || convert_from(h.result_payload, 'UTF8')
                    || ' ' || (h.result_digest = sha256(h.result_payload))::text
                    || ' ' || coalesce((p.result_digest = h.result_digest)::text, '-')
             FROM horsies_task_history AS h
             LEFT JOIN horsies_run_phase2_pending AS p ON p.task_id = h.task_id
             WHERE h.task_name LIKE 'keys.%'
             ORDER BY h.task_name",
        )
        .await,
        [
            r#"keys.node.failed {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"RUN_ENQUEUE_FAILED"},"data":{"run_id":"00000000-0000-4000-8000-00000000f401","node_index":0},"message":"m"}} true true"#,
            r#"keys.plain.custom {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":"KEYS_CUSTOM","data":{"workflow_id":"u","task_index":1},"message":"m"}} true -"#,
        ],
    );
    database.drop().await;
}

/// A graph node task input whose context object must change and a history
/// result whose engine error data must change, each not in the compact form
/// of the writer (white space after a separator), stop the task origin
/// migration before its first write: the form check names each place with
/// its row count, and the migration rolls back.
#[tokio::test]
async fn a_stored_key_not_in_the_form_of_the_writers_stops_the_task_origin_migration() {
    let database = database_before_the_run_tables_with(STORED_KEYS_BEFORE_THE_TASK_ORIGIN).await;
    database
        .execute(
            r#"UPDATE horsies_tasks
               SET input = '{"__h_workflow_ctx__":{"workflow_id": "x","task_index":1}}'
               WHERE task_name = 'keys.down';
               UPDATE horsies_task_history
               SET result_payload = convert_to(
                   '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_ENQUEUE_FAILED"},"data":{"workflow_id": "x","task_index":0},"message":"m"}}',
                   'UTF8'
               )
               WHERE task_name = 'keys.node.failed'"#,
        )
        .await;

    let stopped = database.advance_install(ClientFamily::Rust).await;

    let refusal = task_origin_refusal(&database, stopped).await;
    assert_eq!(refusal.code(), &SqlState::DATA_EXCEPTION, "{refusal}");
    assert_eq!(
        refusal.message(),
        "stored values that the key rewrite cannot read in the form of the writers: \
         horsies_task_history.result_payload (1 rows); horsies_tasks.input (1 rows)",
    );
    database.drop().await;
}

/// An old engine key that the rewrite leaves (inside the ok value of a
/// history result, where no writer writes it) stops the task origin
/// migration with the task, and the migration rolls back.
#[tokio::test]
async fn an_old_engine_key_that_the_rewrite_leaves_stops_the_task_origin_migration() {
    let database = database_before_the_run_tables_with(STORED_KEYS_BEFORE_THE_TASK_ORIGIN).await;
    database
        .execute(
            r#"UPDATE horsies_task_history
               SET result_payload = convert_to(
                   '{"__h_task_result__":true,"ok":{"__h_workflow_meta__":{"workflow_id":"u"}},"err":null}', 'UTF8'
               )
               WHERE task_name = 'keys.plain.custom'"#,
        )
        .await;

    let stopped = database.advance_install(ClientFamily::Rust).await;

    let refusal = task_origin_refusal(&database, stopped).await;
    assert_eq!(refusal.code(), &SqlState::DATA_EXCEPTION, "{refusal}");
    assert_eq!(
        refusal.message(),
        "a stored key with its old text is left after the key rewrite: \
         horsies_task_history.result_payload of the task 00000000-0000-4000-8000-00000000f405",
    );
    database.drop().await;
}

/// A 0.8.2 graph run: node `n0` completed, node `n1` enqueued and reading
/// the result of `n0` from its run context. The task of `n1` holds the
/// input that the 0.8.2 enqueue writes: the 0.8.2 writer
/// (`horsies_workflow_task_input`) writes it here.
const A_GRAPH_TASK_OF_0_8_2: &str = r#"
INSERT INTO horsies_workflows (
    id, name, definition_key, status, on_error, output_task_index, success_policy, result, error,
    parent_workflow_id, parent_task_index, root_workflow_id, depth, sent_at, created_at, started_at,
    completed_at, updated_at, trace_carrier, trace_id, command_fingerprint_version, command_fingerprint
) VALUES (
    '00000000-0000-4000-8000-00000000f501', 'upgrade.run', NULL, 'RUNNING', 'fail', NULL, NULL, NULL, NULL,
    NULL, NULL, '00000000-0000-4000-8000-00000000f501', 0, now(), now(), now(), NULL, now(), NULL, NULL, NULL, NULL
);
INSERT INTO horsies_workflow_tasks (
    id, workflow_id, task_index, node_id, task_name, input, queue_name, priority, dependencies, args_from,
    workflow_ctx_from, allow_failed_deps, join_type, min_success, task_options, max_retries, execution,
    good_until, retention_class_key, downstream_subworkflow, status, task_id, is_subworkflow, sub_workflow_id,
    sub_workflow_name, sub_definition_key, sub_workflow_params, sub_workflow_summary, result, error,
    created_at, started_at, completed_at
) VALUES (
    '00000000-0000-4000-8000-00000000f510', '00000000-0000-4000-8000-00000000f501', 0, 'n0', 'upgrade.source',
    '{}', 'default', 50, '{}', NULL, NULL, FALSE, 'all', NULL, NULL, 0, 'ISOLATED', NULL, 'forever', 'NONE',
    'COMPLETED', NULL, FALSE, NULL, NULL, NULL, NULL, NULL, '{"__h_task_result__":true,"ok":"upstream","err":null}',
    NULL, now(), now(), now()
), (
    '00000000-0000-4000-8000-00000000f511', '00000000-0000-4000-8000-00000000f501', 1, 'n1', 'upgrade.reads_context',
    '{"value":5}', 'default', 50, '{0}', NULL, '{n0}', FALSE, 'all', NULL, NULL, 0, 'ISOLATED', NULL, 'forever',
    'NONE', 'READY', NULL, FALSE, NULL, NULL, NULL, NULL, NULL, NULL, NULL, now(), NULL, NULL
);
-- The task of node n1, with the input that the 0.8.2 enqueue writes (horsies_workflow_task_input).
INSERT INTO horsies_tasks (
    id, task_name, queue_name, priority, input, task_options, execution, retention_class_key, sent_at,
    created_at, command_fingerprint_version, command_fingerprint, idempotency_key_digest, status,
    enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at, started_at, finalizing_at,
    finalizing_by_worker_id, worker_pid, worker_hostname, worker_process_name, retry_count, max_retries,
    next_retry_at, good_until, is_workflow_task, updated_at, retain_rerun_input, rerun_of_task_id,
    rerun_root_task_id, trace_carrier, trace_id
)
SELECT '00000000-0000-4000-8000-00000000f502', n.task_name, n.queue_name, n.priority,
       horsies_workflow_task_input(n), NULL, 'ISOLATED', 'forever', now(), now(), NULL, NULL, NULL, 'PENDING',
       now(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, NULL, NULL, TRUE, now(), FALSE, NULL,
       NULL, NULL, NULL
FROM horsies_workflow_tasks AS n
WHERE n.id = '00000000-0000-4000-8000-00000000f511';
UPDATE horsies_workflow_tasks
SET status = 'ENQUEUED', task_id = '00000000-0000-4000-8000-00000000f502'
WHERE id = '00000000-0000-4000-8000-00000000f511';
"#;

/// The task of node `n1` of [`A_GRAPH_TASK_OF_0_8_2`].
const GRAPH_TASK_OF_0_8_2: &str = "00000000-0000-4000-8000-00000000f502";

/// The shared fixture `core/tests/fixtures/upgrade_from_0_8_2/graph_node_task_input.json`: the input of the task
/// of [`A_GRAPH_TASK_OF_0_8_2`] as 0.8.2 stored it, and as a claim reads it after the upgrade. The Python worker
/// test reads the same file.
#[derive(serde::Deserialize)]
struct UpgradedGraphTaskInput {
    run_id: uuid::Uuid,
    node_index: i64,
    value: i64,
    stored_by_0_8_2: String,
    after_the_upgrade: String,
}

fn upgraded_graph_task_input() -> UpgradedGraphTaskInput {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/upgrade_from_0_8_2/graph_node_task_input.json");
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read the fixture {}: {error}", path.display()));
    serde_json::from_str(&text)
        .unwrap_or_else(|error| panic!("parse the fixture {}: {error}", path.display()))
}

/// A graph node task that 0.8.2 enqueued holds the old context keys in its
/// input, and the input build of a worker of this build (the Rust and the
/// TypeScript worker) refuses them with `WORKER_SERIALIZATION_ERROR`. After
/// `horsies upgrade` (migrations 1010 to 1039), the claim of a worker of
/// this build reads the input with the new keys, and the input that the task
/// gets holds the public context: `workflow_id` (the run) and `task_index`
/// (the node).
#[tokio::test]
async fn a_graph_task_of_0_8_2_reads_its_context_after_the_upgrade() {
    use crate::broker::claims::claim_pass;
    use crate::broker::lifecycle_tests::support::claim_request;
    use crate::core::TaskRegistry;
    use crate::worker::execution::build_task_input;
    use crate::worker::executor::protocol::TaskOrigin;

    let vector = upgraded_graph_task_input();
    let database = database_of_0_8_2_with(A_GRAPH_TASK_OF_0_8_2).await;
    assert_eq!(
        first_column_texts(
            &database,
            &format!("SELECT input FROM horsies_tasks WHERE id = '{GRAPH_TASK_OF_0_8_2}'"),
        )
        .await,
        std::slice::from_ref(&vector.stored_by_0_8_2),
    );
    let refused = build_task_input(&vector.stored_by_0_8_2, true, &TaskRegistry::new())
        .expect_err("a worker of this build does not read the old context keys");
    assert_eq!(refused.error_code.to_string(), "WORKER_SERIALIZATION_ERROR");

    let upgraded =
        run_upgrade_on(database.url(), &tokio_util::sync::CancellationToken::new()).await;
    assert!(
        matches!(
            upgraded,
            Ok(crate::broker::release_line::UpgradeOutcome::FirstLineSettled { line })
                if line == RELEASE_LINE
        ),
        "{upgraded:?}"
    );
    let pool = crate::broker::pools::core_pool_for_test_url(database.url());
    let pass = claim_pass(&pool, StatementLog::Off, &claim_request("default")).await;
    pool.close();
    let pass = pass.expect("the claim pass of a worker of this build");
    let claimed = pass
        .claimed
        .iter()
        .find(|row| row.id.to_string() == GRAPH_TASK_OF_0_8_2)
        .expect("the pass claims the task of the 0.8.2 node");
    assert_eq!(claimed.task_origin, TaskOrigin::GraphNode);
    assert_eq!(claimed.input, vector.after_the_upgrade);

    let task_input = build_task_input(&claimed.input, true, &TaskRegistry::new())
        .expect("a worker of this build reads the upgraded input");
    let task_input: serde_json::Value =
        serde_json::from_slice(&task_input).expect("the task input is JSON");
    assert_eq!(
        task_input["workflow_context"]["workflow_id"],
        serde_json::json!(vector.run_id.to_string()),
        "{task_input}"
    );
    assert_eq!(
        task_input["workflow_context"]["task_index"],
        serde_json::json!(vector.node_index),
        "{task_input}"
    );
    assert_eq!(
        task_input["value"],
        serde_json::json!(vector.value),
        "{task_input}"
    );
    database.drop().await;
}

/// The key walk of the task origin migration reads each member whose text
/// holds an engine key prefix, a user value too. Its depth bound is the
/// strict read bound of the core ([`MAX_JSON_DEPTH`]: the generator writes
/// it into the migration), and that bound holds a user value at its own
/// bound ([`MAX_VALUE_JSON_DEPTH`]) with the levels of the engine around it
/// (a compile-time assert of `core/src/core/codec/user_value.rs`): such a
/// value passes the migration with its text.
///
/// [`MAX_JSON_DEPTH`]: crate::core::codec::MAX_JSON_DEPTH
/// [`MAX_VALUE_JSON_DEPTH`]: crate::core::codec::user_value::MAX_VALUE_JSON_DEPTH
#[tokio::test]
async fn a_user_value_at_its_depth_bound_passes_the_key_walk_of_the_task_origin_migration() {
    use crate::core::codec::user_value::MAX_VALUE_JSON_DEPTH;
    use crate::core::codec::MAX_JSON_DEPTH;

    let (_, _, task_origin) = LATER_MIGRATION_FILES
        .iter()
        .find(|(version, _, _)| *version == TASK_ORIGIN_MIGRATION_VERSION)
        .expect("the chain holds the task origin migration");
    assert_eq!(
        task_origin
            .matches(&format!("    IF p_depth > {MAX_JSON_DEPTH} THEN\n"))
            .count(),
        1
    );
    assert_eq!(task_origin.matches("IF p_depth > ").count(), 1);

    // A user string that starts with the engine key prefix, at the depth bound of a user value, beside a user key
    // that holds an old engine key text (so the rewrite reads the input).
    let input = format!(
        r#"{{"deep":{}"__h_x"{},"y\"__h_workflow_ctx__":{{"workflow_id":"u"}}}}"#,
        "[".repeat(MAX_VALUE_JSON_DEPTH),
        "]".repeat(MAX_VALUE_JSON_DEPTH),
    );
    let database = database_before_the_run_tables_with(STORED_KEYS_BEFORE_THE_TASK_ORIGIN).await;
    database
        .execute(&format!(
            "UPDATE horsies_tasks SET input = '{input}' WHERE task_name = 'keys.plain'"
        ))
        .await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the task origin migration over a user value at its depth bound");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT input FROM horsies_tasks WHERE task_name = 'keys.plain'",
        )
        .await,
        [input],
    );
    database.drop().await;
}

/// A built-in code object with an old text in a form that no writer writes
/// (white space inside the object) is left by the rewrite of a history
/// result: the task origin migration names the task and rolls back.
#[tokio::test]
async fn an_old_code_text_that_the_rewrite_leaves_stops_the_task_origin_migration() {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_TASK_ORIGIN).await;
    database
        .execute(
            r#"UPDATE horsies_task_history
               SET result_payload = convert_to(
                   '{"err":{"error_code":{ "__builtin_task_code__" : "WORKFLOW_FAILED" }}}', 'UTF8'
               )
               WHERE task_name = 'codes.plain.custom'"#,
        )
        .await;

    let stopped = database.advance_install(ClientFamily::Rust).await;

    let refusal = task_origin_refusal(&database, stopped).await;
    assert_eq!(refusal.code(), &SqlState::DATA_EXCEPTION, "{refusal}");
    assert_eq!(
        refusal.message(),
        "a stored built-in code with its old text is left after the code rewrite: \
         horsies_task_history.result_payload of the task 00000000-0000-4000-8000-00000000f305",
    );
    database.drop().await;
}

/// An attempt archive that holds an old code and is not in the form of its
/// writer (white space after a separator) stops the task origin migration
/// with the task and the version, and the migration rolls back.
#[tokio::test]
async fn an_attempt_archive_not_in_the_form_of_its_writer_stops_the_task_origin_migration() {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_TASK_ORIGIN).await;
    database
        .execute(
            r#"UPDATE horsies_task_history
               SET attempt_archive_version = 1,
                   attempt_snapshot = convert_to(
                       '[[1, "FAILED",false,1,2,"WORKFLOW_FAILED","m",null,"w","h",1,"p"]]', 'UTF8'
                   )
               WHERE task_name = 'codes.plain.custom'"#,
        )
        .await;

    let stopped = database.advance_install(ClientFamily::Rust).await;

    let refusal = task_origin_refusal(&database, stopped).await;
    assert_eq!(refusal.code(), &SqlState::DATA_EXCEPTION, "{refusal}");
    assert_eq!(
        refusal.message(),
        "the attempt archive of the task 00000000-0000-4000-8000-00000000f305 (version 1) is not in the form \
         that the code rewrite reads",
    );
    database.drop().await;
}

/// A rerun input that holds an old code and is not in the form of its
/// writer (white space before the options) stops the task origin migration
/// with the task, and the migration rolls back.
#[tokio::test]
async fn a_rerun_input_not_in_the_form_of_its_writer_stops_the_task_origin_migration() {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_TASK_ORIGIN).await;
    database
        .execute(
            r#"UPDATE horsies_task_history
               SET rerun_input_inline = convert_to(
                   '{"input":{},"options": {"retry_policy":{"retry_for":["WORKFLOW_FAILED"]}}}', 'UTF8'
               )
               WHERE task_name = 'codes.plain.failed'"#,
        )
        .await;

    let stopped = database.advance_install(ClientFamily::Rust).await;

    let refusal = task_origin_refusal(&database, stopped).await;
    assert_eq!(refusal.code(), &SqlState::DATA_EXCEPTION, "{refusal}");
    assert_eq!(
        refusal.message(),
        "the rerun input of the task 00000000-0000-4000-8000-00000000f301 (version 1) is not in the form that \
         the code rewrite reads",
    );
    database.drop().await;
}

/// A live task retry list with an old code text in a form that no writer
/// writes (white space after the separators) stops the task origin
/// migration with the task and the list, and the migration rolls back.
#[tokio::test]
async fn a_task_retry_list_not_in_the_compact_form_stops_the_task_origin_migration() {
    let database = database_before_the_run_tables_with(STORED_CODES_BEFORE_THE_TASK_ORIGIN).await;
    database
        .execute(
            r#"UPDATE horsies_tasks
               SET task_options = '{"retry_policy": {"retry_for": ["WORKFLOW_FAILED"]}}'
               WHERE task_name = 'codes.kept'"#,
        )
        .await;

    let stopped = database.advance_install(ClientFamily::Rust).await;

    let refusal = task_origin_refusal(&database, stopped).await;
    assert_eq!(refusal.code(), &SqlState::DATA_EXCEPTION, "{refusal}");
    assert_eq!(
        refusal.message(),
        r#"the retry_for list of the task 00000000-0000-4000-8000-00000000f203 is not in the compact form that the code rewrite reads: ["WORKFLOW_FAILED"]"#,
    );
    database.drop().await;
}

/// Rows of a database before the run tables that store renamed keys with
/// their old text: a run result and run errors with the error data of
/// engine codes, a child failure with an escaped NUL in its summary, a run
/// expiry with its policy value, node results with each engine data form,
/// quarantine records that a pending record names by its digest, and
/// recovery failures with each renamed case. Beside them: old key texts in
/// an ok value, in the data of a custom code, in data that is not in the
/// form of a writer, in a child summary output and as a data value.
const STORED_KEYS_BEFORE_THE_RUN_TABLES: &str = r#"
INSERT INTO horsies_workflows (
    id, name, definition_key, status, on_error, output_task_index, success_policy, result, error,
    parent_workflow_id, parent_task_index, root_workflow_id, depth, sent_at, created_at, started_at,
    completed_at, updated_at, trace_carrier, trace_id, command_fingerprint_version, command_fingerprint
)
SELECT s.id::uuid, s.name, NULL, s.status, 'fail', NULL, NULL, s.result, s.error, NULL, NULL, s.id::uuid, 0,
       now(), now(), now(), now(), now(), NULL, NULL, NULL, NULL
FROM (VALUES
    ('00000000-0000-4000-8000-00000000f001', 'keys.child', 'FAILED',
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_OUTPUT_SKIPPED"},"data":{"workflow_id":"00000000-0000-4000-8000-00000000f001","output_node_id":"n1","output_task_index":1,"output_task_name":"keys.task"},"message":"m"}}',
     '{"exception":null,"error_code":{"__builtin_task_code__":"SUB_WORKFLOW_FAILED"},"data":null,"message":"m","sub_workflow_id":"00000000-0000-4000-8000-00000000f009","sub_workflow_summary":{"status":"FAILED","output":null,"total_nodes":1,"completed_nodes":0,"failed_nodes":1,"skipped_nodes":0,"error_summary":"e \u0000"}}'),
    ('00000000-0000-4000-8000-00000000f002', 'keys.expired', 'EXPIRED', NULL,
     '{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_EXPIRED"},"data":{"policy":"paused_workflow_cancel_after","older_than_seconds":60},"message":"m"}'),
    ('00000000-0000-4000-8000-00000000f003', 'keys.recovery', 'FAILED', NULL,
     '{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_RECOVERY_LIMIT_REACHED"},"data":{"workflow_id":"00000000-0000-4000-8000-00000000f003","case":"terminal_workflow_running","task_index":null,"failed_passes":3,"exception_type":"E"},"message":"m"}'),
    ('00000000-0000-4000-8000-00000000f004', 'keys.user', 'COMPLETED',
     '{"__h_task_result__":true,"ok":{"workflow_id":"u","task_index":1,"sub_workflow_id":"s","case":"terminal_workflow_running"},"err":null}',
     '{"exception":null,"error_code":"KEYS_CUSTOM","data":{"workflow_id":"u","task_index":1},"message":"m"}'),
    ('00000000-0000-4000-8000-00000000f005', 'keys.user_form', 'FAILED', NULL,
     '{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_ENQUEUE_FAILED"},"data":{"workflow_id":"u","task_index":1,"note":"n"},"message":"m"}')
) AS s(id, name, status, result, error);
INSERT INTO horsies_workflow_tasks (
    id, workflow_id, task_index, node_id, task_name, input, queue_name, priority, dependencies, args_from,
    workflow_ctx_from, allow_failed_deps, join_type, min_success, task_options, max_retries, execution,
    good_until, retention_class_key, downstream_subworkflow, status, task_id, is_subworkflow, sub_workflow_id,
    sub_workflow_name, sub_definition_key, sub_workflow_params, sub_workflow_summary, result, error,
    created_at, started_at, completed_at
)
SELECT ('00000000-0000-4000-8000-00000000f1' || lpad(n.position::text, 2, '0'))::uuid,
       '00000000-0000-4000-8000-00000000f001', n.position, 'n' || n.position, 'keys.task', '{}', 'default', 50,
       '{}', NULL, NULL, FALSE, 'all', NULL, NULL, 0, 'ISOLATED', NULL, 'forever', 'NONE', 'FAILED', NULL,
       FALSE, NULL, NULL, NULL, NULL, NULL, n.result, NULL, now(), NULL, NULL
FROM (VALUES
    (0, '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_ENQUEUE_FAILED"},"data":{"workflow_id":"00000000-0000-4000-8000-00000000f001","task_index":0},"message":"m"}}'),
    (1, '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"SUBWORKFLOW_DEPTH_LIMIT_REACHED"},"data":{"workflow_id":"00000000-0000-4000-8000-00000000f001","task_index":1},"message":"m"}}'),
    (2, '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKER_SERIALIZATION_ERROR"},"data":{"workflow_id":"00000000-0000-4000-8000-00000000f001","task_index":2},"message":"m"}}'),
    (3, '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"RESULT_DESERIALIZATION_ERROR"},"data":{"workflow_id":"00000000-0000-4000-8000-00000000f009"},"message":"m"}}'),
    (4, '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_START_INCOMPLETE"},"data":{"workflow_id":"00000000-0000-4000-8000-00000000f001","recovery":"r"},"message":"m"}}'),
    (5, '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"SUB_WORKFLOW_FAILED"},"data":null,"message":"m","sub_workflow_id":"00000000-0000-4000-8000-00000000f009","sub_workflow_summary":{"status":"COMPLETED","output":{"workflow_id":1.50},"total_nodes":1,"completed_nodes":1,"failed_nodes":0,"skipped_nodes":0,"error_summary":null}}}'),
    (6, '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKER_SERIALIZATION_ERROR"},"data":{"task_name":"keys.task","field":"workflow_id"},"message":"m"}}'),
    (7, '{"__h_task_result__":true,"ok":{"task_index":7,"output_task_index":1},"err":null}')
) AS n(position, result);
INSERT INTO horsies_workflow_phase2_quarantine (
    task_id, workflow_id, workflow_node_row_id, terminalization_kind, terminal_at, retention_class_key,
    history_schema_version, result_envelope_version, result_payload, result_digest, quarantined_at
)
SELECT q.id::uuid, '00000000-0000-4000-8000-00000000f001', q.node::uuid, 'FAIL_RUNNING', now(), 'forever', 1, 1,
       convert_to(q.payload, 'UTF8'), sha256(convert_to(q.payload, 'UTF8')), now()
FROM (VALUES
    ('00000000-0000-4000-8000-00000000f200', '00000000-0000-4000-8000-00000000f100',
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKER_SERIALIZATION_ERROR"},"data":{"workflow_id":"00000000-0000-4000-8000-00000000f001","task_index":0},"message":"m"}}'),
    ('00000000-0000-4000-8000-00000000f205', '00000000-0000-4000-8000-00000000f105',
     '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"SUB_WORKFLOW_FAILED"},"data":null,"message":"m","sub_workflow_id":"00000000-0000-4000-8000-00000000f009","sub_workflow_summary":{"status":"FAILED","output":null,"total_nodes":1,"completed_nodes":0,"failed_nodes":1,"skipped_nodes":0,"error_summary":null}}}'),
    ('00000000-0000-4000-8000-00000000f207', '00000000-0000-4000-8000-00000000f107',
     '{"__h_task_result__":true,"ok":{"workflow_id":"u"},"err":null}')
) AS q(id, node, payload);
INSERT INTO horsies_workflow_phase2_pending (
    task_id, workflow_id, workflow_node_row_id, terminalization_kind, recovery_source, history_class,
    history_anchor, history_schema_version, result_digest, quarantine_task_id, created_at, attempt_count,
    last_attempt_at, last_failure_class
)
SELECT q.task_id, q.workflow_id, q.workflow_node_row_id, 'FAIL_RUNNING', 'QUARANTINE', NULL, NULL, 1,
       q.result_digest, q.task_id, now(), 0, NULL, NULL
FROM horsies_workflow_phase2_quarantine AS q;
INSERT INTO horsies_workflow_recovery_failures (
    workflow_id, failed_passes, last_pass_id, first_failed_at, last_failed_at, last_case, last_task_index,
    last_error_type
)
VALUES
    ('00000000-0000-4000-8000-00000000f001', 1, gen_random_uuid(), now(), now(), 'ready_subworkflow_not_started', 0, 'E'),
    ('00000000-0000-4000-8000-00000000f002', 2, gen_random_uuid(), now(), now(), 'terminal_workflow_running', NULL, 'E'),
    ('00000000-0000-4000-8000-00000000f003', 3, gen_random_uuid(), now(), now(), 'pending_terminal_deps', 1, 'E');
"#;

/// The run-table migration writes the new keys of the error data of an
/// engine code (the RUN_OUTPUT_SKIPPED result, the RUN_RECOVERY_LIMIT_REACHED
/// error with its case), the new child keys of an error (its other bytes,
/// an escaped NUL included, stay) and the new policy value of a RUN_EXPIRED
/// error. Old key texts in an ok value, in the data of a custom code and in
/// data that is not in the form of a writer stay.
#[tokio::test]
async fn the_run_tables_migration_writes_the_new_keys_of_the_runs() {
    let database = database_before_the_run_tables_with(STORED_KEYS_BEFORE_THE_RUN_TABLES).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the run-tables migration over the stored keys");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT r.name || ' ' || c.place || ' ' || coalesce(c.value, '-')
             FROM horsies_runs AS r
             CROSS JOIN LATERAL (VALUES ('result', r.result), ('error', r.error)) AS c(place, value)
             ORDER BY r.name, c.place DESC",
        )
        .await,
        [
            r#"keys.child result {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"RUN_OUTPUT_SKIPPED"},"data":{"run_id":"00000000-0000-4000-8000-00000000f001","output_node_id":"n1","output_node_index":1,"output_task_name":"keys.task"},"message":"m"}}"#,
            r#"keys.child error {"exception":null,"error_code":{"__builtin_task_code__":"CHILD_RUN_FAILED"},"data":null,"message":"m","child_run_id":"00000000-0000-4000-8000-00000000f009","child_run_summary":{"status":"FAILED","output":null,"total_nodes":1,"completed_nodes":0,"failed_nodes":1,"skipped_nodes":0,"error_summary":"e \u0000"}}"#,
            "keys.expired result -",
            r#"keys.expired error {"exception":null,"error_code":{"__builtin_task_code__":"RUN_EXPIRED"},"data":{"policy":"paused_run_cancel_after","older_than_seconds":60},"message":"m"}"#,
            "keys.recovery result -",
            r#"keys.recovery error {"exception":null,"error_code":{"__builtin_task_code__":"RUN_RECOVERY_LIMIT_REACHED"},"data":{"run_id":"00000000-0000-4000-8000-00000000f003","case":"all_nodes_terminal_run_active","node_index":null,"failed_passes":3,"exception_type":"E"},"message":"m"}"#,
            r#"keys.user result {"__h_task_result__":true,"ok":{"workflow_id":"u","task_index":1,"sub_workflow_id":"s","case":"terminal_workflow_running"},"err":null}"#,
            r#"keys.user error {"exception":null,"error_code":"KEYS_CUSTOM","data":{"workflow_id":"u","task_index":1},"message":"m"}"#,
            "keys.user_form result -",
            r#"keys.user_form error {"exception":null,"error_code":{"__builtin_task_code__":"RUN_ENQUEUE_FAILED"},"data":{"workflow_id":"u","task_index":1,"note":"n"},"message":"m"}"#,
        ],
    );
    database.drop().await;
}

/// The run-table migration writes the new keys of each engine data form of
/// a node result and the new child keys of a node error, in place. Data of
/// another form, an old key text in a child summary output and in an ok
/// value stay.
#[tokio::test]
async fn the_run_tables_migration_writes_the_new_keys_of_the_nodes() {
    let database = database_before_the_run_tables_with(STORED_KEYS_BEFORE_THE_RUN_TABLES).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the run-tables migration over the stored keys");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT node_index || ' ' || coalesce(result, '-') FROM horsies_graph_nodes ORDER BY node_index",
        )
        .await,
        [
            r#"0 {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"RUN_ENQUEUE_FAILED"},"data":{"run_id":"00000000-0000-4000-8000-00000000f001","node_index":0},"message":"m"}}"#,
            r#"1 {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"CHILD_GRAPH_DEPTH_LIMIT_REACHED"},"data":{"run_id":"00000000-0000-4000-8000-00000000f001","node_index":1},"message":"m"}}"#,
            r#"2 {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKER_SERIALIZATION_ERROR"},"data":{"run_id":"00000000-0000-4000-8000-00000000f001","node_index":2},"message":"m"}}"#,
            r#"3 {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"RESULT_DESERIALIZATION_ERROR"},"data":{"run_id":"00000000-0000-4000-8000-00000000f009"},"message":"m"}}"#,
            r#"4 {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"RUN_START_INCOMPLETE"},"data":{"run_id":"00000000-0000-4000-8000-00000000f001","recovery":"r"},"message":"m"}}"#,
            r#"5 {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"CHILD_RUN_FAILED"},"data":null,"message":"m","child_run_id":"00000000-0000-4000-8000-00000000f009","child_run_summary":{"status":"COMPLETED","output":{"workflow_id":1.50},"total_nodes":1,"completed_nodes":1,"failed_nodes":0,"skipped_nodes":0,"error_summary":null}}}"#,
            r#"6 {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKER_SERIALIZATION_ERROR"},"data":{"task_name":"keys.task","field":"workflow_id"},"message":"m"}}"#,
            r#"7 {"__h_task_result__":true,"ok":{"task_index":7,"output_task_index":1},"err":null}"#,
        ],
    );
    database.drop().await;
}

/// The run-table migration writes the new keys into a quarantine payload,
/// its digest is the digest of the new payload, and the pending record that
/// names the quarantine record carries the same digest. A quarantine payload
/// with old key texts only in its ok value keeps its bytes and its digest.
#[tokio::test]
async fn the_run_tables_migration_writes_the_new_keys_of_a_quarantine_record_and_its_digests() {
    let database = database_before_the_run_tables_with(STORED_KEYS_BEFORE_THE_RUN_TABLES).await;
    let digests_before = first_column_texts(
        &database,
        "SELECT task_id::text || ' ' || encode(result_digest, 'hex')
         FROM horsies_workflow_phase2_quarantine ORDER BY task_id",
    )
    .await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the run-tables migration over the stored keys");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT q.task_id::text || ' ' || convert_from(q.result_payload, 'UTF8') || ' '
                 || (q.result_digest = sha256(q.result_payload))::text || ' '
                 || (p.result_digest = q.result_digest)::text
             FROM horsies_run_phase2_quarantine AS q
             JOIN horsies_run_phase2_pending AS p ON p.quarantine_task_id = q.task_id
             ORDER BY q.task_id",
        )
        .await,
        [
            r#"00000000-0000-4000-8000-00000000f200 {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKER_SERIALIZATION_ERROR"},"data":{"run_id":"00000000-0000-4000-8000-00000000f001","node_index":0},"message":"m"}} true true"#,
            r#"00000000-0000-4000-8000-00000000f205 {"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"CHILD_RUN_FAILED"},"data":null,"message":"m","child_run_id":"00000000-0000-4000-8000-00000000f009","child_run_summary":{"status":"FAILED","output":null,"total_nodes":1,"completed_nodes":0,"failed_nodes":1,"skipped_nodes":0,"error_summary":null}}} true true"#,
            r#"00000000-0000-4000-8000-00000000f207 {"__h_task_result__":true,"ok":{"workflow_id":"u"},"err":null} true true"#,
        ],
    );
    let digests_after = first_column_texts(
        &database,
        "SELECT task_id::text || ' ' || encode(result_digest, 'hex')
         FROM horsies_run_phase2_quarantine ORDER BY task_id",
    )
    .await;
    assert_ne!(digests_after[0], digests_before[0]);
    assert_ne!(digests_after[1], digests_before[1]);
    assert_eq!(digests_after[2], digests_before[2]);
    database.drop().await;
}

/// The run-table migration writes the new text of each renamed recovery
/// case of a recovery failure, and the CHECK of the cases then refuses an
/// old case text.
#[tokio::test]
async fn the_run_tables_migration_writes_the_new_recovery_cases() {
    let database = database_before_the_run_tables_with(STORED_KEYS_BEFORE_THE_RUN_TABLES).await;

    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply the run-tables migration over the stored keys");

    assert_eq!(
        first_column_texts(
            &database,
            "SELECT run_id::text || ' ' || last_case || ' ' || coalesce(last_node_index::text, '-')
             FROM horsies_run_recovery_failures ORDER BY run_id",
        )
        .await,
        [
            "00000000-0000-4000-8000-00000000f001 ready_child_graph_not_started 0",
            "00000000-0000-4000-8000-00000000f002 all_nodes_terminal_run_active -",
            "00000000-0000-4000-8000-00000000f003 pending_terminal_deps 1",
        ],
    );
    let refused = database
        .client()
        .batch_execute(
            "UPDATE horsies_run_recovery_failures SET last_case = 'terminal_workflow_running'
             WHERE run_id = '00000000-0000-4000-8000-00000000f002'",
        )
        .await
        .expect_err("the CHECK refuses an old case text");
    assert_eq!(refused.code(), Some(&SqlState::CHECK_VIOLATION));
    database.drop().await;
}

/// Error data and an error that the key rewrite must change but that are
/// not in the compact form of the writers stop the run-table migration
/// before its first write: the refusal names each place with its row
/// count, and the migration rolls back.
#[tokio::test]
async fn a_stored_key_not_in_the_form_of_the_writers_stops_the_run_tables_migration() {
    let database = database_before_the_run_tables_with(STORED_KEYS_BEFORE_THE_RUN_TABLES).await;
    database
        .execute(
            r#"UPDATE horsies_workflow_tasks
               SET result = '{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":{"__builtin_task_code__":"WORKFLOW_ENQUEUE_FAILED"},"data":{"workflow_id": "00000000-0000-4000-8000-00000000f001","task_index":0},"message":"m"}}'
               WHERE task_index = 0;
               UPDATE horsies_workflows
               SET error = '{"exception":null,"error_code":{"__builtin_task_code__":"SUB_WORKFLOW_FAILED"},"data":null,"message":"m", "sub_workflow_id":"00000000-0000-4000-8000-00000000f009","sub_workflow_summary":null}'
               WHERE name = 'keys.child'"#,
        )
        .await;

    let stopped = database.advance_install(ClientFamily::Rust).await;

    let refusal = run_tables_refusal(&database, stopped).await;
    assert_eq!(refusal.code(), &SqlState::DATA_EXCEPTION, "{refusal}");
    assert_eq!(
        refusal.message(),
        "stored values that the key rewrite cannot read in the form of the writers: \
         horsies_graph_nodes.result (1 rows); horsies_runs.error (1 rows)",
    );
    database.drop().await;
}

/// An old engine key that the rewrite leaves (inside the ok value of a node
/// result, where no writer writes it) stops the run-table migration at its
/// end check with the place and its row count, and the migration rolls
/// back.
#[tokio::test]
async fn an_old_engine_key_that_the_rewrite_leaves_stops_the_run_tables_migration() {
    let database = database_before_the_run_tables_with(STORED_KEYS_BEFORE_THE_RUN_TABLES).await;
    database
        .execute(
            r#"UPDATE horsies_workflow_tasks
               SET result = '{"__h_task_result__":true,"ok":{"__h_workflow_meta__":{"workflow_id":"u"}},"err":null}'
               WHERE task_index = 7"#,
        )
        .await;

    let stopped = database.advance_install(ClientFamily::Rust).await;

    let refusal = run_tables_refusal(&database, stopped).await;
    assert_eq!(refusal.code(), &SqlState::DATA_EXCEPTION, "{refusal}");
    assert_eq!(
        refusal.message(),
        "a stored key with its old text is left after the key rewrite: horsies_graph_nodes.result (1 rows)",
    );
    database.drop().await;
}

/// A database that 0.8.2 installed: its chain to migration 1009, no line
/// table, and `rows`.
async fn database_of_0_8_2_with(rows: &str) -> MigrationTestDatabase {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(
            ClientFamily::Rust,
            position_of_version(OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION) + 1,
        )
        .await;
    database.execute(rows).await;
    database
}

/// The first upgrade of a 0.8.2 database (chain end 1009, no line table)
/// runs the custom-code check read-only before any write: over a custom
/// code with the new text of a renamed built-in code at each place and an
/// attempt archive of a version that the check does not read, the run ends
/// with each finding, no migration is applied and no line table is made.
#[tokio::test]
async fn a_first_upgrade_of_a_0_8_2_database_over_a_custom_code_named_as_a_built_in_code_writes_nothing(
) {
    let database = database_of_0_8_2_with(CUSTOM_CODES_BEFORE_THE_RUN_TABLES).await;

    let ended = run_upgrade_on(database.url(), &tokio_util::sync::CancellationToken::new()).await;

    assert_eq!(custom_code_findings_of(ended), CUSTOM_CODES_FOUND);
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(position_of_version(OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION) + 1)
    );
    assert!(!relation_exists(&database, "horsies_release_line").await);
    database.drop().await;
}

/// The first upgrade of a 0.8.2 database (chain end 1009, no line table)
/// that holds built-in codes with their old texts and no custom code with
/// a new text: the custom-code check finds nothing, the run applies the
/// chain and settles the first line, and the run-table migration writes
/// the new code texts.
#[tokio::test]
async fn a_first_upgrade_of_a_0_8_2_database_with_old_built_in_code_texts_settles_and_writes_the_new_texts(
) {
    let database = database_of_0_8_2_with(STORED_CODES_BEFORE_THE_RUN_TABLES).await;

    let ended = run_upgrade_on(database.url(), &tokio_util::sync::CancellationToken::new()).await;

    assert!(
        matches!(
            ended,
            Ok(crate::broker::release_line::UpgradeOutcome::FirstLineSettled { line })
                if line == RELEASE_LINE
        ),
        "{ended:?}"
    );
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    assert_eq!(
        first_column_texts(
            &database,
            "SELECT r.name || ' ' || coalesce(r.error, '-') FROM horsies_runs AS r
             WHERE r.name IN ('codes.expired', 'codes.failed') ORDER BY r.name",
        )
        .await,
        [
            r#"codes.expired {"error_code":{"__builtin_task_code__":"RUN_EXPIRED"},"message":"m","data":{"policy":"p"}}"#,
            r#"codes.failed {"error_code":{"__builtin_task_code__":"RUN_SUCCESS_CASE_NOT_MET"},"message":"m","data":null}"#,
        ],
    );
    database.drop().await;
}

/// A build whose chain ends before migration 1021 meets a database that
/// applied migration 1021: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_rerun_in_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = rerun_in_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: RERUN_IN_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// A build whose chain ends before migration 1020 meets a database that
/// applied migration 1020: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_worker_capabilities_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = worker_capabilities_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: WORKER_CAPABILITIES_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// A build whose chain ends before migration 1019 meets a database that
/// applied migration 1019: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_send_in_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = send_in_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: SEND_IN_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// A build whose chain ends before migration 1018 meets a database that
/// applied migration 1018: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_start_refusal_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = start_refusal_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: START_REFUSAL_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// A build whose chain ends before migration 1017 meets a database that
/// applied migration 1017: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_settle_of_an_ended_workflow_node_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = workflow_settle_ended_node_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: WORKFLOW_SETTLE_ENDED_NODE_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// A build whose chain ends before migration 1016 meets a database that
/// applied migration 1016: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_release_of_an_unstarted_attempt_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = release_unstarted_attempt_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: RELEASE_UNSTARTED_ATTEMPT_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// A build whose chain ends before migration 1015 meets a database that
/// applied migration 1015: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_key_horizon_validation_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = key_horizon_validate_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: KEY_HORIZON_VALIDATE_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// A build whose chain ends before migration 1014 meets a database that
/// applied migration 1014: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_key_horizon_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = key_horizon_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: KEY_HORIZON_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// The window CHECK of the key reservations: its definition and whether it
/// is validated.
async fn window_check(database: &MigrationTestDatabase) -> (String, bool) {
    let row = database
        .client()
        .query_one(
            "SELECT pg_get_constraintdef(oid), convalidated FROM pg_constraint \
             WHERE conname = 'horsies_key_reservations_window_range'",
            &[],
        )
        .await
        .expect("read the window CHECK");
    (row.get(0), row.get(1))
}

/// Claims a key with `window` through the key claim of `database`, in a
/// transaction that rolls back: the claim's answer, or the SQLSTATE of its
/// refusal.
async fn claim_with_window(
    database: &MigrationTestDatabase,
    window: &str,
) -> Result<String, String> {
    let client = database.client();
    client
        .batch_execute("BEGIN")
        .await
        .expect("begin the claim transaction");
    let answer = client
        .query_one(
            &format!(
                "SELECT outcome FROM horsies_key_reservation_claim(\
                 decode(repeat('ab', 32), 'hex'), 1::smallint, {window}, 1::smallint, \
                 decode(repeat('cd', 32), 'hex'), gen_random_uuid())"
            ),
            &[],
        )
        .await
        .map(|row| row.get::<_, String>(0))
        .map_err(|error| {
            error
                .code()
                .map(|code| code.code().to_owned())
                .unwrap_or_else(|| error.to_string())
        });
    client
        .batch_execute("ROLLBACK")
        .await
        .expect("roll back the claim transaction");
    answer
}

/// An upgrade over a database that holds a 30-day reservation applies
/// migration 1014, then 1015: after 1014 the CHECK admits 1825 days and is
/// not validated; after 1015 it is validated, the reservation stays, and the
/// key claim takes a window of 1825 days and refuses one a microsecond
/// longer. A database before 1014 refused a window above 30 days.
#[tokio::test]
async fn the_key_horizon_migration_admits_1825_days_over_stored_reservations() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(ClientFamily::Rust, key_horizon_position())
        .await;
    let (before, before_validated) = window_check(&database).await;
    assert!(before.contains("30 days"), "{before}");
    assert!(before_validated);
    assert_eq!(
        claim_with_window(&database, "interval '31 days'").await,
        Err("22023".to_owned())
    );
    database
        .client()
        .batch_execute(
            "INSERT INTO horsies_key_reservations (idempotency_key_digest, key_scope_version, \
             fingerprint_version, command_fingerprint, task_id, disposition, reservation_window, \
             expires_at) VALUES (decode(repeat('ef', 32), 'hex'), 1, 1, \
             decode(repeat('01', 32), 'hex'), gen_random_uuid(), 'TERMINAL', interval '30 days', \
             now() + interval '30 days')",
        )
        .await
        .expect("store a 30-day reservation before the migration");
    database
        .apply_embedded(
            ClientFamily::Rust,
            key_horizon_position(),
            key_horizon_validate_position(),
        )
        .await;
    let (added, added_validated) = window_check(&database).await;
    assert!(added.contains("1825 days"), "{added}");
    assert!(added.contains("NOT VALID"), "{added}");
    assert!(!added_validated, "1014 adds the CHECK NOT VALID");
    database
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply migration 1015 and the rest of the chain");
    let (after, after_validated) = window_check(&database).await;
    assert!(after.contains("1825 days"), "{after}");
    assert!(!after.contains("NOT VALID"), "{after}");
    assert!(after_validated, "the CHECK is validated: {after}");
    let kept: i64 = database
        .client()
        .query_one("SELECT count(*) FROM horsies_key_reservations", &[])
        .await
        .expect("count the reservations")
        .get(0);
    assert_eq!(kept, 1);
    assert_eq!(
        claim_with_window(
            &database,
            "157680000000000::bigint * interval '1 microsecond'"
        )
        .await,
        Ok("APPLIED".to_owned())
    );
    assert_eq!(
        claim_with_window(
            &database,
            "157680000000001::bigint * interval '1 microsecond'"
        )
        .await,
        Err("22023".to_owned())
    );
    let refused_insert = database
        .client()
        .batch_execute(
            "INSERT INTO horsies_key_reservations (idempotency_key_digest, key_scope_version, \
             fingerprint_version, command_fingerprint, task_id, disposition, reservation_window, \
             expires_at) VALUES (decode(repeat('02', 32), 'hex'), 1, 1, \
             decode(repeat('03', 32), 'hex'), gen_random_uuid(), 'LIVE', \
             157680000000001::bigint * interval '1 microsecond', NULL)",
        )
        .await
        .expect_err("the CHECK refuses a window above 1825 days");
    assert_eq!(refused_insert.code(), Some(&SqlState::CHECK_VIOLATION));
    database.drop().await;
}

/// A build whose chain ends before migration 1013 meets a database that
/// applied migration 1013: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_installation_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = installation_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: INSTALLATION_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// The installation row of `database`: the id and the time it was
/// written. Panics unless the table holds exactly one row.
async fn installation_row(
    database: &MigrationTestDatabase,
) -> (uuid::Uuid, chrono::DateTime<chrono::Utc>) {
    let rows = database
        .client()
        .query(
            "SELECT installation_id, recorded_at FROM horsies_installation",
            &[],
        )
        .await
        .expect("read the installation row");
    let [row] = rows.as_slice() else {
        panic!("{} installation rows; the table holds one", rows.len());
    };
    (row.get(0), row.get(1))
}

/// A fresh install writes one installation row with a version 4 id; an
/// install again keeps it; another fresh database gets another id; an
/// upgrade from the migration before 1013 writes one row too.
#[tokio::test]
async fn each_install_writes_one_installation_id_that_a_second_install_keeps() {
    let first = MigrationTestDatabase::create().await;
    first
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    let (first_id, recorded_at) = installation_row(&first).await;
    assert_eq!(first_id.get_version_num(), 4);
    first
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install again");
    assert_eq!(installation_row(&first).await, (first_id, recorded_at));

    let second = MigrationTestDatabase::create().await;
    second
        .install(ClientFamily::Python, InstallLockPlan::fleet())
        .await
        .expect("install into another empty database");
    assert_ne!(installation_row(&second).await.0, first_id);

    let before_1013 = MigrationTestDatabase::create().await;
    before_1013
        .install_first_migrations(ClientFamily::Rust, installation_position())
        .await;
    let absent: Option<String> = before_1013
        .client()
        .query_one("SELECT to_regclass('horsies_installation')::text", &[])
        .await
        .expect("look up the table")
        .get(0);
    assert_eq!(absent, None);
    before_1013
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply migration 1013 and the rest of the chain");
    let (upgraded_id, _) = installation_row(&before_1013).await;
    assert_ne!(upgraded_id, first_id);
    first.drop().await;
    second.drop().await;
    before_1013.drop().await;
}

/// A build whose chain ends before migration 1006 meets a database that
/// applied migration 1006: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_typescript_client_family_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = typescript_client_family_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: TYPESCRIPT_CLIENT_FAMILY_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// A build whose chain ends at migration 1004 meets a database that applied
/// migration 1005: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_claim_generation_by_status_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let position = claim_generation_by_status_position();
    let applied: Vec<AppliedMigration> = chain[..=position].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..position]),
        Classification::AboveChain {
            stored: CLAIM_GENERATION_BY_STATUS_MIGRATION_VERSION,
            family: RUST,
        },
    );
}

/// A build whose chain ends at migration 1003 meets a database that applied
/// migration 1004: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_worker_profile_name_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let applied: Vec<AppliedMigration> = chain[..5].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..4]),
        Classification::AboveChain {
            stored: 1004,
            family: RUST,
        },
    );
}

/// A build whose chain ends at migration 1002 meets a database that applied
/// migration 1003: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_attempt_cancelled_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let applied: Vec<AppliedMigration> = chain[..4].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..3]),
        Classification::AboveChain {
            stored: 1003,
            family: RUST,
        },
    );
}

/// A build whose chain ends at migration 1001 meets a database that applied
/// migration 1002: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_start_command_fingerprint_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let applied: Vec<AppliedMigration> = chain[..3].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..2]),
        Classification::AboveChain {
            stored: 1002,
            family: RUST,
        },
    );
}

/// A build whose chain ends at the baseline meets a database that applied
/// migration 1001: the classification finds a version above its chain, which the stored
/// release line decides.
#[test]
fn a_chain_without_the_lifecycle_record_classifies_it_above_the_chain() {
    let chain = embedded_migrations();
    let applied: Vec<AppliedMigration> = chain[..2].iter().map(succeeded).collect();

    assert_eq!(
        classify(ledger(applied, RUST), &chain[..1]),
        Classification::AboveChain {
            stored: 1001,
            family: RUST,
        },
    );
}

/// The live rows that a 0.8.0 process leaves: a PENDING, a CLAIMED and a
/// RUNNING task, and an attempt row of an earlier attempt of the RUNNING
/// task, each with every column of migration 1000 named.
const ROWS_OF_A_0_8_0_DATABASE: &str = "
INSERT INTO horsies_tasks (
    id, task_name, queue_name, priority, input, task_options, execution, retention_class_key, sent_at,
    created_at, command_fingerprint_version, command_fingerprint, idempotency_key_digest, status,
    enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at, started_at, finalizing_at,
    finalizing_by_worker_id, worker_pid, worker_hostname, worker_process_name, retry_count, max_retries,
    next_retry_at, good_until, is_workflow_task, updated_at, retain_rerun_input, rerun_of_task_id,
    rerun_root_task_id, trace_carrier, trace_id
) VALUES
    ('00000000-0000-4000-8000-00000000a001', 'upgrade.pending', 'default', 100, '{}', NULL,
     'ISOLATED', 'forever', now(), now(), 1, sha256('pending'::bytea), NULL, 'PENDING',
     now(), NULL, NULL, NULL, NULL, NULL,
     NULL, NULL, NULL, NULL, 0, 0,
     NULL, NULL, FALSE, now(), FALSE, NULL, NULL, NULL, NULL),
    ('00000000-0000-4000-8000-00000000a002', 'upgrade.claimed', 'default', 100, '{}', NULL,
     'ISOLATED', 'forever', now(), now(), 1, sha256('claimed'::bytea), NULL, 'CLAIMED',
     now(), now(), 'worker-0.8.0', now() + interval '1 minute', NULL, NULL,
     NULL, NULL, NULL, NULL, 0, 0,
     NULL, NULL, FALSE, now(), FALSE, NULL, NULL, NULL, NULL),
    ('00000000-0000-4000-8000-00000000a003', 'upgrade.running', 'default', 100, '{}', NULL,
     'ISOLATED', 'forever', now(), now(), 1, sha256('running'::bytea), NULL, 'RUNNING',
     now(), now(), 'worker-0.8.0', NULL, now(), now(),
     'worker-0.8.0', 4242, 'host-0.8.0', 'process-0.8.0', 1, 3,
     NULL, NULL, FALSE, now(), FALSE, NULL, NULL, NULL, NULL);
INSERT INTO horsies_task_attempts (
    task_id, attempt, outcome, will_retry, started_at, finished_at, error_code, error_message,
    failed_reason, worker_id, worker_hostname, worker_pid, worker_process_name
) VALUES (
    '00000000-0000-4000-8000-00000000a003', 1, 'FAILED', TRUE, now() - interval '2 minutes',
    now() - interval '1 minute', 'BOOM', 'boom', NULL, 'worker-0.8.0', 'host-0.8.0', 4242,
    'process-0.8.0'
);
";

/// A database at migration 1000 that holds live PENDING, CLAIMED and
/// RUNNING rows and an attempt row gets migration 1001 from the install:
/// every old row keeps NULL in each new column (claims not counted, no
/// phase record), and both new CHECKs exist and are validated against the
/// rows.
#[tokio::test]
async fn a_0_8_0_database_with_live_rows_gets_the_lifecycle_record() {
    let database = MigrationTestDatabase::create().await;
    database.install_baseline_only(ClientFamily::Rust).await;
    database.execute(ROWS_OF_A_0_8_0_DATABASE).await;

    database
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migration 1001 over the live rows");

    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    let tasks: Vec<(String, Option<i32>, bool)> = database
        .client()
        .query(
            "SELECT status::text, attempt_claims, first_claimed_at IS NULL
             FROM horsies_tasks ORDER BY id",
            &[],
        )
        .await
        .expect("read the live rows")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert_eq!(
        tasks,
        vec![
            ("PENDING".to_owned(), None, true),
            ("CLAIMED".to_owned(), None, true),
            ("RUNNING".to_owned(), None, true),
        ]
    );
    let attempts: Vec<(i32, i32)> = database
        .client()
        .query(
            "SELECT attempt, num_nonnulls(
                 phase_record_version, enqueued_at, claimed_at, attempt_claims, first_claimed_at,
                 placed_at, finalizing_at, recorded_by, last_seen_at
             ) FROM horsies_task_attempts ORDER BY attempt",
            &[],
        )
        .await
        .expect("read the attempt rows")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(attempts, vec![(1, 0)]);
    let checks: Vec<(String, bool)> = database
        .client()
        .query(
            "SELECT conname::text, convalidated FROM pg_constraint
             WHERE conname IN (
                 'horsies_tasks_attempt_claims_shape', 'horsies_task_attempts_phase_record_shape'
             )
             ORDER BY conname",
            &[],
        )
        .await
        .expect("read the new checks")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(
        checks,
        vec![
            ("horsies_task_attempts_phase_record_shape".to_owned(), true),
            ("horsies_tasks_attempt_claims_shape".to_owned(), true),
        ]
    );
    database.drop().await;
}

/// The shape of the horsies objects of a database, as one text: the columns
/// of every `horsies_` relation (name, type, length, nullability, default,
/// generation expression, in column order), every constraint definition,
/// every index definition, every `horsies_` sequence (type, bounds, step,
/// cycle), and every `horsies_` function (identity arguments, result, and the
/// MD5 of its body).
async fn schema_shape(database: &MigrationTestDatabase) -> String {
    database
        .client()
        .query_one(
            r#"SELECT jsonb_build_object(
                 'columns', (
                     SELECT jsonb_agg(jsonb_build_array(
                         c.table_name, c.ordinal_position, c.column_name, c.data_type,
                         c.character_maximum_length, c.is_nullable, c.column_default,
                         c.generation_expression
                     ) ORDER BY c.table_name, c.ordinal_position)
                     FROM information_schema.columns AS c
                     WHERE c.table_schema = current_schema() AND c.table_name LIKE 'horsies\_%'
                 ),
                 'constraints', (
                     SELECT jsonb_agg(jsonb_build_array(
                         r.relname, k.conname, k.convalidated, pg_get_constraintdef(k.oid)
                     ) ORDER BY r.relname, k.conname)
                     FROM pg_constraint AS k
                     JOIN pg_class AS r ON r.oid = k.conrelid
                     JOIN pg_namespace AS n ON n.oid = r.relnamespace
                     WHERE n.nspname = current_schema() AND r.relname LIKE 'horsies\_%'
                 ),
                 'indexes', (
                     SELECT jsonb_agg(jsonb_build_array(i.indexname, i.indexdef)
                         ORDER BY i.indexname)
                     FROM pg_indexes AS i
                     WHERE i.schemaname = current_schema() AND i.tablename LIKE 'horsies\_%'
                 ),
                 'sequences', (
                     SELECT jsonb_agg(jsonb_build_array(
                         s.sequencename, s.data_type::text, s.start_value, s.min_value, s.max_value,
                         s.increment_by, s.cycle
                     ) ORDER BY s.sequencename)
                     FROM pg_sequences AS s
                     WHERE s.schemaname = current_schema() AND s.sequencename LIKE 'horsies\_%'
                 ),
                 'functions', (
                     SELECT jsonb_agg(jsonb_build_array(
                         p.proname, pg_get_function_identity_arguments(p.oid),
                         pg_get_function_result(p.oid), md5(p.prosrc)
                     ) ORDER BY p.proname, pg_get_function_identity_arguments(p.oid))
                     FROM pg_proc AS p
                     JOIN pg_namespace AS n ON n.oid = p.pronamespace
                     WHERE n.nspname = current_schema() AND p.proname LIKE 'horsies\_%'
                 )
             )::text"#,
            &[],
        )
        .await
        .expect("read the schema shape")
        .get(0)
}

/// The workflow rows that a 0.8.0 process leaves: a RUNNING workflow whose
/// sub-workflow node links a RUNNING child workflow, each with every column
/// of migration 1000 named.
const WORKFLOWS_OF_A_0_8_0_DATABASE: &str = "
INSERT INTO horsies_workflows (
    id, name, definition_key, status, on_error, output_task_index, success_policy, result, error,
    parent_workflow_id, parent_task_index, root_workflow_id, depth, sent_at, created_at, started_at,
    completed_at, updated_at, trace_carrier, trace_id
) VALUES
    ('00000000-0000-4000-8000-00000000b001', 'upgrade.parent', NULL, 'RUNNING', 'fail', NULL, NULL, NULL, NULL,
     NULL, NULL, '00000000-0000-4000-8000-00000000b001', 0, now(), now(), now(), NULL, now(), NULL, NULL),
    ('00000000-0000-4000-8000-00000000b002', 'upgrade.child', NULL, 'RUNNING', 'fail', NULL, NULL, NULL, NULL,
     '00000000-0000-4000-8000-00000000b001', 0, '00000000-0000-4000-8000-00000000b001', 1, now(), now(), now(),
     NULL, now(), NULL, NULL);
INSERT INTO horsies_workflow_tasks (
    id, workflow_id, task_index, node_id, task_name, input, queue_name, priority, dependencies, args_from,
    workflow_ctx_from, allow_failed_deps, join_type, min_success, task_options, max_retries, execution,
    good_until, retention_class_key, downstream_subworkflow, status, task_id, is_subworkflow, sub_workflow_id,
    sub_workflow_name, sub_definition_key, sub_workflow_params, sub_workflow_summary, result, error,
    created_at, started_at, completed_at
) VALUES (
    '00000000-0000-4000-8000-00000000b011', '00000000-0000-4000-8000-00000000b001', 0, 'n0', 'upgrade.sub', '{}',
    'default', 50, '{}', NULL, NULL, FALSE, 'all', NULL, NULL, NULL, NULL, NULL, NULL, 'NONE', 'RUNNING', NULL,
    TRUE, '00000000-0000-4000-8000-00000000b002', 'child.wf', 'child.key', 'NOT_GIVEN', NULL, NULL, NULL,
    now(), now(), NULL
);
";

/// A database at migration 1000 that holds a RUNNING workflow with a RUNNING
/// child gets migration 1001 from the install: the event table is empty (the
/// migration writes no event for a run that began before it), and its CHECK
/// and its two foreign keys are validated. A pause after the upgrade writes
/// one RUN_PAUSED for the workflow, then one for its child.
#[tokio::test]
async fn a_0_8_0_database_with_workflows_gets_the_event_table_with_no_event() {
    let database = MigrationTestDatabase::create().await;
    database.install_baseline_only(ClientFamily::Rust).await;
    database.execute(WORKFLOWS_OF_A_0_8_0_DATABASE).await;

    database
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migration 1001 over the workflow rows");

    let events: i64 = database
        .client()
        .query_one("SELECT count(*) FROM horsies_run_events", &[])
        .await
        .expect("count the events")
        .get(0);
    assert_eq!(events, 0, "the migration writes no event");
    let constraints: Vec<(String, bool)> = database
        .client()
        .query(
            "SELECT conname::text, convalidated FROM pg_constraint
             WHERE conrelid = 'horsies_run_events'::regclass AND contype IN ('c', 'f')
             ORDER BY conname",
            &[],
        )
        .await
        .expect("read the constraints of the event table")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(
        constraints,
        vec![
            ("horsies_run_events_kind_shape".to_owned(), true),
            ("horsies_run_events_node_fkey".to_owned(), true),
            ("horsies_run_events_run_fkey".to_owned(), true),
        ]
    );

    database
        .execute(&format!(
            "SELECT * FROM horsies_run_pause('00000000-0000-4000-8000-00000000b001', {})",
            crate::broker::release_line::RELEASE_LINE.get()
        ))
        .await;
    let paused: Vec<(String, String)> = database
        .client()
        .query(
            "SELECT run_id::text, event_kind::text FROM horsies_run_events ORDER BY event_id",
            &[],
        )
        .await
        .expect("read the events of the pause")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(
        paused,
        vec![
            (
                "00000000-0000-4000-8000-00000000b001".to_owned(),
                "RUN_PAUSED".to_owned()
            ),
            (
                "00000000-0000-4000-8000-00000000b002".to_owned(),
                "RUN_PAUSED".to_owned()
            ),
        ]
    );
    database.drop().await;
}

/// A database at migration 1001 that holds a RUNNING workflow with a RUNNING
/// child gets migration 1002 from the install: both rows keep NULL in the two
/// new columns (the migration writes no start command), the new CHECK is
/// validated, and an install again changes nothing.
#[tokio::test]
async fn a_1001_database_with_workflows_gets_the_start_command_columns_with_no_value() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(ClientFamily::Rust, 2)
        .await;
    database.execute(WORKFLOWS_OF_A_0_8_0_DATABASE).await;

    database
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1002 to 1013 over the workflow rows");

    let installed = bookkeeping_rows(&database).await;
    assert_eq!(installed, chain_rows(embedded_migrations().len()));
    let workflows: Vec<(String, i32)> = database
        .client()
        .query(
            "SELECT name::text, num_nonnulls(command_fingerprint_version, command_fingerprint)
             FROM horsies_runs ORDER BY name",
            &[],
        )
        .await
        .expect("read the workflow rows")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(
        workflows,
        vec![
            ("upgrade.child".to_owned(), 0),
            ("upgrade.parent".to_owned(), 0),
        ]
    );
    let validated: bool = database
        .client()
        .query_one(
            "SELECT convalidated FROM pg_constraint
             WHERE conname = 'horsies_runs_command_fingerprint_by_origin'",
            &[],
        )
        .await
        .expect("read the new check")
        .get(0);
    assert!(validated);

    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install again");
    assert_eq!(bookkeeping_rows(&database).await, installed);
    database.drop().await;
}

/// A fresh install, an upgrade from migration 1000 with live rows and
/// workflow rows, an upgrade from migration 1001 with workflow rows, an
/// upgrade from migration 1002 with live rows, an upgrade from migration
/// 1003 with a worker snapshot, an upgrade from migration 1004 with live rows
/// through migrations 1005 to 1013, an upgrade from the migration before
/// 1006, an upgrade from the migration before 1007, an upgrade from the
/// migration before 1008, an upgrade from the migration before 1009, an
/// upgrade from the migration before 1010, an upgrade from the migration
/// before 1011, an upgrade from the migration before 1012 and an upgrade
/// from the migration before 1013 end in the same schema: the same columns,
/// constraints, indexes, sequences and functions, and the same bookkeeping.
#[tokio::test]
async fn a_fresh_install_and_an_upgraded_database_end_in_the_same_shape() {
    let fresh = MigrationTestDatabase::create().await;
    fresh
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    let upgraded = MigrationTestDatabase::create().await;
    upgraded.install_baseline_only(ClientFamily::Rust).await;
    upgraded.execute(ROWS_OF_A_0_8_0_DATABASE).await;
    upgraded.execute(WORKFLOWS_OF_A_0_8_0_DATABASE).await;
    upgraded
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1001 to 1013 over the live rows");
    let from_1001 = MigrationTestDatabase::create().await;
    from_1001
        .install_first_migrations(ClientFamily::Rust, 2)
        .await;
    from_1001.execute(WORKFLOWS_OF_A_0_8_0_DATABASE).await;
    from_1001
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1002 to 1013 over the workflow rows");
    let from_1002 = MigrationTestDatabase::create().await;
    from_1002
        .install_first_migrations(ClientFamily::Rust, 3)
        .await;
    from_1002.execute(ROWS_OF_A_0_8_0_DATABASE).await;
    from_1002
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1003 to 1013 over the live rows");
    let from_1003 = MigrationTestDatabase::create().await;
    from_1003
        .install_first_migrations(ClientFamily::Rust, 4)
        .await;
    from_1003.execute(WORKER_STATE_OF_A_1003_DATABASE).await;
    from_1003
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1004 to 1013 over the worker snapshot");
    let from_1004 = MigrationTestDatabase::create().await;
    from_1004
        .install_first_migrations(ClientFamily::Rust, claim_generation_by_status_position())
        .await;
    from_1004.execute(ROWS_OF_A_0_8_0_DATABASE).await;
    from_1004
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1005 to 1013 over the live rows");
    let before_1006 = MigrationTestDatabase::create().await;
    before_1006
        .install_first_migrations(ClientFamily::Rust, typescript_client_family_position())
        .await;
    before_1006
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1006 to 1013");
    let before_1007 = MigrationTestDatabase::create().await;
    before_1007
        .install_first_migrations(ClientFamily::Rust, sub_workflow_failed_code_position())
        .await;
    before_1007
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1007 to 1013");
    let before_1008 = MigrationTestDatabase::create().await;
    before_1008
        .install_first_migrations(
            ClientFamily::Rust,
            retry_policy_keys_and_custom_category_position(),
        )
        .await;
    before_1008
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1008 to 1013");
    let before_1009 = MigrationTestDatabase::create().await;
    before_1009
        .install_first_migrations(ClientFamily::Rust, outputless_plain_result_position())
        .await;
    before_1009
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1009 to 1013");

    let before_1010 = MigrationTestDatabase::create().await;
    before_1010
        .install_first_migrations(
            ClientFamily::Rust,
            terminalization_miss_claim_generation_position(),
        )
        .await;
    before_1010
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1010 to 1013");

    let before_1011 = MigrationTestDatabase::create().await;
    before_1011
        .install_first_migrations(ClientFamily::Rust, run_claim_states_position())
        .await;
    before_1011
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1011 to 1013");

    let before_1012 = MigrationTestDatabase::create().await;
    before_1012
        .install_first_migrations(ClientFamily::Rust, release_line_position())
        .await;
    before_1012
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1012 and 1013");

    let before_1013 = MigrationTestDatabase::create().await;
    before_1013
        .install_first_migrations(ClientFamily::Rust, installation_position())
        .await;
    before_1013
        .advance_install(ClientFamily::Rust)
        .await
        .expect("apply migration 1013 and the rest of the chain");

    let fresh_shape = schema_shape(&fresh).await;
    assert_eq!(fresh_shape, schema_shape(&upgraded).await);
    assert_eq!(fresh_shape, schema_shape(&from_1001).await);
    assert_eq!(fresh_shape, schema_shape(&from_1002).await);
    assert_eq!(fresh_shape, schema_shape(&from_1003).await);
    assert_eq!(fresh_shape, schema_shape(&from_1004).await);
    assert_eq!(fresh_shape, schema_shape(&before_1006).await);
    assert_eq!(fresh_shape, schema_shape(&before_1007).await);
    assert_eq!(fresh_shape, schema_shape(&before_1008).await);
    assert_eq!(fresh_shape, schema_shape(&before_1009).await);
    assert_eq!(fresh_shape, schema_shape(&before_1010).await);
    assert_eq!(fresh_shape, schema_shape(&before_1011).await);
    assert_eq!(fresh_shape, schema_shape(&before_1012).await);
    assert_eq!(fresh_shape, schema_shape(&before_1013).await);
    let fresh_rows = bookkeeping_rows(&fresh).await;
    assert_eq!(fresh_rows, bookkeeping_rows(&upgraded).await);
    assert_eq!(fresh_rows, bookkeeping_rows(&from_1001).await);
    assert_eq!(fresh_rows, bookkeeping_rows(&from_1002).await);
    assert_eq!(fresh_rows, bookkeeping_rows(&from_1003).await);
    assert_eq!(fresh_rows, bookkeeping_rows(&from_1004).await);
    assert_eq!(fresh_rows, bookkeeping_rows(&before_1006).await);
    assert_eq!(fresh_rows, bookkeeping_rows(&before_1007).await);
    assert_eq!(fresh_rows, bookkeeping_rows(&before_1008).await);
    assert_eq!(fresh_rows, bookkeeping_rows(&before_1009).await);
    assert_eq!(fresh_rows, bookkeeping_rows(&before_1010).await);
    assert_eq!(fresh_rows, bookkeeping_rows(&before_1011).await);
    assert_eq!(fresh_rows, bookkeeping_rows(&before_1012).await);
    assert_eq!(fresh_rows, bookkeeping_rows(&before_1013).await);
    fresh.drop().await;
    upgraded.drop().await;
    from_1001.drop().await;
    from_1002.drop().await;
    from_1003.drop().await;
    from_1004.drop().await;
    before_1006.drop().await;
    before_1007.drop().await;
    before_1008.drop().await;
    before_1009.drop().await;
    before_1010.drop().await;
    before_1011.drop().await;
    before_1012.drop().await;
    before_1013.drop().await;
}

/// A database at migration 1002 that holds live PENDING, CLAIMED and RUNNING
/// rows and an attempt row with no phase record gets migration 1003 from the
/// install: the attempt row does not change, both replaced CHECKs exist and
/// are validated against the rows and name the new values (the outcome
/// CANCELLED, the writer CANCEL), the cancel function and the read of the
/// cancelled runs exist, and an install again changes nothing.
#[tokio::test]
async fn a_1002_database_with_live_rows_gets_the_cancelled_attempt() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(ClientFamily::Rust, 3)
        .await;
    database.execute(ROWS_OF_A_0_8_0_DATABASE).await;

    database
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1003 to 1013 over the live rows");

    let installed = bookkeeping_rows(&database).await;
    assert_eq!(installed, chain_rows(embedded_migrations().len()));
    let attempts: Vec<(i32, String, i32)> = database
        .client()
        .query(
            "SELECT attempt, outcome::text, num_nonnulls(phase_record_version, recorded_by)
             FROM horsies_task_attempts ORDER BY attempt",
            &[],
        )
        .await
        .expect("read the attempt rows")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert_eq!(attempts, vec![(1, "FAILED".to_owned(), 0)]);
    let checks: Vec<(String, bool, String)> = database
        .client()
        .query(
            "SELECT conname::text, convalidated, pg_get_constraintdef(oid) FROM pg_constraint
             WHERE conname IN (
                 'horsies_task_attempts_outcome_known', 'horsies_task_attempts_phase_record_shape'
             )
             ORDER BY conname",
            &[],
        )
        .await
        .expect("read the replaced checks")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    let [(outcome_name, outcome_valid, outcome_text), (shape_name, shape_valid, shape_text)] =
        checks.as_slice()
    else {
        panic!("two checks: {checks:?}");
    };
    assert_eq!(outcome_name, "horsies_task_attempts_outcome_known");
    assert!(*outcome_valid);
    assert!(outcome_text.contains("'CANCELLED'"), "{outcome_text}");
    assert_eq!(shape_name, "horsies_task_attempts_phase_record_shape");
    assert!(*shape_valid);
    assert!(shape_text.contains("'CANCEL'"), "{shape_text}");
    let functions: Vec<String> = database
        .client()
        .query(
            "SELECT p.proname::text || '(' || pg_get_function_identity_arguments(p.oid) || ')'
             FROM pg_proc AS p
             WHERE p.proname IN ('horsies_cancel_task', 'horsies_cancelled_claims')
             ORDER BY p.proname",
            &[],
        )
        .await
        .expect("read the functions")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        functions,
        vec![
            // Migration 1012 adds the writer's release line.
            "horsies_cancel_task(p_task_id uuid, p_include_running boolean, p_release_line integer)"
                .to_owned(),
            "horsies_cancelled_claims(p_task_ids uuid[], p_claimed_ats timestamp with time zone[])"
                .to_owned(),
        ]
    );

    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install again");
    assert_eq!(bookkeeping_rows(&database).await, installed);
    database.drop().await;
}

/// A worker snapshot that a worker of a build before migration 1004 leaves,
/// with every column of migration 1000 named: it names no profile.
const WORKER_STATE_OF_A_1003_DATABASE: &str = r#"
INSERT INTO horsies_worker_states (
    worker_id, snapshot_at, hostname, pid, processes, max_claim_batch, max_claim_per_worker,
    cluster_wide_cap, queues, queue_priorities, queue_max_concurrency, recovery_config,
    tasks_running, tasks_claimed, memory_usage_mb, memory_percent, cpu_percent,
    children_memory_mb, worker_started_at, slots_down, class_capacity, telemetry
) VALUES (
    'worker-1003', now(), 'host-1003', 4242, 2, 0, 2,
    NULL, ARRAY['default'], '{}', '{}', '{}',
    0, 0, NULL, NULL, NULL,
    NULL, now(), '[]', '{}', jsonb_build_object('endpoint', jsonb_build_object('state', 'off'))
);
"#;

/// The names that the profile name rule and the CHECK of migration 1004 are
/// compared on: each arm of the rule (the first character, the other
/// characters, the length), a trailing newline and a non-ASCII letter.
fn profile_name_samples() -> Vec<String> {
    use crate::core::config::worker_profile::PROFILE_NAME_MAX_LENGTH;

    let mut samples: Vec<String> = [
        "default",
        "batch-high-memory",
        "v1.2",
        "_internal",
        "9lives",
        "A",
        "",
        "-flag",
        ".hidden",
        "has space",
        "a/b",
        "a\n",
        "caf\u{e9}",
    ]
    .iter()
    .map(|name| (*name).to_owned())
    .collect();
    samples.push("x".repeat(PROFILE_NAME_MAX_LENGTH));
    samples.push("x".repeat(PROFILE_NAME_MAX_LENGTH + 1));
    samples
}

/// A database at migration 1003 that holds a worker snapshot gets migration
/// 1004 from the install:
/// - `profile_name` is `character varying(64)`, nullable, with no default;
/// - the old row keeps NULL (the migration writes no name) and the worker
///   state read gives it as `SnapshotProfile::NotRecorded`;
/// - the CHECK `horsies_worker_states_profile_name_shape` is validated and
///   accepts exactly the names that the profile name rule accepts
///   (`is_valid_profile_name`): a refused name fails with 23514, or with
///   22001 above the column length;
/// - an install again changes nothing.
#[tokio::test]
async fn a_1003_database_with_a_worker_snapshot_gets_the_profile_name_with_no_value() {
    use crate::broker::{PostgresBroker, SnapshotProfile};
    use crate::core::config::worker_profile::is_valid_profile_name;

    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(ClientFamily::Rust, 4)
        .await;
    database.execute(WORKER_STATE_OF_A_1003_DATABASE).await;

    database
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1004 to 1013 over the worker snapshot");

    let installed = bookkeeping_rows(&database).await;
    assert_eq!(installed, chain_rows(embedded_migrations().len()));
    let column = database
        .client()
        .query_one(
            "SELECT format_type(atttypid, atttypmod), attnotnull, atthasdef FROM pg_attribute
             WHERE attrelid = 'horsies_worker_states'::regclass
               AND attname = 'profile_name' AND NOT attisdropped",
            &[],
        )
        .await
        .expect("read the new column");
    let (column_type, not_null, has_default): (String, bool, bool) =
        (column.get(0), column.get(1), column.get(2));
    assert_eq!(column_type, "character varying(64)");
    assert!(!not_null, "a row of an earlier build holds no name");
    assert!(!has_default, "the migration sets no default");
    let stored: Option<String> = database
        .client()
        .query_one(
            "SELECT profile_name FROM horsies_worker_states WHERE worker_id = 'worker-1003'",
            &[],
        )
        .await
        .expect("read the old row")
        .get(0);
    assert_eq!(stored, None, "the migration writes no name");
    let check = database
        .client()
        .query_one(
            "SELECT convalidated, pg_get_constraintdef(oid) FROM pg_constraint
             WHERE conrelid = 'horsies_worker_states'::regclass
               AND conname = 'horsies_worker_states_profile_name_shape'",
            &[],
        )
        .await
        .expect("read the new check");
    let (validated, definition): (bool, String) = (check.get(0), check.get(1));
    assert!(validated);
    assert!(
        definition.contains("'^[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}$'"),
        "{definition}"
    );

    let broker = PostgresBroker::from_test_url(database.url(), ClientFamily::Rust);
    let read = broker.get_worker_state("worker-1003").await;
    broker.close().await;
    let snapshot = read
        .expect("the worker state read answers")
        .expect("the worker reported");
    assert_eq!(snapshot.profile, SnapshotProfile::NotRecorded);

    let refused_codes = [
        SqlState::CHECK_VIOLATION,
        SqlState::STRING_DATA_RIGHT_TRUNCATION,
    ];
    for name in profile_name_samples() {
        let written = database
            .client()
            .execute(
                "UPDATE horsies_worker_states SET profile_name = $1
                 WHERE worker_id = 'worker-1003'",
                &[&name],
            )
            .await;
        let accepted = match written {
            Ok(rows) => {
                assert_eq!(rows, 1, "{name:?}");
                true
            }
            Err(error) => match error.code() {
                Some(code) if refused_codes.contains(code) => false,
                _ => panic!("{name:?}: {error}"),
            },
        };
        assert_eq!(accepted, is_valid_profile_name(&name), "{name:?}");
    }

    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install again");
    assert_eq!(bookkeeping_rows(&database).await, installed);
    database.drop().await;
}

/// The CHECK of migration 1005 on `horsies_tasks`.
const CLAIM_GENERATION_RULE: &str = "horsies_tasks_claim_generation_by_status";

/// A CLAIMED row and a RUNNING row of `worker-1004` with no claim generation
/// (`claimed_at` NULL). No writer leaves such a row; a statement written by
/// hand does. Every column of migration 1000 is named.
const ROWS_WITH_NO_CLAIM_GENERATION: &str = "
INSERT INTO horsies_tasks (
    id, task_name, queue_name, priority, input, task_options, execution, retention_class_key, sent_at,
    created_at, command_fingerprint_version, command_fingerprint, idempotency_key_digest, status,
    enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at, started_at, finalizing_at,
    finalizing_by_worker_id, worker_pid, worker_hostname, worker_process_name, retry_count, max_retries,
    next_retry_at, good_until, is_workflow_task, updated_at, retain_rerun_input, rerun_of_task_id,
    rerun_root_task_id, trace_carrier, trace_id
) VALUES
    ('00000000-0000-4000-8000-00000000c001', 'upgrade.claimed_no_claim', 'default', 100, '{}', NULL,
     'ISOLATED', 'forever', now(), now(), 1, sha256('c001'::bytea), NULL, 'CLAIMED',
     now(), NULL, 'worker-1004', now() + interval '1 minute', NULL, NULL,
     NULL, NULL, NULL, NULL, 0, 0,
     NULL, NULL, FALSE, now(), FALSE, NULL, NULL, NULL, NULL),
    ('00000000-0000-4000-8000-00000000c002', 'upgrade.running_no_claim', 'default', 100, '{}', NULL,
     'ISOLATED', 'forever', now(), now(), 1, sha256('c002'::bytea), NULL, 'RUNNING',
     now(), NULL, 'worker-1004', NULL, now(), NULL,
     NULL, 4242, 'host-1004', 'process-1004', 0, 0,
     NULL, NULL, FALSE, now(), FALSE, NULL, NULL, NULL, NULL);
";

/// The status and whether `claimed_at` is NULL, of each row of
/// [`ROWS_WITH_NO_CLAIM_GENERATION`], in id order.
async fn rows_with_no_claim_generation(database: &MigrationTestDatabase) -> Vec<(String, bool)> {
    database
        .client()
        .query(
            "SELECT status::text, claimed_at IS NULL FROM horsies_tasks
             WHERE id IN (
                 '00000000-0000-4000-8000-00000000c001', '00000000-0000-4000-8000-00000000c002'
             )
             ORDER BY id",
            &[],
        )
        .await
        .expect("read the rows with no claim generation")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// The number of constraints of `horsies_tasks` named [`CLAIM_GENERATION_RULE`].
async fn claim_generation_rules(database: &MigrationTestDatabase) -> i64 {
    database
        .client()
        .query_one(
            "SELECT count(*) FROM pg_constraint
             WHERE conrelid = 'horsies_tasks'::regclass AND conname = $1",
            &[&CLAIM_GENERATION_RULE],
        )
        .await
        .expect("read the constraints of horsies_tasks")
        .get(0)
}

/// A database at migration 1004 that holds a CLAIMED row and a RUNNING row
/// with no claim generation stops at migration 1005:
/// - the install fails with SQLSTATE 23514 and a message that names the
///   table, the rule, the row count and the query that finds the rows;
/// - migration 1005 has no bookkeeping row, the CHECK does not exist, and
///   the rows do not change;
/// - after the rows get a claim generation, the install applies migrations
///   1005 and 1006.
#[tokio::test]
async fn a_1004_database_with_claimed_rows_with_no_claim_generation_stops_at_1005() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(ClientFamily::Rust, claim_generation_by_status_position())
        .await;
    database.execute(ROWS_OF_A_0_8_0_DATABASE).await;
    database.execute(ROWS_WITH_NO_CLAIM_GENERATION).await;

    let stopped = database
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await;

    let refusal = match stopped {
        Err(SchemaInstallError::InMigration {
            version: 1005,
            failure: StatementFailure::StatementRefused { statement, cause },
        }) => {
            assert_eq!(statement, "migration_1005_claim_generation_by_status");
            cause.server_error().clone()
        }
        other => panic!("expected the refusal of migration 1005, got {other:?}"),
    };
    assert_eq!(refusal.code(), &SqlState::CHECK_VIOLATION, "{refusal}");
    for fragment in [
        "horsies_tasks holds CLAIMED or RUNNING rows with no claim generation",
        CLAIM_GENERATION_RULE,
        "Rows: 2.",
        "SELECT id, status, claimed_by_worker_id FROM horsies_tasks \
         WHERE status IN ('CLAIMED', 'RUNNING') AND claimed_at IS NULL.",
    ] {
        assert!(
            refusal.message().contains(fragment),
            "{fragment}: {refusal}"
        );
    }
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(claim_generation_by_status_position())
    );
    assert_eq!(claim_generation_rules(&database).await, 0);
    assert_eq!(
        rows_with_no_claim_generation(&database).await,
        vec![("CLAIMED".to_owned(), true), ("RUNNING".to_owned(), true)]
    );

    database
        .execute(
            "UPDATE horsies_tasks SET claimed_at = now()
             WHERE status IN ('CLAIMED', 'RUNNING') AND claimed_at IS NULL",
        )
        .await;
    database
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1005 to 1013 after each row holds a claim generation");
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    assert_eq!(claim_generation_rules(&database).await, 1);
    database.drop().await;
}

/// A database at migration 1004 whose `horsies_tasks` holds a constraint of
/// the name of the rule of migration 1005 with another predicate gets the
/// rule of migration 1005: the install drops the old constraint and adds
/// the CHECK, validated, which refuses a RUNNING row with no claim
/// generation.
#[tokio::test]
async fn a_1004_database_with_another_constraint_of_the_rule_name_gets_the_rule_of_1005() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(ClientFamily::Rust, claim_generation_by_status_position())
        .await;
    database.execute(ROWS_OF_A_0_8_0_DATABASE).await;
    database
        .execute(&format!(
            "ALTER TABLE horsies_tasks ADD CONSTRAINT {CLAIM_GENERATION_RULE} CHECK (TRUE)"
        ))
        .await;

    database
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("apply migrations 1005 to 1013 over a constraint of the same name");

    let rule = database
        .client()
        .query_one(
            "SELECT convalidated, pg_get_constraintdef(oid) FROM pg_constraint
             WHERE conrelid = 'horsies_tasks'::regclass AND conname = $1",
            &[&CLAIM_GENERATION_RULE],
        )
        .await
        .expect("read the rule");
    let (validated, definition): (bool, String) = (rule.get(0), rule.get(1));
    assert!(validated);
    for fragment in ["'CLAIMED'", "'RUNNING'", "claimed_at IS NOT NULL"] {
        assert!(definition.contains(fragment), "{fragment}: {definition}");
    }
    let cleared = database
        .client()
        .execute(
            "UPDATE horsies_tasks SET claimed_at = NULL
             WHERE id = '00000000-0000-4000-8000-00000000a003'",
            &[],
        )
        .await
        .expect_err("the rule refuses a RUNNING row with no claim generation");
    let refusal = cleared
        .as_db_error()
        .unwrap_or_else(|| panic!("a server error: {cleared}"));
    assert_eq!(refusal.code(), &SqlState::CHECK_VIOLATION, "{refusal}");
    assert_eq!(
        refusal.constraint(),
        Some(CLAIM_GENERATION_RULE),
        "{refusal}"
    );
    database.drop().await;
}

/// A database that applied another text of migration 1001 (its stored
/// checksum differs from this build's) is refused as edited, and nothing is
/// written.
#[tokio::test]
async fn a_changed_text_of_the_lifecycle_record_is_refused_as_edited() {
    let database = MigrationTestDatabase::create().await;
    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    database
        .client()
        .execute(
            "UPDATE horsies_migrations SET checksum = '\\x01'::bytea WHERE version = $1",
            &[&LIFECYCLE_RECORD_MIGRATION_VERSION],
        )
        .await
        .expect("change the stored checksum");
    let before = bookkeeping_rows(&database).await;

    let refused = database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await;

    match refused {
        Err(SchemaInstallError::Refused(SchemaRefusal::MigrationEdited {
            version,
            stored_checksum,
            own_checksum,
        })) => {
            assert_eq!(version, LIFECYCLE_RECORD_MIGRATION_VERSION);
            assert_eq!(stored_checksum, vec![1_u8]);
            assert_eq!(own_checksum, embedded_migrations()[1].checksum.to_vec());
        }
        other => panic!("expected an edited-migration refusal, got {other:?}"),
    }
    assert_eq!(bookkeeping_rows(&database).await, before);
    database.drop().await;
}

// ---- Migration 1006: the client family TYPESCRIPT ----

/// The CHECK `horsies_client_family_family_known` from migration 1006 on,
/// as `pg_get_constraintdef` gives it.
const FAMILY_CHECK_FROM_1006: &str =
    "CHECK ((family = ANY (ARRAY['PYTHON'::text, 'RUST'::text, 'TYPESCRIPT'::text])))";

/// Each CHECK named `horsies_client_family_family_known` on
/// `horsies_client_family`: whether it is validated, and its definition.
async fn family_checks(database: &MigrationTestDatabase) -> Vec<(bool, String)> {
    database
        .client()
        .query(
            "SELECT convalidated, pg_get_constraintdef(oid) FROM pg_constraint
             WHERE conrelid = 'horsies_client_family'::regclass
               AND conname = 'horsies_client_family_family_known'",
            &[],
        )
        .await
        .expect("read the family check")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// Writes `family` into the one family row. `Err` holds the SQLSTATE of a
/// refused write.
async fn write_family(database: &MigrationTestDatabase, family: &str) -> Result<(), SqlState> {
    match database
        .client()
        .execute("UPDATE horsies_client_family SET family = $1", &[&family])
        .await
    {
        Ok(1) => Ok(()),
        Ok(rows) => {
            panic!("the family table holds one row; the write of {family:?} changed {rows}")
        }
        Err(error) => match error.code() {
            Some(code) => Err(code.clone()),
            None => panic!("write the family {family:?}: {error}"),
        },
    }
}

/// A database before migration 1006, of the family `PYTHON` and of the
/// family `RUST`, gets migration 1006 from the install:
/// - before it, the CHECK refuses `TYPESCRIPT` (23514);
/// - after it, the family row keeps its value, and the CHECK exists once,
///   validated, with the predicate of migration 1006: it accepts
///   `TYPESCRIPT` and refuses `GO` and `typescript` (23514);
/// - an install again changes nothing.
#[tokio::test]
async fn a_database_before_1006_of_each_family_gets_the_typescript_family_and_keeps_its_row() {
    for own in [ClientFamily::Python, ClientFamily::Rust] {
        let database = MigrationTestDatabase::create().await;
        database
            .install_first_migrations(own, typescript_client_family_position())
            .await;
        assert_eq!(
            write_family(&database, "TYPESCRIPT").await,
            Err(SqlState::CHECK_VIOLATION),
            "{own:?}"
        );

        database
            .upgrade_install(own, InstallLockPlan::fleet())
            .await
            .expect("apply migrations 1006 to 1013");

        let installed = bookkeeping_rows(&database).await;
        assert_eq!(installed, chain_rows(embedded_migrations().len()));
        assert_eq!(family_row(&database).await.as_deref(), Some(own.as_str()));
        assert_eq!(
            family_checks(&database).await,
            vec![(true, FAMILY_CHECK_FROM_1006.to_owned())]
        );
        assert_eq!(write_family(&database, "TYPESCRIPT").await, Ok(()));
        for refused in ["GO", "typescript"] {
            assert_eq!(
                write_family(&database, refused).await,
                Err(SqlState::CHECK_VIOLATION),
                "{refused:?}"
            );
        }
        assert_eq!(write_family(&database, own.as_str()).await, Ok(()));

        database
            .install(own, InstallLockPlan::fleet())
            .await
            .expect("install again");
        assert_eq!(bookkeeping_rows(&database).await, installed);
        assert_eq!(family_row(&database).await.as_deref(), Some(own.as_str()));
        database.drop().await;
    }
}

/// Migration 1006 leaves the CHECK `horsies_client_family_family_known`
/// with its own predicate whatever the database holds before it: no CHECK
/// of that name (dropped out of band), or a CHECK of that name with another
/// predicate.
#[tokio::test]
async fn migration_1006_gives_the_family_check_its_predicate_whatever_the_database_held() {
    let changes = [
        "ALTER TABLE horsies_client_family DROP CONSTRAINT horsies_client_family_family_known",
        "ALTER TABLE horsies_client_family
             DROP CONSTRAINT horsies_client_family_family_known,
             ADD CONSTRAINT horsies_client_family_family_known CHECK (family IN ('RUST', 'GO'))",
    ];
    for change in changes {
        let database = MigrationTestDatabase::create().await;
        database
            .install_first_migrations(ClientFamily::Rust, typescript_client_family_position())
            .await;
        database.execute(change).await;

        database
            .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
            .await
            .expect("apply migrations 1006 to 1013");

        assert_eq!(
            family_checks(&database).await,
            vec![(true, FAMILY_CHECK_FROM_1006.to_owned())],
            "{change}"
        );
        assert_eq!(family_row(&database).await.as_deref(), Some("RUST"));
        database.drop().await;
    }
}

/// A database whose family row holds `TYPESCRIPT` is of the TypeScript
/// client: the install of a Python and of a Rust client is refused with the
/// stored family before any write, and the install of a TypeScript client
/// finds it ready and writes nothing.
#[tokio::test]
async fn a_typescript_database_refuses_the_install_of_a_python_and_a_rust_client() {
    let database = MigrationTestDatabase::create().await;
    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    assert_eq!(write_family(&database, "TYPESCRIPT").await, Ok(()));
    let before = installed_on(&database).await;

    for own in [ClientFamily::Python, ClientFamily::Rust] {
        let refused = database.install(own, InstallLockPlan::fleet()).await;
        assert!(
            matches!(
                &refused,
                Err(SchemaInstallError::OtherFamily {
                    stored: ClientFamily::TypeScript,
                    own: refused_own,
                }) if *refused_own == own
            ),
            "{refused:?}"
        );
        let message = BrokerError::from(refused.unwrap_err()).to_string();
        assert!(message.contains("the TYPESCRIPT client"), "{message}");
    }
    database
        .install(ClientFamily::TypeScript, InstallLockPlan::fleet())
        .await
        .expect("a TypeScript client installs into a TypeScript database");

    assert_eq!(family_row(&database).await.as_deref(), Some("TYPESCRIPT"));
    assert_eq!(installed_on(&database).await, before);
    database.drop().await;
}

/// A database that holds the whole chain with no family row gets the row
/// `TYPESCRIPT` from the install of a TypeScript client (Python
/// `CompleteInstall`), and no migration runs again.
#[tokio::test]
async fn a_current_database_with_no_family_row_gets_the_typescript_row() {
    let database = MigrationTestDatabase::create().await;
    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .expect("install into an empty database");
    database.execute("DELETE FROM horsies_client_family").await;
    let before = installed_on(&database).await;

    database
        .install(ClientFamily::TypeScript, InstallLockPlan::fleet())
        .await
        .expect("record the family");

    assert_eq!(family_row(&database).await.as_deref(), Some("TYPESCRIPT"));
    assert_eq!(installed_on(&database).await, before);
    database.drop().await;
}

// ---- The family row of an install ----

/// Installs `own` into an empty database: the install reaches the newest
/// migration of the chain and records `own` in the family row.
async fn assert_a_fresh_install_records_its_family(own: ClientFamily) {
    let database = MigrationTestDatabase::create().await;

    database
        .install(own, InstallLockPlan::fleet())
        .await
        .unwrap_or_else(|error| panic!("install {own:?} into an empty database: {error}"));

    let installed = bookkeeping_rows(&database).await;
    assert_eq!(
        installed,
        chain_rows(embedded_migrations().len()),
        "{own:?}"
    );
    assert_eq!(
        installed.last().map(|row| row.0),
        Some(expected_schema_version()),
        "{own:?}"
    );
    assert_eq!(family_row(&database).await.as_deref(), Some(own.as_str()));
    database.drop().await;
}

/// A fresh install of the Python client records `PYTHON` in the transaction
/// of migration 1000 and reaches the newest migration.
#[tokio::test]
async fn a_fresh_python_install_records_its_family_and_reaches_the_newest_migration() {
    assert_a_fresh_install_records_its_family(ClientFamily::Python).await;
}

/// A fresh install of the Rust client records `RUST` in the transaction of
/// migration 1000 and reaches the newest migration.
#[tokio::test]
async fn a_fresh_rust_install_records_its_family_and_reaches_the_newest_migration() {
    assert_a_fresh_install_records_its_family(ClientFamily::Rust).await;
}

/// A fresh install of the TypeScript client records `TYPESCRIPT` and reaches
/// the newest migration: the row is written in the transaction of migration
/// 1006, after its text admits the value.
#[tokio::test]
async fn a_fresh_typescript_install_records_its_family_and_reaches_the_newest_migration() {
    assert_a_fresh_install_records_its_family(ClientFamily::TypeScript).await;
}

/// Each family other than `stored` is refused by the database before any
/// write: its install with `OtherFamily`, and the family check before the
/// first write of its handle with `ClientFamilyMismatch`. Both name the
/// stored family.
async fn assert_each_other_family_is_refused(
    database: &MigrationTestDatabase,
    stored: ClientFamily,
) {
    for own in every_family()
        .into_iter()
        .filter(|family| *family != stored)
    {
        let refused = database.install(own, InstallLockPlan::fleet()).await;
        assert!(
            matches!(
                &refused,
                Err(SchemaInstallError::OtherFamily {
                    stored: refused_stored,
                    own: refused_own,
                }) if *refused_stored == stored && *refused_own == own
            ),
            "the install of {own:?} into a {stored:?} database: {refused:?}"
        );
        let broker = crate::broker::PostgresBroker::from_test_url_observe_only(database.url(), own);
        let checked = broker.ensure_client_family_for_write().await;
        broker.close().await;
        match checked {
            Err(BrokerError::ClientFamilyMismatch {
                stored: recorded,
                own: refused_own,
            }) => {
                assert_eq!(recorded, RecordedFamily::Recorded(stored));
                assert_eq!(refused_own, own);
            }
            other => {
                panic!("the write check of a {own:?} handle on a {stored:?} database: {other:?}")
            }
        }
    }
}

/// A database that a fresh install of one client family made refuses each
/// other family before any write, and keeps refusing it after an install
/// again of its own family. Its bookkeeping and its family row do not
/// change.
#[tokio::test]
async fn a_database_installed_by_a_family_keeps_refusing_another_family() {
    for stored in every_family() {
        let database = MigrationTestDatabase::create().await;
        database
            .install(stored, InstallLockPlan::fleet())
            .await
            .unwrap_or_else(|error| panic!("install {stored:?} into an empty database: {error}"));
        let before = installed_on(&database).await;

        assert_each_other_family_is_refused(&database, stored).await;
        database
            .install(stored, InstallLockPlan::fleet())
            .await
            .unwrap_or_else(|error| panic!("install {stored:?} again: {error}"));
        assert_each_other_family_is_refused(&database, stored).await;

        assert_eq!(installed_on(&database).await, before, "{stored:?}");
        assert_eq!(
            family_row(&database).await.as_deref(),
            Some(stored.as_str())
        );
        database.drop().await;
    }
}

/// Makes the DDL of the text of the migration at `position` of the embedded
/// chain fail with SQLSTATE P0001, through an event trigger: the install
/// stops at that migration, and its transaction rolls back. The text of
/// each migration starts with a line of its own (`-- horsies schema
/// migration <version>: ...`), and the install sends the whole text as one
/// query after the setting of a schema change
/// ([`SCHEMA_CHANGE_STATEMENT_TIMEOUT_SQL`]), so `current_query()` starts
/// with the setting and that line.
async fn fail_the_migration_at(database: &MigrationTestDatabase, position: usize) {
    let first_line = embedded_migrations()[position]
        .script
        .sql()
        .lines()
        .next()
        .expect("the text of a migration has a first line");
    let first_line = format!("{SCHEMA_CHANGE_STATEMENT_TIMEOUT_SQL}\n{first_line}");
    database
        .execute(&format!(
            "CREATE FUNCTION install_migration_probe() RETURNS event_trigger
             LANGUAGE plpgsql AS $$
             BEGIN
                 IF starts_with(current_query(), {first_line}) THEN
                     RAISE EXCEPTION 'injected failure of a migration';
                 END IF;
             END
             $$",
            first_line = sql_literal(&first_line),
        ))
        .await;
    database
        .execute(
            "CREATE EVENT TRIGGER install_migration_probe ON ddl_command_start
             EXECUTE FUNCTION install_migration_probe()",
        )
        .await;
}

/// Removes the event trigger of [`fail_the_migration_at`].
async fn stop_failing_the_migration(database: &MigrationTestDatabase) {
    database
        .execute(
            "DROP EVENT TRIGGER install_migration_probe; \
             DROP FUNCTION install_migration_probe()",
        )
        .await;
}

/// Asserts that `stopped` is the refusal of the text of the migration at
/// `position`, by [`fail_the_migration_at`].
fn assert_stopped_at(stopped: Result<(), SchemaInstallError>, position: usize) {
    match stopped {
        Err(SchemaInstallError::InMigration {
            version,
            failure: StatementFailure::StatementRefused { statement, cause },
        }) => {
            assert_eq!(version, embedded_migrations()[position].version);
            assert_eq!(statement, embedded_migrations()[position].script.name());
            assert_eq!(cause.server_error().code(), &SqlState::RAISE_EXCEPTION);
        }
        other => panic!("expected the refused migration at {position}, got {other:?}"),
    }
}

/// The position of migration `version` in the embedded chain.
fn position_of_version(version: i64) -> usize {
    embedded_migrations()
        .iter()
        .position(|migration| migration.version == version)
        .unwrap_or_else(|| panic!("migration {version} is a link of the chain"))
}

/// Asserts that `database` holds no `horsies_` table, as the install reads
/// it ([`DatabaseState::Empty`]): no bookkeeping, no family row, no release
/// line table.
async fn assert_empty(database: &MigrationTestDatabase, case: &str) {
    let state = database.read_embedded_state().await;
    assert!(
        matches!(state, Ok(DatabaseState::Empty)),
        "{case}: {state:?}"
    );
}

/// Runs the first operation of a second installing process on `database`:
/// a broker of this build in `MigrateAndValidate` mode, of the Rust family.
/// Asserts that it is admitted, and that the database then holds the whole
/// chain, this build's line settled, and the family row `RUST`.
async fn assert_the_next_install_completes_the_chain(database: &MigrationTestDatabase, case: &str) {
    let broker = crate::broker::PostgresBroker::from_test_url(database.url(), ClientFamily::Rust);
    let installed = broker.ensure_schema_initialized().await;
    broker.close().await;
    installed.unwrap_or_else(|error| panic!("{case}: the next installing process: {error}"));
    assert_eq!(
        bookkeeping_rows(database).await,
        chain_rows(embedded_migrations().len()),
        "{case}"
    );
    assert_eq!(
        stored_release_line(database).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql()),
        "{case}"
    );
    assert_eq!(
        family_row(database).await.as_deref(),
        Some("RUST"),
        "{case}"
    );
}

/// A first install into an empty database that stops inside its first
/// transaction (migrations 1000 through 1012) commits nothing: the database
/// stays empty, with no bookkeeping table and no family row, so it never
/// reads as a schema before the release line. The next installing process,
/// of any client family, installs the chain at its first operation and
/// settles this build's line. The stops: a Python install at migration
/// 1001, a TypeScript install at migration 1006 (the one that admits its
/// family), and a Rust install at migrations 1010 and 1011 (which no
/// release before the release line applies) and 1012 (which creates the
/// release line table).
#[tokio::test]
async fn a_first_install_that_stops_before_migration_1012_commits_leaves_an_empty_database() {
    let stops = [
        (ClientFamily::Python, 1),
        (
            ClientFamily::TypeScript,
            admitting_position(ClientFamily::TypeScript),
        ),
        (
            ClientFamily::Rust,
            position_of_version(TERMINALIZATION_MISS_CLAIM_GENERATION_MIGRATION_VERSION),
        ),
        (ClientFamily::Rust, run_claim_states_position()),
        (ClientFamily::Rust, release_line_position()),
    ];
    for (family, position) in stops {
        let case = format!(
            "{family:?} stopped at migration {}",
            embedded_migrations()[position].version
        );
        let database = MigrationTestDatabase::create().await;
        fail_the_migration_at(&database, position).await;

        let stopped = database.install(family, InstallLockPlan::fleet()).await;

        assert_stopped_at(stopped, position);
        assert_empty(&database, &case).await;
        stop_failing_the_migration(&database).await;
        assert_the_next_install_completes_the_chain(&database, &case).await;
        database.drop().await;
    }
}

/// A Python or a Rust first install that stops after its first transaction
/// committed (at migration 1013, after the release line table exists, with
/// no row) keeps the family row that the first transaction wrote: the
/// database belongs to the family that started the install, and the
/// install of each other family is refused before any write. The next
/// install at the first operation of the same family applies the rest of
/// the chain and settles this build's line.
#[tokio::test]
async fn a_python_or_rust_install_that_stops_after_its_first_transaction_keeps_its_family() {
    let position = installation_position();
    for stored in [ClientFamily::Python, ClientFamily::Rust] {
        let database = MigrationTestDatabase::create().await;
        fail_the_migration_at(&database, position).await;

        let stopped = database.install(stored, InstallLockPlan::fleet()).await;

        assert_stopped_at(stopped, position);
        assert_eq!(bookkeeping_rows(&database).await, chain_rows(position));
        assert_eq!(
            family_row(&database).await.as_deref(),
            Some(stored.as_str())
        );

        stop_failing_the_migration(&database).await;
        assert_each_other_family_is_refused(&database, stored).await;
        assert_eq!(bookkeeping_rows(&database).await, chain_rows(position));
        database
            .install(stored, InstallLockPlan::fleet())
            .await
            .unwrap_or_else(|error| panic!("{stored:?} completes its install: {error}"));
        assert_eq!(
            bookkeeping_rows(&database).await,
            chain_rows(embedded_migrations().len())
        );
        assert_eq!(
            family_row(&database).await.as_deref(),
            Some(stored.as_str())
        );
        assert_eq!(
            stored_release_line(&database).await,
            ("SETTLED".to_owned(), RELEASE_LINE.as_sql())
        );
        database.drop().await;
    }
}

/// The longest a test waits for a first install to reach the migration that
/// [`stall_the_migration_at`] holds, and the longest that the hold lasts
/// before the trigger fails the migration.
const INSTALL_STALL_WAIT: Duration = Duration::from_secs(60);

/// The start of the query that sends the text of the migration at
/// `position` of the embedded chain: the setting of a schema change
/// ([`SCHEMA_CHANGE_STATEMENT_TIMEOUT_SQL`]) and the first line of the text
/// (`-- horsies schema migration <version>: ...`).
fn migration_query_start(position: usize) -> String {
    let first_line = embedded_migrations()[position]
        .script
        .sql()
        .lines()
        .next()
        .expect("the text of a migration has a first line");
    format!("{SCHEMA_CHANGE_STATEMENT_TIMEOUT_SQL}\n{first_line}")
}

/// Holds the install of the migration at `position` of the embedded chain
/// at its first DDL command, through an event trigger, as a process that
/// stops there: the trigger counts the hold in the sequence
/// `install_stall_reached` (`nextval` is not transactional, so the test
/// sees it at once), then sleeps for [`INSTALL_STALL_WAIT`] and fails the
/// migration. The test ends the session of the install first
/// ([`end_the_stalled_install`]). The objects are not `horsies_` objects,
/// so the install does not classify them.
async fn stall_the_migration_at(database: &MigrationTestDatabase, position: usize) {
    database
        .execute("CREATE SEQUENCE install_stall_reached")
        .await;
    database
        .execute(&format!(
            "CREATE FUNCTION install_stall_probe() RETURNS event_trigger
             LANGUAGE plpgsql AS $$
             BEGIN
                 IF starts_with(current_query(), {query_start}) THEN
                     PERFORM nextval('install_stall_reached');
                     PERFORM pg_sleep({stall_seconds});
                     RAISE EXCEPTION 'the stalled install was not ended';
                 END IF;
             END
             $$",
            query_start = sql_literal(&migration_query_start(position)),
            stall_seconds = INSTALL_STALL_WAIT.as_secs(),
        ))
        .await;
    database
        .execute(
            "CREATE EVENT TRIGGER install_stall_probe ON ddl_command_start
             EXECUTE FUNCTION install_stall_probe()",
        )
        .await;
}

/// Waits until the install reached the hold of [`stall_the_migration_at`].
/// Panics with the outcome of `install` when it ends first.
async fn wait_until_the_install_stalls(
    database: &MigrationTestDatabase,
    install: &mut tokio::task::JoinHandle<Result<(), BrokerError>>,
) {
    let until = tokio::time::Instant::now() + INSTALL_STALL_WAIT;
    loop {
        if install.is_finished() {
            let ended = install.await.expect("the first install task joins");
            panic!("the first install ended before it reached its stall: {ended:?}");
        }
        let reached: bool = database
            .client()
            .query_one("SELECT is_called FROM install_stall_reached", &[])
            .await
            .expect("read the stall sequence")
            .get(0);
        if reached {
            return;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "the install never reached its stall"
        );
        sleep(Duration::from_millis(25)).await;
    }
}

/// Ends the session of the install held at the migration at `position`
/// with `pg_terminate_backend`, as a process that dies or a cut connection
/// ends it, and waits until the server ended it: the server rolls the open
/// transaction back and frees the session's locks. Exactly one session
/// runs that migration.
async fn end_the_stalled_install(database: &MigrationTestDatabase, position: usize) {
    let stalled: i32 = database
        .client()
        .query_one(
            "SELECT pid FROM pg_stat_activity
             WHERE datname = current_database()
               AND pid <> pg_backend_pid()
               AND starts_with(query, $1)",
            &[&migration_query_start(position)],
        )
        .await
        .expect("one session runs the stalled migration")
        .get(0);
    let wait_ms = i64::try_from(INSTALL_STALL_WAIT.as_millis()).expect("the wait fits i64");
    let ended: bool = database
        .client()
        .query_one("SELECT pg_terminate_backend($1, $2)", &[&stalled, &wait_ms])
        .await
        .expect("end the session of the stalled install")
        .get(0);
    assert!(ended, "the session of the stalled install did not end");
}

/// Removes the event trigger, its function and the sequence of
/// [`stall_the_migration_at`].
async fn stop_stalling(database: &MigrationTestDatabase) {
    database
        .execute(
            "DROP EVENT TRIGGER install_stall_probe;
             DROP FUNCTION install_stall_probe();
             DROP SEQUENCE install_stall_reached;",
        )
        .await;
}

/// A first install whose session ends inside its first transaction: it is
/// held at the first DDL command of migration 1012, after migrations 1000
/// to 1011 ran. While it is held, no other session sees the bookkeeping
/// table or the release line table. When its session ends, the server rolls
/// the whole transaction back: the database is empty and the install lock
/// is free. A second installing process installs the chain at its first
/// operation and settles this build's line.
#[tokio::test]
async fn a_first_install_ended_inside_its_first_transaction_is_completed_by_the_next_install() {
    let database = MigrationTestDatabase::create().await;
    let position = release_line_position();
    stall_the_migration_at(&database, position).await;
    let first_broker =
        crate::broker::PostgresBroker::from_test_url(database.url(), ClientFamily::Rust);
    let mut first = tokio::spawn(async move {
        let installed = first_broker.ensure_schema_initialized().await;
        first_broker.close().await;
        installed
    });

    wait_until_the_install_stalls(&database, &mut first).await;
    assert!(!relation_exists(&database, MIGRATIONS_TABLE).await);
    assert!(!relation_exists(&database, "horsies_release_line").await);
    end_the_stalled_install(&database, position).await;
    let ended = tokio::time::timeout(INSTALL_STALL_WAIT, first)
        .await
        .expect("the first install ends with its session")
        .expect("the first install task joins");

    assert!(ended.is_err(), "the first install: {ended:?}");
    assert_empty(&database, "after the end of the first install's session").await;
    let lock_free = database.hold_lock(install_lock_key()).await;
    drop(lock_free);
    stop_stalling(&database).await;
    assert_the_next_install_completes_the_chain(&database, "after a stalled first install").await;
    database.drop().await;
}

/// The newest migration of each release before the release line: 0.8.0
/// (the baseline alone), 0.8.1 and 0.8.2.
const RELEASES_BEFORE_THE_LINE: [(&str, i64); 3] = [
    ("0.8.0", BASELINE_MIGRATION_VERSION),
    ("0.8.1", TYPESCRIPT_CLIENT_FAMILY_MIGRATION_VERSION),
    ("0.8.2", OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION),
];

/// A database that a release before the release line installed (its chain,
/// each migration in a transaction of its own, the family row `RUST`, no
/// release line table) is still a schema before the release line: the
/// first operation of an installing broker of this build is refused with
/// `NotYetAdvanced`, and nothing changes. Only `horsies upgrade` installs
/// into it.
#[tokio::test]
async fn a_database_of_a_release_before_the_line_still_refuses_an_installing_broker() {
    for (release, newest) in RELEASES_BEFORE_THE_LINE {
        let database = MigrationTestDatabase::create().await;
        let count = position_of_version(newest) + 1;
        database
            .install_first_migrations(ClientFamily::Rust, count)
            .await;
        let broker =
            crate::broker::PostgresBroker::from_test_url(database.url(), ClientFamily::Rust);

        let refused = broker.ensure_schema_initialized().await;
        broker.close().await;

        assert!(
            matches!(
                &refused,
                Err(BrokerError::ReleaseLine(ReleaseLineRefusal::NotYetAdvanced {
                    stored: crate::broker::release_line::StoredLine::SchemaBeforeLine,
                    own_line: own,
                })) if *own == RELEASE_LINE
            ),
            "{release}: {refused:?}"
        );
        assert_eq!(
            bookkeeping_rows(&database).await,
            chain_rows(count),
            "{release}"
        );
        assert!(
            !relation_exists(&database, "horsies_release_line").await,
            "{release}"
        );
        database.drop().await;
    }
}

/// The count of the migrations of a 0.8.2 database: its chain ends at
/// migration 1009.
fn release_0_8_2_count() -> usize {
    position_of_version(OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION) + 1
}

/// The bound of the migrations that a stopped first upgrade completes by
/// itself is the newest migration of the releases before the release line,
/// and the migrations after it and before 1012 are 1010 and 1011. Each
/// migration that a release applies, and every version at or after 1012 or
/// not in the chain, stays with `horsies upgrade`. The chain of a release
/// holds no such migration.
#[test]
fn only_migrations_1010_and_1011_are_applied_by_no_release_before_the_line() {
    let chain = embedded_migrations();
    let newest_of_the_releases = RELEASES_BEFORE_THE_LINE
        .iter()
        .map(|(_release, newest)| *newest)
        .max()
        .expect("the releases before the line");
    assert_eq!(
        NEWEST_MIGRATION_OF_A_RELEASE_BEFORE_THE_LINE,
        newest_of_the_releases
    );
    let only_this_chain = vec![
        TERMINALIZATION_MISS_CLAIM_GENERATION_MIGRATION_VERSION,
        RUN_CLAIM_STATES_MIGRATION_VERSION,
    ];
    assert_eq!(
        migrations_only_a_chain_with_the_line_applies(chain).collect::<Vec<i64>>(),
        only_this_chain
    );
    for version in only_this_chain {
        assert_eq!(
            schema_end_before_the_line(chain, version),
            SchemaEndBeforeTheLine::FirstUpgradeStopped,
            "{version}"
        );
    }
    for (release, newest) in RELEASES_BEFORE_THE_LINE {
        let released = &chain[..=position_of_version(newest)];
        assert_eq!(
            migrations_only_a_chain_with_the_line_applies(released).count(),
            0,
            "{release}"
        );
        for migration in released {
            assert_eq!(
                schema_end_before_the_line(chain, migration.version),
                SchemaEndBeforeTheLine::AReleaseApplies,
                "{release}: {}",
                migration.version
            );
        }
    }
    for version in [
        65,
        RELEASE_LINE_MIGRATION_VERSION,
        INSTALLATION_MIGRATION_VERSION,
        expected_schema_version(),
    ] {
        assert_eq!(
            schema_end_before_the_line(chain, version),
            SchemaEndBeforeTheLine::AReleaseApplies,
            "{version}"
        );
    }
}

/// Under the install lock, the install of `horsies upgrade` reads the live
/// workers of a build before the release line for every reading with no
/// release line. The install of a first operation reads them only when it
/// continues into a stopped first upgrade. A refused or changed install, a
/// stored line, and a first operation into an empty database, a schema of a
/// release or a table with no row read nothing.
#[test]
fn only_the_upgrade_and_the_completion_of_a_stopped_upgrade_read_the_pre_line_workers() {
    let newest = TERMINALIZATION_MISS_CLAIM_GENERATION_MIGRATION_VERSION;
    let stopped = LineReading::FirstUpgradeStopped { newest };
    let continues = InstallLineVerdict::Continue(ChainSettle::FirstLine(RELEASE_LINE));
    let refused = InstallLineVerdict::Refuse(ReleaseLineRefusal::NotYetAdvanced {
        stored: crate::broker::release_line::StoredLine::SchemaBeforeLine,
        own_line: RELEASE_LINE,
    });
    let without_line = [
        LineReading::NoSchema,
        LineReading::SchemaBeforeLine,
        stopped,
        LineReading::NotSettled,
    ];
    for reading in without_line {
        assert_eq!(
            pre_line_worker_read(InstallLineRule::Upgrade, continues, reading),
            PreLineWorkerRead::Upgrade,
            "{reading:?}"
        );
    }
    for role in [LineRole::Worker, LineRole::Other] {
        let rule = InstallLineRule::FirstOperation(role);
        assert_eq!(
            pre_line_worker_read(rule, continues, stopped),
            PreLineWorkerRead::StoppedFirstUpgrade { newest },
            "{role:?}"
        );
        for reading in [
            LineReading::NoSchema,
            LineReading::SchemaBeforeLine,
            LineReading::NotSettled,
        ] {
            assert_eq!(
                pre_line_worker_read(rule, continues, reading),
                PreLineWorkerRead::NotRead,
                "{role:?}, {reading:?}"
            );
        }
    }
    let settled = LineReading::Stored {
        stage: LineStage::Settled { line: RELEASE_LINE },
        holder: crate::broker::release_line::AdvanceHolder::Abandoned,
    };
    for rule in [
        InstallLineRule::Upgrade,
        InstallLineRule::FirstOperation(LineRole::Worker),
        InstallLineRule::FirstOperation(LineRole::Other),
    ] {
        assert_eq!(
            pre_line_worker_read(rule, continues, settled),
            PreLineWorkerRead::NotRead,
            "{rule:?}"
        );
        for reading in without_line {
            for verdict in [refused, InstallLineVerdict::Changed] {
                assert_eq!(
                    pre_line_worker_read(rule, verdict, reading),
                    PreLineWorkerRead::NotRead,
                    "{rule:?}, {verdict:?}, {reading:?}"
                );
            }
        }
    }
}

/// A database that a first `horsies upgrade` of this build left when it
/// stopped at the migration at `stop`: the chain of the release whose newest
/// migration is `newest_of_release` (each migration in a transaction of its
/// own, the family row `RUST`, no release line table), then the migrations
/// of the upgrade before `stop`, each in a transaction of its own. The
/// upgrade runs as the command runs it, and the text of the migration at
/// `stop` fails ([`fail_the_migration_at`]): the run ends `INSTALL_FAILED`.
async fn database_of_a_stopped_first_upgrade(
    newest_of_release: i64,
    stop: usize,
) -> MigrationTestDatabase {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(
            ClientFamily::Rust,
            position_of_version(newest_of_release) + 1,
        )
        .await;
    fail_the_migration_at(&database, stop).await;

    let ended = run_upgrade_on(database.url(), &tokio_util::sync::CancellationToken::new()).await;

    assert!(
        matches!(
            ended,
            Err(crate::broker::release_line::UpgradeError::InstallFailed { .. })
        ),
        "{ended:?}"
    );
    stop_failing_the_migration(&database).await;
    assert_eq!(bookkeeping_rows(&database).await, chain_rows(stop));
    assert!(!relation_exists(&database, "horsies_release_line").await);
    database
}

/// The first operation of a process of this build in `role` on `database`:
/// a broker in `MigrateAndValidate` mode (it installs), of the Rust family.
async fn first_operation_that_installs(
    database: &MigrationTestDatabase,
    role: LineRole,
) -> Result<(), BrokerError> {
    let broker = crate::broker::PostgresBroker::from_test_url(database.url(), ClientFamily::Rust);
    let ended = broker.ensure_schema_initialized_as(role).await;
    broker.close().await;
    ended
}

/// Asserts that `refused` is the refusal of a schema before the release
/// line: `NotYetAdvanced` with the stored state `SchemaBeforeLine`.
fn assert_refused_before_the_line(refused: &Result<(), BrokerError>, case: &str) {
    assert!(
        matches!(
            refused,
            Err(BrokerError::ReleaseLine(ReleaseLineRefusal::NotYetAdvanced {
                stored: crate::broker::release_line::StoredLine::SchemaBeforeLine,
                own_line: own,
            })) if *own == RELEASE_LINE
        ),
        "{case}: {refused:?}"
    );
}

/// A first `horsies upgrade` from a 0.8.2 database that stopped after
/// migration 1010 committed (it failed at 1011), or after 1011 (it failed at
/// 1012), leaves no release line table and a newest migration that no
/// release applies. The first operation of the next process that installs,
/// a producer or a worker, completes the chain under the install lock and
/// settles this build's line: it applies only the pending migrations (the
/// committed ones keep their install time), and the database holds the
/// whole chain, the family row `RUST` and this build's line.
#[tokio::test]
async fn a_first_upgrade_from_0_8_2_stopped_after_1010_or_1011_is_completed_by_an_install() {
    for stop in [run_claim_states_position(), release_line_position()] {
        for role in [LineRole::Other, LineRole::Worker] {
            let case = format!(
                "stopped at migration {}, {role:?}",
                embedded_migrations()[stop].version
            );
            let database = database_of_a_stopped_first_upgrade(
                OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION,
                stop,
            )
            .await;
            let committed = installed_on(&database).await;

            first_operation_that_installs(&database, role)
                .await
                .unwrap_or_else(|error| panic!("{case}: {error}"));

            assert_eq!(
                bookkeeping_rows(&database).await,
                chain_rows(embedded_migrations().len()),
                "{case}"
            );
            assert_eq!(
                installed_on(&database).await[..stop],
                committed[..],
                "{case}"
            );
            assert_eq!(
                stored_release_line(&database).await,
                ("SETTLED".to_owned(), RELEASE_LINE.as_sql()),
                "{case}"
            );
            assert_eq!(
                family_row(&database).await.as_deref(),
                Some("RUST"),
                "{case}"
            );
            database.drop().await;
        }
    }
}

/// A first `horsies upgrade` that stopped before migration 1010 committed
/// leaves a newest migration that a release before the release line also
/// applies: from 0.8.2 stopped at 1010 (newest 1009: a 0.8.2 database),
/// from 0.8.1 stopped at 1008 (newest 1007), from 0.8.0 stopped at 1002
/// (newest 1001). No stored fact tells it from a database of a release: the
/// first operation of a process that installs is still refused with
/// `NotYetAdvanced`, and nothing changes. A rerun of `horsies upgrade`
/// completes it.
#[tokio::test]
async fn a_first_upgrade_that_stopped_before_1010_committed_still_refuses_an_install() {
    let stops = [
        (
            OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION,
            TERMINALIZATION_MISS_CLAIM_GENERATION_MIGRATION_VERSION,
        ),
        (
            TYPESCRIPT_CLIENT_FAMILY_MIGRATION_VERSION,
            RETRY_POLICY_KEYS_AND_CUSTOM_CATEGORY_MIGRATION_VERSION,
        ),
        (
            BASELINE_MIGRATION_VERSION,
            START_COMMAND_FINGERPRINT_MIGRATION_VERSION,
        ),
    ];
    for (newest_of_release, failing) in stops {
        let stop = position_of_version(failing);
        let case = format!("from {newest_of_release}, stopped at migration {failing}");
        let database = database_of_a_stopped_first_upgrade(newest_of_release, stop).await;

        let refused = first_operation_that_installs(&database, LineRole::Worker).await;

        assert_refused_before_the_line(&refused, &case);
        assert_eq!(
            bookkeeping_rows(&database).await,
            chain_rows(stop),
            "{case}"
        );
        assert!(
            !relation_exists(&database, "horsies_release_line").await,
            "{case}"
        );
        let rerun =
            run_upgrade_on(database.url(), &tokio_util::sync::CancellationToken::new()).await;
        assert!(
            matches!(
                rerun,
                Ok(crate::broker::release_line::UpgradeOutcome::FirstLineSettled { line })
                    if line == RELEASE_LINE
            ),
            "{case}: {rerun:?}"
        );
        database.drop().await;
    }
}

/// A first upgrade that stopped after migration 1010 committed admits only
/// a process that installs: the first operation of a process that does not
/// install (`ObserveOnly`, as a producer and as a worker) is refused with
/// `NotYetAdvanced` after its read under the install lock, and changes
/// nothing.
#[tokio::test]
async fn a_stopped_first_upgrade_refuses_a_process_that_does_not_install() {
    let stop = run_claim_states_position();
    let database =
        database_of_a_stopped_first_upgrade(OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION, stop).await;

    for role in [LineRole::Other, LineRole::Worker] {
        let broker = crate::broker::PostgresBroker::from_test_url_observe_only(
            database.url(),
            ClientFamily::Rust,
        );
        let refused = broker.ensure_schema_initialized_as(role).await;
        broker.close().await;
        assert_refused_before_the_line(&refused, &format!("{role:?}"));
    }

    assert_eq!(bookkeeping_rows(&database).await, chain_rows(stop));
    assert!(!relation_exists(&database, "horsies_release_line").await);
    database.drop().await;
}

/// A first upgrade that stopped after migration 1010 committed is not
/// completed while a worker of a build before the release line holds its
/// liveness lock: the install of a first operation reads the live workers
/// under the install lock, as the install of `horsies upgrade` does, and is
/// refused with `PreLineWorkersLive`, with nothing applied. Once the worker
/// releases its lock, the same install completes the chain and settles.
#[tokio::test]
async fn a_stopped_first_upgrade_is_not_completed_beside_a_live_worker_before_the_line() {
    let stop = run_claim_states_position();
    let database =
        database_of_a_stopped_first_upgrade(OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION, stop).await;
    let worker = database
        .live_worker("worker-0.8.2", RecordedTolerance::NotRecorded)
        .await;

    let refused = database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await;

    assert!(
        matches!(
            &refused,
            Err(SchemaInstallError::PreLineWorkersLive {
                stored: crate::broker::release_line::StoredLine::SchemaBeforeLine,
                workers,
                ..
            }) if workers == &vec!["worker-0.8.2".to_owned()]
        ),
        "{refused:?}"
    );
    assert_eq!(bookkeeping_rows(&database).await, chain_rows(stop));
    let released: bool = worker
        .query_one(
            "SELECT pg_advisory_unlock(horsies_worker_liveness_key($1))",
            &[&"worker-0.8.2"],
        )
        .await
        .expect("release the liveness lock")
        .get(0);
    assert!(released);

    database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await
        .unwrap_or_else(|error| panic!("the install after the worker stopped: {error}"));

    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    assert_eq!(
        stored_release_line(&database).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql())
    );
    drop(worker);
    database.drop().await;
}

/// The family row commits in the transaction of the migration that admits
/// its family, or neither commits: in the install of a TypeScript client, a
/// family row that the database refuses rolls migration 1006 back with it
/// (no bookkeeping row, the CHECK of migration 1005, no family row). A row
/// trigger on `horsies_client_family` refuses the insert.
#[tokio::test]
async fn a_refused_family_row_rolls_back_the_migration_that_admits_its_family() {
    let database = MigrationTestDatabase::create().await;
    let admitting = admitting_position(ClientFamily::TypeScript);
    database
        .install_first_migrations(ClientFamily::TypeScript, admitting)
        .await;
    assert_eq!(family_row(&database).await, None);
    let checks_before = family_checks(&database).await;
    database
        .execute(
            "CREATE FUNCTION family_row_probe() RETURNS trigger
             LANGUAGE plpgsql AS $$
             BEGIN
                 RAISE EXCEPTION 'injected refusal of the family row';
             END
             $$;
             CREATE TRIGGER family_row_probe BEFORE INSERT ON horsies_client_family
             FOR EACH ROW EXECUTE FUNCTION family_row_probe();",
        )
        .await;

    let refused = database
        .upgrade_install(ClientFamily::TypeScript, InstallLockPlan::fleet())
        .await;

    match refused {
        Err(SchemaInstallError::InMigration {
            failure: StatementFailure::StatementRefused { statement, cause },
            ..
        }) => {
            assert_eq!(statement, RECORD_CLIENT_FAMILY.name());
            assert_eq!(cause.server_error().code(), &SqlState::RAISE_EXCEPTION);
        }
        other => panic!("expected the refused family row, got {other:?}"),
    }
    assert_eq!(bookkeeping_rows(&database).await, chain_rows(admitting));
    assert_eq!(family_checks(&database).await, checks_before);
    assert_eq!(family_row(&database).await, None);
    database.drop().await;
}

/// The admitted families of the chain are the CHECK of the family row:
/// after each migration, the CHECK `horsies_client_family_family_known`
/// names exactly the families that the migrations up to it admit.
#[tokio::test]
async fn the_admitted_families_of_the_chain_are_the_family_check() {
    let database = MigrationTestDatabase::create().await;
    let chain = embedded_migrations();
    for end in 1..=chain.len() {
        database
            .apply_embedded(ClientFamily::Rust, end - 1, end)
            .await;

        let checks = family_checks(&database).await;
        let [(_, definition)] = checks.as_slice() else {
            panic!("one family CHECK after {end} migrations: {checks:?}");
        };
        for family in every_family() {
            let admitted = chain[..end]
                .iter()
                .any(|migration| migration.admitted_families.contains(&family));
            assert_eq!(
                definition.contains(&format!("'{}'", family.as_str())),
                admitted,
                "{family:?} after {end} migrations: {definition}"
            );
        }
    }
    database.drop().await;
}

/// The database default `statement_timeout` of
/// [`a_default_statement_timeout_does_not_cancel_a_schema_change`]: shorter
/// than [`SCHEMA_CHANGE_SLEEP`].
const DEFAULT_STATEMENT_TIMEOUT_MS: u64 = 200;

/// A schema change that runs longer than [`DEFAULT_STATEMENT_TIMEOUT_MS`].
static SCHEMA_CHANGE_SLEEP: SqlScript =
    SqlScript::new("schema_change_sleep", "SELECT pg_sleep(0.6)");

/// The session `statement_timeout`, as `SHOW` renders it.
static SHOW_STATEMENT_TIMEOUT: TypedStatement = TypedStatement::new(
    "show_statement_timeout",
    "SELECT current_setting('statement_timeout') AS statement_timeout",
    &[],
);

/// A role or database default `statement_timeout` does not cancel a schema
/// change: in a transaction the change sets it to 0 for the transaction; in
/// autocommit the install sets the session value to 0 and sets it back
/// after. The same text run as an ordinary statement is cancelled, so the
/// default is in force on the connection.
#[tokio::test]
async fn a_default_statement_timeout_does_not_cancel_a_schema_change() {
    let database = MigrationTestDatabase::create().await;
    database
        .execute(&format!(
            "ALTER DATABASE \"{}\" SET statement_timeout = '{DEFAULT_STATEMENT_TIMEOUT_MS}ms'",
            database.database.name(),
        ))
        .await;
    let pool = crate::broker::pools::core_pool_for_test_url(database.url());
    let mut connection = pool
        .checkout(CheckoutClass::Batch)
        .await
        .expect("a connection with the database default");
    let lock = InstallLockHeld::acquired(crate::test_support::TEST_WORK_BOUND);

    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, lock.step_deadline())
        .await
        .expect("begin");
    transaction
        .run_schema_change(&SchemaChange::of(&SCHEMA_CHANGE_SLEEP), &lock)
        .await
        .expect("the default does not cancel a change in a transaction");
    transaction
        .commit(lock.step_deadline())
        .await
        .expect("commit");

    run_concurrent_change(
        &mut connection,
        &lock,
        &SCHEMA_CHANGE_SLEEP,
        StatementLog::Off,
    )
    .await
    .expect("the default does not cancel a change in autocommit");
    let rows = connection
        .query(
            &SHOW_STATEMENT_TIMEOUT.bind().finish(),
            lock.step_deadline(),
        )
        .await
        .expect("read the session statement timeout");
    let restored: String = column(
        &one_row(rows, &SHOW_STATEMENT_TIMEOUT).expect("one row"),
        &SHOW_STATEMENT_TIMEOUT,
        "statement_timeout",
    )
    .expect("a text value");
    assert_eq!(restored, format!("{DEFAULT_STATEMENT_TIMEOUT_MS}ms"));

    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, lock.step_deadline())
        .await
        .expect("begin");
    match transaction
        .run_script(&SCHEMA_CHANGE_SLEEP, lock.step_deadline())
        .await
    {
        Err(StatementFailure::StatementRefused {
            cause: RefusalCause::Server(error),
            ..
        }) => assert_eq!(error.code(), &SqlState::QUERY_CANCELED),
        other => panic!("expected the default to cancel an ordinary script, got {other:?}"),
    }
    drop(transaction);
    drop(connection);
    pool.close();
    database.drop().await;
}

// ---- Migration locking ----

/// The locking that each migration of the chain declares, by version. A
/// new migration adds its line; a change of a line is a contract change.
#[test]
fn each_migration_declares_how_it_locks() {
    let declared: Vec<(i64, MigrationLocking)> = embedded_migrations()
        .iter()
        .map(|migration| (migration.version, migration.locking))
        .collect();
    let online = MigrationLocking::Online;
    let exclusive = MigrationLocking::Exclusive;
    assert_eq!(
        declared,
        vec![
            (1000, online),
            (1001, exclusive),
            (1002, exclusive),
            (1003, exclusive),
            (1004, exclusive),
            (1005, exclusive),
            (1006, exclusive),
            (1007, online),
            (1008, online),
            (1009, online),
            (1010, online),
            (1011, online),
            (1012, exclusive),
            (1013, online),
            (1014, online),
            (1015, online),
            (1016, online),
            (1017, online),
            (1018, online),
            (1019, online),
            (1020, online),
            (1021, online),
            (1022, online),
            (1023, online),
            (1024, online),
            (1025, online),
            (1026, online),
            (1027, online),
            (1028, online),
            (1029, online),
            (1030, online),
            (1031, online),
            (1032, online),
            (1033, online),
            (1034, online),
            (1035, exclusive),
            (1036, online),
            (1037, exclusive),
            (1038, online),
            (1039, exclusive),
        ]
    );
}

/// The contract change that each migration of the chain declares, by
/// version: the migrations of 0.8.1 and 0.8.2 (released as stop-all
/// upgrades); the release line (1012); a constraint added to an existing
/// table (1014, 1021, 1024); a function form that an earlier build calls
/// dropped (1018, 1020, 1026); every migration of release line 3 (1030 to
/// 1039, from [`RELEASE_LINE_START_MIGRATION_VERSION`]). A new migration adds
/// its line.
#[test]
fn each_migration_declares_its_contract_change() {
    let needs_advance: Vec<i64> = embedded_migrations()
        .iter()
        .filter(|migration| match migration.contract {
            ContractChange::NeedsAdvance => true,
            ContractChange::Compatible => false,
        })
        .map(|migration| migration.version)
        .collect();
    assert_eq!(
        needs_advance,
        vec![
            1001, 1002, 1003, 1004, 1005, 1006, 1007, 1008, 1009, 1012, 1014, 1018, 1020, 1021,
            1024, 1026, 1030, 1031, 1032, 1033, 1034, 1035, 1036, 1037, 1038, 1039,
        ]
    );
}

/// The migrations that run only in an advance are the `Exclusive` ones and
/// the `NeedsAdvance` ones: the set that the contract snapshot lists.
#[test]
fn the_migrations_of_an_advance_are_the_exclusive_and_the_needs_advance_ones() {
    assert_eq!(
        advance_migration_versions(),
        vec![
            1001, 1002, 1003, 1004, 1005, 1006, 1007, 1008, 1009, 1012, 1014, 1018, 1020, 1021,
            1024, 1026, 1030, 1031, 1032, 1033, 1034, 1035, 1036, 1037, 1038, 1039,
        ]
    );
}

#[test]
fn the_online_lock_wait_is_the_smallest_live_tolerance_within_the_caller_bound() {
    let caller = Duration::from_secs(30);
    let wait = |live| online_lock_wait(live, caller).duration();
    assert_eq!(wait(LiveWorkerTolerances::NoLiveWorker), caller);
    assert_eq!(
        wait(LiveWorkerTolerances::Recorded {
            smallest: Duration::from_secs(8)
        }),
        Duration::from_secs(8)
    );
    assert_eq!(
        wait(LiveWorkerTolerances::Recorded {
            smallest: Duration::from_secs(60)
        }),
        caller
    );
}

/// A tolerance of 0 (`none()`) and an unknown tolerance give 1 ms, never
/// 0, which PostgreSQL reads as no limit.
#[test]
fn the_online_lock_wait_is_never_below_one_millisecond() {
    let caller = Duration::from_secs(30);
    for live in [
        LiveWorkerTolerances::Recorded {
            smallest: Duration::ZERO,
        },
        LiveWorkerTolerances::NotRecorded,
    ] {
        let wait = online_lock_wait(live, caller);
        assert_eq!(wait.duration(), LOCK_WAIT_FLOOR, "{live:?}");
        assert_eq!(wait.setting(), "1ms", "{live:?}");
    }
    assert_eq!(
        online_lock_wait(LiveWorkerTolerances::NoLiveWorker, Duration::ZERO).duration(),
        LOCK_WAIT_FLOOR
    );
}

#[test]
fn the_exclusive_lock_wait_is_the_caller_bound_within_the_server_bounds() {
    assert_eq!(
        exclusive_lock_wait(Duration::from_secs(30)).setting(),
        "30000ms"
    );
    assert_eq!(
        exclusive_lock_wait(Duration::ZERO).duration(),
        LOCK_WAIT_FLOOR
    );
    assert_eq!(
        exclusive_lock_wait(Duration::from_secs(u64::from(u32::MAX))).duration(),
        LOCK_WAIT_SERVER_MAXIMUM
    );
    assert_eq!(
        exclusive_lock_wait(Duration::from_micros(2_500)).setting(),
        "2ms"
    );
}

#[test]
fn the_liveness_form_follows_the_position_of_migration_1012() {
    let chain = embedded_migrations();
    let line_position = chain
        .iter()
        .position(|migration| migration.version == RELEASE_LINE_MIGRATION_VERSION)
        .expect("the chain holds migration 1012");
    assert_eq!(liveness_shape_at(chain, 0), LivenessShape::NoTable);
    assert_eq!(liveness_shape_at(chain, 1), LivenessShape::WithoutTolerance);
    assert_eq!(
        liveness_shape_at(chain, line_position),
        LivenessShape::WithoutTolerance
    );
    assert_eq!(
        liveness_shape_at(chain, line_position + 1),
        LivenessShape::WithTolerance
    );
    assert_eq!(
        release_line_schema_at(chain, line_position),
        ReleaseLineSchema::NotYetCreated
    );
    assert_eq!(
        release_line_schema_at(chain, line_position + 1),
        ReleaseLineSchema::Created
    );
    assert_eq!(
        liveness_shape_at(&test_chain(), 2),
        LivenessShape::WithoutTolerance
    );
}

#[test]
fn each_live_worker_read_has_its_tolerances() {
    assert_eq!(
        live_worker_tolerances(0, 0, None),
        Ok(LiveWorkerTolerances::NoLiveWorker)
    );
    assert_eq!(
        live_worker_tolerances(3, 0, Some(8_000)),
        Ok(LiveWorkerTolerances::Recorded {
            smallest: Duration::from_secs(8)
        })
    );
    assert_eq!(
        live_worker_tolerances(3, 1, Some(8_000)),
        Ok(LiveWorkerTolerances::NotRecorded)
    );
    assert_eq!(
        live_worker_tolerances(2, 2, None),
        Ok(LiveWorkerTolerances::NotRecorded)
    );
    for (live, absent, smallest) in [
        (0, 0, Some(1)),
        (2, 0, None),
        (2, 3, None),
        (2, 0, Some(-1)),
        (-1, 0, None),
    ] {
        assert!(
            live_worker_tolerances(live, absent, smallest).is_err(),
            "{live} {absent} {smallest:?}"
        );
    }
}

/// An `Exclusive` lock or a `NeedsAdvance` contract change runs only in an
/// advance; an `Online` and `Compatible` migration runs at every stage.
#[test]
fn an_exclusive_lock_or_a_contract_change_runs_only_in_an_advance() {
    assert_eq!(
        advance_rule(MigrationLocking::Online, ContractChange::Compatible),
        AdvanceRule::AnyStage
    );
    for (locking, contract) in [
        (MigrationLocking::Online, ContractChange::NeedsAdvance),
        (MigrationLocking::Exclusive, ContractChange::Compatible),
        (MigrationLocking::Exclusive, ContractChange::NeedsAdvance),
    ] {
        assert_eq!(
            advance_rule(locking, contract),
            AdvanceRule::OnlyInAnAdvance,
            "{locking:?} {contract:?}"
        );
    }
}

#[test]
fn only_a_line_settled_at_the_own_line_refuses_a_migration_of_an_advance() {
    let line = |value: u16| ReleaseLine::from_stored(i32::from(value)).expect("a line");
    let own = line(5);
    assert_eq!(
        advance_admission(LineStage::Settled { line: own }, own),
        AdvanceAdmission::ReleaseDefect
    );
    for stage in [
        LineStage::NotSettled,
        LineStage::Settled { line: line(4) },
        LineStage::Settled { line: line(6) },
        LineStage::AdvanceRequested {
            from: line(4),
            to: own,
        },
        LineStage::AdvanceRequested {
            from: own,
            to: line(6),
        },
        LineStage::Migrating {
            from: line(4),
            to: own,
        },
        LineStage::Migrating {
            from: own,
            to: line(6),
        },
    ] {
        assert_eq!(
            advance_admission(stage, own),
            AdvanceAdmission::Admitted,
            "{stage:?}"
        );
    }
}

/// A failure that `after_run` carries without reading it.
fn carried_failure() -> StatementFailure {
    StatementFailure::NotSent {
        statement: "migration_1014_test",
        cause: NotSentCause::ConnectionClosed,
    }
}

fn met_lock_wait() -> RunFailure {
    RunFailure::LockWaitMet {
        version: 1014,
        lock_wait: MigrationLockWait::within_bounds(LOCK_WAIT_FLOOR),
        failure: carried_failure(),
    }
}

#[test]
fn a_met_lock_wait_runs_the_install_again_until_the_last_run() {
    for attempt in 1..INSTALL_MAX_ATTEMPTS {
        match after_run(Err(met_lock_wait()), attempt) {
            AfterRun::RunAgain(RunAgainCause::LockWaitMet { version, lock_wait }) => {
                assert_eq!(version, 1014);
                assert_eq!(lock_wait.duration(), LOCK_WAIT_FLOOR);
            }
            other => panic!("run {attempt}: expected another run, got {other:?}"),
        }
    }
    match after_run(Err(met_lock_wait()), INSTALL_MAX_ATTEMPTS) {
        AfterRun::Finished(Err(SchemaInstallError::LockWaitExhausted {
            version,
            lock_wait,
            failure,
        })) => {
            assert_eq!(version, 1014);
            assert_eq!(lock_wait, LOCK_WAIT_FLOOR);
            assert_eq!(failure.statement(), "migration_1014_test");
        }
        other => panic!("expected LockWaitExhausted, got {other:?}"),
    }
}

/// A statement failure of a migration transaction carries the version of
/// the migration; a met lock wait and every other failure stay as they are.
#[test]
fn a_statement_failure_of_a_migration_transaction_carries_its_version() {
    match in_migration(
        RunFailure::Install(SchemaInstallError::Statement(carried_failure())),
        1024,
    ) {
        RunFailure::Install(SchemaInstallError::InMigration {
            version: 1024,
            failure,
        }) => assert_eq!(failure.statement(), carried_failure().statement()),
        other => panic!("expected InMigration, got {other}"),
    }
    assert!(matches!(
        in_migration(met_lock_wait(), 1024),
        RunFailure::LockWaitMet { version: 1014, .. }
    ));
    assert!(matches!(
        in_migration(
            RunFailure::Install(SchemaInstallError::ReleaseLineChanged),
            1024
        ),
        RunFailure::Install(SchemaInstallError::ReleaseLineChanged)
    ));
}

#[test]
fn a_run_without_a_lock_wait_or_a_deadlock_ends_the_install() {
    assert!(matches!(after_run(Ok(()), 1), AfterRun::Finished(Ok(()))));
    let other = RunFailure::Install(SchemaInstallError::Statement(carried_failure()));
    assert!(matches!(
        after_run(Err(other), 1),
        AfterRun::Finished(Err(SchemaInstallError::Statement(_)))
    ));
}

/// The failure is a real 55P03 server error, so the flag proves the
/// classification of SQLSTATE class 55, not a retryable cause of its own.
#[tokio::test]
async fn an_exhausted_lock_wait_is_a_retryable_statement_failure_of_the_broker() {
    let exhausted = SchemaInstallError::LockWaitExhausted {
        version: 1014,
        lock_wait: LOCK_WAIT_FLOOR,
        failure: StatementFailure::StatementRefused {
            statement: "migration_1014_test",
            cause: RefusalCause::Server(Box::new(
                crate::test_support::raised_server_error("55P03", "test lock wait").await,
            )),
        },
    };
    assert!(!exhausted.is_deadlock());
    let message = exhausted.to_string();
    assert!(message.contains("schema migration 1014"), "{message}");
    assert!(message.contains("1 ms"), "{message}");
    let broker = BrokerError::from(exhausted);
    assert!(matches!(broker, BrokerError::Statement(_)), "{broker:?}");
    assert!(broker.is_retryable());
}

/// Only a refusal with 55P03 is a met lock wait; it keeps the version and
/// the wait, and it is carried under the script name of the migration,
/// whichever statement of the transaction met the wait. Another refusal
/// stays as it is.
#[tokio::test]
async fn only_a_lock_not_available_refusal_is_a_met_lock_wait() {
    let refusal = |code: &'static str| async move {
        StatementFailure::StatementRefused {
            statement: "record_migration",
            cause: RefusalCause::Server(Box::new(
                crate::test_support::raised_server_error(code, "test refusal").await,
            )),
        }
    };
    let chain = chain_with_test_migration(MigrationLocking::Online, RECORD_LOCK_WAIT);
    let migration = chain.last().expect("the chain holds the test migration");
    let wait = MigrationLockWait::within_bounds(Duration::from_millis(8));
    match lock_wait_met(
        SchemaInstallError::Statement(refusal("55P03").await),
        migration,
        wait,
    ) {
        RunFailure::LockWaitMet {
            version,
            lock_wait,
            failure,
        } => {
            assert_eq!(version, migration.version);
            assert_eq!(lock_wait, wait);
            assert_eq!(failure.statement(), migration.script.name());
        }
        other => panic!("expected a met lock wait, got {other}"),
    }
    for code in ["40P01", "57014", "23514"] {
        match lock_wait_met(
            SchemaInstallError::Statement(refusal(code).await),
            migration,
            wait,
        ) {
            RunFailure::Install(SchemaInstallError::Statement(failure)) => {
                assert_eq!(failure.statement(), "record_migration", "{code}");
            }
            other => panic!("{code}: expected the refusal as it is, got {other}"),
        }
    }
}

/// The script of a test migration that records the `lock_timeout` of its
/// transaction, in milliseconds.
const RECORD_LOCK_WAIT: SqlScript = SqlScript::new(
    "test_record_lock_wait",
    "CREATE TABLE lock_wait_seen AS
         SELECT setting::bigint AS lock_timeout_ms FROM pg_settings WHERE name = 'lock_timeout'",
);

/// The script of a test migration that waits for ACCESS EXCLUSIVE on
/// `horsies_tasks`. Each time the server refuses the wait with
/// `lock_not_available` it counts that refusal (a sequence is not rolled
/// back) and raises the refusal again. The count therefore moves only
/// after a met wait, never before the wait is tried.
const ADD_COLUMN_TO_TASKS: SqlScript = SqlScript::new(
    "test_add_column_to_tasks",
    "DO $migration$
     BEGIN
         ALTER TABLE horsies_tasks ADD COLUMN lock_wait_test integer;
     EXCEPTION WHEN lock_not_available THEN
         PERFORM nextval('lock_wait_runs');
         RAISE;
     END
     $migration$",
);

/// The embedded chain and one test migration after it, of `locking`, with
/// `script`.
fn chain_with_test_migration(
    locking: MigrationLocking,
    script: SqlScript,
) -> Vec<EmbeddedMigration> {
    chain_with_test_migration_after(MIGRATION_SOURCES.len(), locking, script)
}

/// The first `prefix_len` migrations of the embedded chain and one test
/// migration after them, of `locking`, with `script`. Its version is the
/// newest of the whole embedded chain plus one, so it is never the version
/// of an embedded migration.
fn chain_with_test_migration_after(
    prefix_len: usize,
    locking: MigrationLocking,
    script: SqlScript,
) -> Vec<EmbeddedMigration> {
    chain_with_declared_test_migration(prefix_len, locking, ContractChange::Compatible, script)
}

/// The whole embedded chain and one `Online` test migration after it that
/// declares `contract`, with `script`.
fn chain_with_contract_test_migration(
    contract: ContractChange,
    script: SqlScript,
) -> Vec<EmbeddedMigration> {
    chain_with_declared_test_migration(
        MIGRATION_SOURCES.len(),
        MigrationLocking::Online,
        contract,
        script,
    )
}

/// The first `prefix_len` migrations of the embedded chain and one test
/// migration after them, of `locking` and `contract`, with `script`.
fn chain_with_declared_test_migration(
    prefix_len: usize,
    locking: MigrationLocking,
    contract: ContractChange,
    script: SqlScript,
) -> Vec<EmbeddedMigration> {
    let mut chain: Vec<EmbeddedMigration> = MIGRATION_SOURCES[..prefix_len]
        .iter()
        .map(EmbeddedMigration::from_source)
        .collect();
    let mut checksum = [0_u8; CHECKSUM_BYTES];
    checksum.copy_from_slice(Sha384::digest(script.sql().as_bytes()).as_slice());
    chain.push(EmbeddedMigration {
        version: newest_version(embedded_migrations()) + 1,
        description: "migration locking test",
        script,
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking,
        contract,
        exact_indexes: &[],
        retired_indexes: &[],
        checksum,
    });
    chain
}

/// The tolerance that a test liveness row records.
#[derive(Clone, Copy, Debug)]
enum RecordedTolerance {
    /// The four values of a build from migration 1012 on, with this
    /// tolerance in milliseconds.
    Millis(i64),
    /// None of them: a row of a build before migration 1012.
    NotRecorded,
}

/// The caller work bound of the pools of a core handle on the test URL:
/// the default `pool_timeout_seconds`.
fn handle_caller_work_bound(database: &MigrationTestDatabase) -> Duration {
    let seconds =
        crate::core::config::PostgresConfig::from_database_url(database.url()).pool_timeout_seconds;
    Duration::from_secs(u64::from(seconds))
}

impl MigrationTestDatabase {
    /// A database with this build's whole chain installed.
    async fn create_installed() -> Self {
        let database = Self::create().await;
        database
            .install(ClientFamily::Rust, test_lock())
            .await
            .expect("install the chain");
        database
    }

    /// A database that a later build of this build's release line left:
    /// this build's chain, installed and settled at this build's line, then
    /// the `Online` test migration [`LATER_SAME_LINE_MIGRATION`] at the
    /// newest version of the chain plus one, applied by the install of that
    /// longer chain with its bookkeeping row.
    async fn create_with_later_same_line_migration() -> Self {
        let database = Self::create_installed().await;
        database
            .install_chain(&chain_with_test_migration(
                MigrationLocking::Online,
                LATER_SAME_LINE_MIGRATION,
            ))
            .await
            .expect("the later build of this line applies its migration");
        database
    }

    /// The state that this build's install reads on the database with no
    /// lock ([`read_state_unlocked`] with the embedded chain), through a new
    /// core handle, which is closed after it.
    async fn read_embedded_state(&self) -> Result<DatabaseState, SchemaInstallError> {
        let handle = core_handle(self.database.url());
        let open = handle
            .pools()
            .expect("the statement layer accepts the test URL");
        let read = read_state_unlocked(
            open.pools().session_work(),
            embedded_migrations(),
            StatementLog::Off,
        )
        .await;
        drop(open);
        let _closed = handle.close().await;
        read
    }

    /// Runs the install of `chain` through a new core handle
    /// ([`install_chain_on`]), and closes the handle.
    async fn install_chain(&self, chain: &[EmbeddedMigration]) -> Result<(), SchemaInstallError> {
        self.install_chain_with(chain, InstallLineRule::FirstOperation(LineRole::Other))
            .await
    }

    /// [`Self::install_chain`] with the rule of `horsies upgrade`.
    async fn upgrade_install_chain(
        &self,
        chain: &[EmbeddedMigration],
    ) -> Result<(), SchemaInstallError> {
        self.install_chain_with(chain, InstallLineRule::Upgrade)
            .await
    }

    /// Runs the install of `chain` with `rule` through a new core handle,
    /// and closes the handle.
    async fn install_chain_with(
        &self,
        chain: &[EmbeddedMigration],
        rule: InstallLineRule,
    ) -> Result<(), SchemaInstallError> {
        let handle = core_handle(self.database.url());
        let open = handle
            .pools()
            .expect("the statement layer accepts the test URL");
        let installed = install_chain_on(
            open.pools().session_work(),
            chain,
            ClientFamily::Rust,
            rule,
            test_lock(),
            StatementLog::Off,
        )
        .await
        .map(|_ran: InstallRan| ());
        drop(open);
        let _closed = handle.close().await;
        installed
    }

    /// Writes a liveness row of `worker_id` that records `tolerance`; no
    /// session holds its lock (a worker that ended).
    async fn liveness_row(&self, worker_id: &str, tolerance: RecordedTolerance) {
        let written = match tolerance {
            RecordedTolerance::Millis(millis) => {
                self.client()
                    .execute(
                        "INSERT INTO horsies_worker_liveness
                             (worker_id, generation, release_line, regain_bound_ms,
                              outage_tolerance_ms, lock_release_bound_ms)
                         VALUES ($1, nextval('horsies_worker_liveness_generation'), $2, 60000,
                                 $3, 60000)",
                        &[&worker_id, &RELEASE_LINE.as_sql(), &millis],
                    )
                    .await
            }
            RecordedTolerance::NotRecorded => {
                self.client()
                    .execute(
                        "INSERT INTO horsies_worker_liveness (worker_id, generation)
                         VALUES ($1, nextval('horsies_worker_liveness_generation'))",
                        &[&worker_id],
                    )
                    .await
            }
        };
        let _rows: u64 = written.expect("write the liveness row");
    }

    /// A live worker: a liveness row of `worker_id` that records
    /// `tolerance`, whose advisory lock the returned session holds until it
    /// is dropped.
    async fn live_worker(&self, worker_id: &str, tolerance: RecordedTolerance) -> Client {
        self.liveness_row(worker_id, tolerance).await;
        let holder = self.database.connect().await;
        let _locked = holder
            .execute(
                "SELECT pg_advisory_lock(horsies_worker_liveness_key($1))",
                &[&worker_id],
            )
            .await
            .expect("take the liveness lock");
        holder
    }

    /// The `lock_timeout` that the test migration recorded, in milliseconds.
    async fn recorded_lock_wait(&self) -> Duration {
        let millis: i64 = self
            .client()
            .query_one("SELECT lock_timeout_ms FROM lock_wait_seen", &[])
            .await
            .expect("read the recorded lock wait")
            .get(0);
        Duration::from_millis(millis.unsigned_abs())
    }
}

/// Installs the test migration of `locking` that records its lock wait on
/// an installed database, and returns the wait.
async fn lock_wait_of_test_migration(
    database: &MigrationTestDatabase,
    locking: MigrationLocking,
) -> Duration {
    database
        .install_chain(&chain_with_test_migration(locking, RECORD_LOCK_WAIT))
        .await
        .expect("install the test migration");
    database.recorded_lock_wait().await
}

#[tokio::test]
async fn an_online_migration_with_no_live_worker_waits_the_caller_bound() {
    let database = MigrationTestDatabase::create_installed().await;
    let wait = lock_wait_of_test_migration(&database, MigrationLocking::Online).await;
    assert_eq!(wait, handle_caller_work_bound(&database));
    database.drop().await;
}

#[tokio::test]
async fn an_online_migration_waits_the_smallest_tolerance_of_the_live_workers() {
    let database = MigrationTestDatabase::create_installed().await;
    let _first = database
        .live_worker("worker-a", RecordedTolerance::Millis(8_000))
        .await;
    let _second = database
        .live_worker("worker-b", RecordedTolerance::Millis(5_000))
        .await;
    let wait = lock_wait_of_test_migration(&database, MigrationLocking::Online).await;
    assert_eq!(wait, Duration::from_secs(5));
    database.drop().await;
}

/// A live worker that holds no results (`none()`, recorded as 0) gives the
/// 1 ms floor, never `lock_timeout = 0`.
#[tokio::test]
async fn an_online_migration_beside_a_worker_of_tolerance_zero_waits_one_millisecond() {
    let database = MigrationTestDatabase::create_installed().await;
    let _worker = database
        .live_worker("worker-none", RecordedTolerance::Millis(0))
        .await;
    let wait = lock_wait_of_test_migration(&database, MigrationLocking::Online).await;
    assert_eq!(wait, LOCK_WAIT_FLOOR);
    database.drop().await;
}

#[tokio::test]
async fn an_online_migration_beside_a_worker_with_no_recorded_tolerance_waits_one_millisecond() {
    let database = MigrationTestDatabase::create_installed().await;
    let _worker = database
        .live_worker("worker-older", RecordedTolerance::NotRecorded)
        .await;
    let wait = lock_wait_of_test_migration(&database, MigrationLocking::Online).await;
    assert_eq!(wait, LOCK_WAIT_FLOOR);
    database.drop().await;
}

/// A database at the chain position before migration 1012 (liveness rows
/// with no tolerance column) with a live worker: the install of `horsies
/// upgrade` reads the live workers again under the install lock and is
/// refused, so no Online migration runs beside a worker of an earlier
/// build (the 1 ms floor of an unrecorded tolerance is pinned by the pure
/// tests of `online_lock_wait`).
#[tokio::test]
async fn an_online_migration_before_migration_1012_never_runs_beside_a_live_worker() {
    let database = MigrationTestDatabase::create().await;
    let line_position = embedded_migrations()
        .iter()
        .position(|migration| migration.version == RELEASE_LINE_MIGRATION_VERSION)
        .expect("the chain holds migration 1012");
    database
        .install_first_migrations(ClientFamily::Rust, line_position)
        .await;
    assert!(!liveness_has_tolerance_column(&database).await);
    let _worker = database
        .live_worker("worker-before-1012", RecordedTolerance::NotRecorded)
        .await;
    let refused = database
        .upgrade_install_chain(&chain_with_test_migration_after(
            line_position,
            MigrationLocking::Online,
            RECORD_LOCK_WAIT,
        ))
        .await;
    assert!(
        matches!(refused, Err(SchemaInstallError::PreLineWorkersLive { .. })),
        "{refused:?}"
    );
    assert!(!relation_exists(&database, "lock_wait_seen").await);
    database.drop().await;
}

async fn liveness_has_tolerance_column(database: &MigrationTestDatabase) -> bool {
    database
        .client()
        .query_one(
            "SELECT EXISTS (
                 SELECT 1 FROM information_schema.columns
                 WHERE table_name = 'horsies_worker_liveness'
                   AND column_name = 'outage_tolerance_ms'
             )",
            &[],
        )
        .await
        .expect("read the columns")
        .get(0)
}

/// A liveness row whose lock no session holds belongs to a worker that
/// ended; its tolerance does not count.
#[tokio::test]
async fn a_liveness_row_whose_lock_is_free_does_not_count() {
    let database = MigrationTestDatabase::create_installed().await;
    database
        .liveness_row("worker-ended", RecordedTolerance::Millis(0))
        .await;
    let wait = lock_wait_of_test_migration(&database, MigrationLocking::Online).await;
    assert_eq!(wait, handle_caller_work_bound(&database));
    database.drop().await;
}

/// An Exclusive migration waits the installer's caller bound, whatever the
/// live workers' tolerances. The database holds no settled line (an install
/// that stopped after migration 1012), the stage at which the first
/// operation of a handle admits an Exclusive migration: the read under the
/// install lock refuses an install into a database that migrates away from
/// this build's line.
#[tokio::test]
async fn an_exclusive_migration_waits_the_caller_bound_beside_a_live_worker() {
    let database = MigrationTestDatabase::create_installed().await;
    let _removed: u64 = database
        .client()
        .execute("DELETE FROM horsies_release_line", &[])
        .await
        .expect("remove the line row, as an install that stopped after migration 1012");
    let _worker = database
        .live_worker("worker-none", RecordedTolerance::Millis(0))
        .await;
    let wait = lock_wait_of_test_migration(&database, MigrationLocking::Exclusive).await;
    assert_eq!(wait, handle_caller_work_bound(&database));
    database.drop().await;
}

/// An Exclusive migration pending on a database settled at this build's
/// own line stops the install with a panic that names it, before its text
/// runs.
#[tokio::test]
async fn an_exclusive_migration_at_the_own_settled_line_is_a_release_defect() {
    let database = MigrationTestDatabase::create_installed().await;
    let url = database.url().to_owned();
    let installing = tokio::spawn(async move {
        let handle = core_handle(&url);
        let open = handle
            .pools()
            .expect("the statement layer accepts the test URL");
        let chain = chain_with_test_migration(MigrationLocking::Exclusive, RECORD_LOCK_WAIT);
        install_chain_on(
            open.pools().session_work(),
            &chain,
            ClientFamily::Rust,
            InstallLineRule::FirstOperation(LineRole::Other),
            test_lock(),
            StatementLog::Off,
        )
        .await
    });
    let joined = installing.await;
    let panic = match joined {
        Err(error) if error.is_panic() => error.into_panic(),
        other => panic!("expected the install to panic, got {other:?}"),
    };
    let message = panic
        .downcast::<String>()
        .map(|message| *message)
        .unwrap_or_default();
    let test_version = newest_version(embedded_migrations()) + 1;
    assert!(message.contains("release defect"), "{message}");
    assert!(
        message.contains("an untagged build of the same line"),
        "{message}"
    );
    assert!(
        message.contains(&format!("schema migration {test_version} ")),
        "{message}"
    );
    assert!(!relation_exists(&database, "lock_wait_seen").await);
    database.drop().await;
}

/// An `Online` and `Compatible` migration pending on a database settled at
/// this build's own line runs: no advance is needed.
#[tokio::test]
async fn a_compatible_migration_at_the_own_settled_line_runs() {
    let database = MigrationTestDatabase::create_installed().await;

    let installed = database
        .install_chain(&chain_with_contract_test_migration(
            ContractChange::Compatible,
            RECORD_LOCK_WAIT,
        ))
        .await;

    assert!(installed.is_ok(), "{installed:?}");
    assert!(relation_exists(&database, "lock_wait_seen").await);
    assert_eq!(
        stored_release_line(&database).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql())
    );
    database.drop().await;
}

/// An `Online` migration that declares `NeedsAdvance`, pending on a
/// database settled at this build's own line, stops the install with a
/// panic that names it, before its text runs: the same refusal as an
/// `Exclusive` one.
#[tokio::test]
async fn a_needs_advance_migration_at_the_own_settled_line_is_a_release_defect() {
    let database = MigrationTestDatabase::create_installed().await;
    let url = database.url().to_owned();
    let installing = tokio::spawn(async move {
        let handle = core_handle(&url);
        let open = handle
            .pools()
            .expect("the statement layer accepts the test URL");
        let chain =
            chain_with_contract_test_migration(ContractChange::NeedsAdvance, RECORD_LOCK_WAIT);
        install_chain_on(
            open.pools().session_work(),
            &chain,
            ClientFamily::Rust,
            InstallLineRule::FirstOperation(LineRole::Other),
            test_lock(),
            StatementLog::Off,
        )
        .await
    });
    let panic = match installing.await {
        Err(error) if error.is_panic() => error.into_panic(),
        other => panic!("expected the install to panic, got {other:?}"),
    };
    let message = panic
        .downcast::<String>()
        .map(|message| *message)
        .unwrap_or_default();
    let test_version = newest_version(embedded_migrations()) + 1;
    assert!(message.contains("release defect"), "{message}");
    assert!(
        message.contains(&format!("schema migration {test_version} ")),
        "{message}"
    );
    assert!(message.contains("NeedsAdvance"), "{message}");
    assert!(!relation_exists(&database, "lock_wait_seen").await);
    database.drop().await;
}

/// An `Online` migration that declares `NeedsAdvance` runs inside an
/// advance to this build's line (`MIGRATING`), and its transaction settles
/// the advance.
#[tokio::test]
async fn a_needs_advance_migration_runs_inside_the_advance() {
    let database = MigrationTestDatabase::create_installed().await;
    settle_at_the_line_before_this_build(&database).await;
    begin_advance_to_this_build(&database).await;

    let installed = database
        .upgrade_install_chain(&chain_with_contract_test_migration(
            ContractChange::NeedsAdvance,
            RECORD_LOCK_WAIT,
        ))
        .await;

    assert!(installed.is_ok(), "{installed:?}");
    assert!(relation_exists(&database, "lock_wait_seen").await);
    assert_eq!(
        stored_release_line(&database).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql())
    );
    database.drop().await;
}

/// A session that holds ACCESS SHARE on `horsies_tasks` in an open
/// transaction until it is dropped or committed.
async fn tasks_reader(database: &MigrationTestDatabase) -> Client {
    let reader = database.database.connect().await;
    reader
        .batch_execute("BEGIN; LOCK TABLE horsies_tasks IN ACCESS SHARE MODE")
        .await
        .expect("hold horsies_tasks open");
    reader
}

async fn lock_wait_runs(database: &MigrationTestDatabase) -> i64 {
    database
        .client()
        .query_one(
            "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM lock_wait_runs",
            &[],
        )
        .await
        .expect("read the run count")
        .get(0)
}

async fn tasks_has_test_column(database: &MigrationTestDatabase) -> bool {
    database
        .client()
        .query_one(
            "SELECT EXISTS (
                 SELECT 1 FROM information_schema.columns
                 WHERE table_name = 'horsies_tasks' AND column_name = 'lock_wait_test'
             )",
            &[],
        )
        .await
        .expect("read the columns")
        .get(0)
}

/// A reader that stays: the Online migration meets its 1 ms wait on each
/// run, rolls back each time, and the install ends with
/// `LockWaitExhausted` after the last run.
#[tokio::test]
async fn a_lock_wait_met_on_every_run_ends_with_lock_wait_exhausted() {
    let database = MigrationTestDatabase::create_installed().await;
    database.execute("CREATE SEQUENCE lock_wait_runs").await;
    let _worker = database
        .live_worker("worker-none", RecordedTolerance::Millis(0))
        .await;
    let _reader = tasks_reader(&database).await;

    let installed = database
        .install_chain(&chain_with_test_migration(
            MigrationLocking::Online,
            ADD_COLUMN_TO_TASKS,
        ))
        .await;

    match installed {
        Err(SchemaInstallError::LockWaitExhausted {
            version,
            lock_wait,
            failure,
        }) => {
            assert_eq!(version, newest_version(embedded_migrations()) + 1);
            assert_eq!(lock_wait, LOCK_WAIT_FLOOR);
            assert!(is_lock_wait_refusal(&failure), "{failure}");
        }
        other => panic!("expected LockWaitExhausted, got {other:?}"),
    }
    assert_eq!(
        lock_wait_runs(&database).await,
        i64::from(INSTALL_MAX_ATTEMPTS)
    );
    assert!(!tasks_has_test_column(&database).await);
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    database.drop().await;
}

/// A reader that ends after the first met wait: the next run applies the
/// migration. The reader is released only after the server refused the
/// first run, so the first run cannot succeed.
#[tokio::test]
async fn a_lock_wait_that_clears_runs_the_install_again_and_installs() {
    let database = MigrationTestDatabase::create_installed().await;
    database.execute("CREATE SEQUENCE lock_wait_runs").await;
    let _worker = database
        .live_worker("worker-none", RecordedTolerance::Millis(0))
        .await;
    let reader = tasks_reader(&database).await;
    let observer = database.database.connect().await;
    let release = tokio::spawn(async move {
        for _poll in 0..2_000 {
            let runs: i64 = observer
                .query_one(
                    "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM lock_wait_runs",
                    &[],
                )
                .await
                .expect("read the run count")
                .get(0);
            if runs >= 1 {
                reader
                    .batch_execute("COMMIT")
                    .await
                    .expect("end the reader");
                return;
            }
            sleep(Duration::from_millis(5)).await;
        }
        panic!("the install never ran the test migration");
    });

    database
        .install_chain(&chain_with_test_migration(
            MigrationLocking::Online,
            ADD_COLUMN_TO_TASKS,
        ))
        .await
        .expect("a later run installs");
    release.await.expect("the reader ended");

    assert_eq!(lock_wait_runs(&database).await, 1);
    assert!(tasks_has_test_column(&database).await);
    database.drop().await;
}

// ---------------------------------------------------------------------------
// The install of a schema before the release line, and `horsies upgrade` on
// a database
// ---------------------------------------------------------------------------

/// The transaction of the last migration of the chain settles the advance,
/// whatever the position of migration 1012: every chain cut at each length.
#[test]
fn only_the_last_migration_of_a_chain_settles_an_advance() {
    let chain = embedded_migrations();
    let own = RELEASE_LINE;
    for end in 1..=chain.len() {
        let settles: Vec<usize> = (0..end)
            .filter(|position| {
                line_settle_at(&chain[..end], *position, ChainSettle::Advance(own))
                    == LineSettle::Advance(own)
            })
            .collect();
        assert_eq!(settles, vec![end - 1], "a chain of {end}");
    }
}

/// The install of the first operation of a process into a schema before
/// the release line (the chain of 0.8.2, which ends before migration 1012)
/// is refused under the install lock, and applies nothing: only `horsies
/// upgrade` installs into it.
#[tokio::test]
async fn an_install_at_the_first_operation_into_a_schema_before_the_release_line_is_refused() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(ClientFamily::Rust, release_0_8_2_count())
        .await;
    let refused = database
        .install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await;
    assert!(
        matches!(
            refused,
            Err(SchemaInstallError::ReleaseLine(ReleaseLineRefusal::NotYetAdvanced {
                stored: crate::broker::release_line::StoredLine::SchemaBeforeLine,
                own_line: own,
            })) if own == RELEASE_LINE
        ),
        "{refused:?}"
    );
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(release_0_8_2_count())
    );
    database.drop().await;
}

/// Runs `horsies upgrade` of this build on `database` through a new core
/// handle, and closes the handle.
async fn run_upgrade_on(
    url: &str,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<crate::broker::release_line::UpgradeOutcome, crate::broker::release_line::UpgradeError>
{
    run_upgrade_with(&crate::core::PostgresConfig::from_database_url(url), cancel).await
}

/// Runs `horsies upgrade` of this build through a new core handle with
/// `config`, and closes the handle.
async fn run_upgrade_with(
    config: &crate::core::PostgresConfig,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<crate::broker::release_line::UpgradeOutcome, crate::broker::release_line::UpgradeError>
{
    let handle = crate::test_support::core_handle_with(config);
    let open = handle
        .pools()
        .expect("the statement layer accepts the test URL");
    let ended = crate::broker::release_line::upgrade::database::upgrade_on(
        open.pools().session_work(),
        ClientFamily::Rust,
        StatementLog::Off,
        cancel,
    )
    .await;
    drop(open);
    let _closed = handle.close().await;
    ended
}

/// The line before this build's line, which the advance tests store.
fn line_before_this_build() -> i32 {
    let before = RELEASE_LINE.as_sql() - 1;
    assert!(before >= 1, "this build's release line is above 1");
    before
}

/// Stores the line before this build's as the settled line of an installed
/// database: the state a database of the older line holds.
async fn settle_at_the_line_before_this_build(database: &MigrationTestDatabase) {
    database
        .execute(&format!(
            "UPDATE horsies_release_line SET settled_line = {}",
            line_before_this_build()
        ))
        .await;
}

/// The fence answer for `line`.
async fn fence_answer(database: &MigrationTestDatabase, line: i32) -> String {
    database
        .client()
        .query_one("SELECT horsies_release_line_fence($1)", &[&line])
        .await
        .expect("call the fence")
        .get(0)
}

#[tokio::test]
async fn an_upgrade_of_an_empty_database_installs_the_chain_and_settles_the_first_line() {
    let database = MigrationTestDatabase::create().await;
    let ended = run_upgrade_on(database.url(), &tokio_util::sync::CancellationToken::new()).await;
    assert!(
        matches!(
            ended,
            Ok(crate::broker::release_line::UpgradeOutcome::FirstLineSettled { line })
                if line == RELEASE_LINE
        ),
        "{ended:?}"
    );
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    assert_eq!(
        stored_release_line(&database).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql())
    );
    database.drop().await;
}

#[tokio::test]
async fn an_upgrade_of_a_schema_before_the_release_line_with_no_live_worker_settles_it() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(ClientFamily::Rust, release_line_position())
        .await;
    let ended = run_upgrade_on(database.url(), &tokio_util::sync::CancellationToken::new()).await;
    assert!(
        matches!(
            ended,
            Ok(crate::broker::release_line::UpgradeOutcome::FirstLineSettled { line })
                if line == RELEASE_LINE
        ),
        "{ended:?}"
    );
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    database.drop().await;
}

#[tokio::test]
async fn an_upgrade_of_a_schema_before_the_release_line_with_a_live_worker_changes_nothing() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(ClientFamily::Rust, release_line_position())
        .await;
    let worker = database
        .live_worker("worker-0.8.2", RecordedTolerance::NotRecorded)
        .await;
    let ended = run_upgrade_on(database.url(), &tokio_util::sync::CancellationToken::new()).await;
    assert!(
        matches!(
            &ended,
            Err(crate::broker::release_line::UpgradeError::WorkersWithoutReleaseLine {
                workers,
                ..
            }) if workers == &vec!["worker-0.8.2".to_owned()]
        ),
        "{ended:?}"
    );
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(release_line_position())
    );
    drop(worker);
    database.drop().await;
}

/// The advance from the line before this build's, with the last migration
/// pending: its transaction settles the advance, and the fence admits this
/// build's line only.
#[tokio::test]
async fn an_upgrade_from_the_line_before_settles_in_the_last_migration() {
    let database = MigrationTestDatabase::create().await;
    let last = embedded_migrations().len() - 1;
    database
        .install_first_migrations(ClientFamily::Rust, last)
        .await;
    settle_at_the_line_before_this_build(&database).await;
    let ended = run_upgrade_on(database.url(), &tokio_util::sync::CancellationToken::new()).await;
    assert!(
        matches!(
            ended,
            Ok(crate::broker::release_line::UpgradeOutcome::Settled { from, to })
                if from.as_sql() == line_before_this_build() && to == RELEASE_LINE
        ),
        "{ended:?}"
    );
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    assert_eq!(
        stored_release_line(&database).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql())
    );
    assert_eq!(
        fence_answer(&database, RELEASE_LINE.as_sql()).await,
        "ADMITTED"
    );
    assert_eq!(
        fence_answer(&database, line_before_this_build()).await,
        "LINE_ADVANCED"
    );
    database.drop().await;
}

/// A contract change with no migration: the chain is current, so the
/// settle runs alone.
#[tokio::test]
async fn an_upgrade_with_no_pending_migration_settles_alone() {
    let database = MigrationTestDatabase::create_installed().await;
    settle_at_the_line_before_this_build(&database).await;
    let ended = run_upgrade_on(database.url(), &tokio_util::sync::CancellationToken::new()).await;
    assert!(
        matches!(
            ended,
            Ok(crate::broker::release_line::UpgradeOutcome::Settled { to, .. })
                if to == RELEASE_LINE
        ),
        "{ended:?}"
    );
    assert_eq!(
        stored_release_line(&database).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql())
    );
    assert_eq!(
        fence_answer(&database, RELEASE_LINE.as_sql()).await,
        "ADMITTED"
    );
    database.drop().await;
}

#[tokio::test]
async fn an_upgrade_while_another_session_holds_the_advance_writes_nothing() {
    let database = MigrationTestDatabase::create_installed().await;
    settle_at_the_line_before_this_build(&database).await;
    let holder = crate::test_support::hold_the_advance(database.url()).await;
    let ended = run_upgrade_on(database.url(), &tokio_util::sync::CancellationToken::new()).await;
    assert!(
        matches!(
            ended,
            Err(crate::broker::release_line::UpgradeError::AdvanceInProgress { .. })
        ),
        "{ended:?}"
    );
    assert_eq!(
        stored_release_line(&database).await,
        ("SETTLED".to_owned(), line_before_this_build())
    );
    drop(holder);
    database.drop().await;
}

/// A live worker of the older line keeps the drain waiting; a cancel during
/// the wait leaves the request with no `MIGRATING`; after the worker ends, a
/// rerun continues the drain and settles.
#[tokio::test]
async fn an_upgrade_cancelled_in_the_drain_keeps_the_request_and_a_rerun_settles() {
    let database = MigrationTestDatabase::create_installed().await;
    settle_at_the_line_before_this_build(&database).await;
    let before = line_before_this_build();
    database
        .execute(&format!(
            "INSERT INTO horsies_worker_liveness
                 (worker_id, generation, release_line, regain_bound_ms, outage_tolerance_ms,
                  lock_release_bound_ms)
             VALUES ('older-worker', nextval('horsies_worker_liveness_generation'), {before},
                     25000, 0, 60000)"
        ))
        .await;
    let worker = database.database.connect().await;
    let _locked = worker
        .execute(
            "SELECT pg_advisory_lock(horsies_worker_liveness_key('older-worker'))",
            &[],
        )
        .await
        .expect("take the liveness lock");

    let cancel = tokio_util::sync::CancellationToken::new();
    let url = database.url().to_owned();
    let running = {
        let cancel = cancel.clone();
        tokio::spawn(async move { run_upgrade_on(&url, &cancel).await })
    };
    let requested = async {
        loop {
            let (state, _) = stored_release_line(&database).await;
            if state == "ADVANCE_REQUESTED" {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), requested)
        .await
        .expect("the run writes its request");
    cancel.cancel();
    let ended = running.await.expect("the run ends");
    assert!(
        matches!(
            ended,
            Err(crate::broker::release_line::UpgradeError::Interrupted {
                at: crate::broker::release_line::AdvanceState::Draining { .. }
            })
        ),
        "{ended:?}"
    );
    assert_eq!(stored_release_line(&database).await.0, "ADVANCE_REQUESTED");

    drop(worker);
    database
        .execute("DELETE FROM horsies_worker_liveness WHERE worker_id = 'older-worker'")
        .await;
    // The first run's session ends when the server sees its socket close.
    let abandoned = async {
        loop {
            let holder: String = database
                .client()
                .query_one(
                    "SELECT advance_holder FROM horsies_release_line_state()",
                    &[],
                )
                .await
                .expect("read the advance holder")
                .get(0);
            if holder == "ABANDONED" {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), abandoned)
        .await
        .expect("the first run's session ends");
    let rerun = run_upgrade_on(database.url(), &tokio_util::sync::CancellationToken::new()).await;
    assert!(
        matches!(
            rerun,
            Ok(crate::broker::release_line::UpgradeOutcome::Settled { to, .. })
                if to == RELEASE_LINE
        ),
        "{rerun:?}"
    );
    database.drop().await;
}

/// The run of `horsies upgrade` with a session pool of one connection is
/// refused before it writes: the line stays settled at the older line.
#[tokio::test]
async fn an_upgrade_with_a_session_pool_of_one_connection_is_refused_and_writes_nothing() {
    let database = MigrationTestDatabase::create_installed().await;
    settle_at_the_line_before_this_build(&database).await;
    let config = crate::core::config::PostgresConfig {
        pool_size: 1,
        max_overflow: 0,
        ..crate::core::config::PostgresConfig::from_database_url(database.url())
    };
    let broker = crate::broker::PostgresBroker::connect_observe_only(&config, ClientFamily::Rust)
        .await
        .expect("connect a broker with one connection");
    let ended = broker
        .upgrade(&crate::broker::release_line::UpgradeCancel::new())
        .await;
    broker.close().await;
    assert!(
        matches!(
            ended,
            Err(
                crate::broker::release_line::UpgradeError::SessionPoolTooSmall {
                    sessions: 1,
                    required: 2,
                }
            )
        ),
        "{ended:?}"
    );
    assert_eq!(
        stored_release_line(&database).await,
        ("SETTLED".to_owned(), line_before_this_build())
    );
    database.drop().await;
}

/// The `pool_timeout_seconds` of the runs that meet a lock wait on the line
/// table: the lock wait of each try of the step that writes `MIGRATING`.
const LINE_TABLE_LOCK_WAIT_SECONDS: u32 = 2;

/// The pause between two reads of the locks of the line table.
const LOCK_POLL_INTERVAL: Duration = Duration::from_millis(20);

/// The longest a test waits for a lock state of the line table, or for a
/// run that meets the lock wait on every try.
const LOCK_POLL_LIMIT: Duration = Duration::from_secs(120);

/// Runs `horsies upgrade` of this build on the database of `url` with a
/// `pool_timeout_seconds` of [`LINE_TABLE_LOCK_WAIT_SECONDS`].
async fn run_upgrade_with_short_lock_wait(
    url: &str,
) -> Result<crate::broker::release_line::UpgradeOutcome, crate::broker::release_line::UpgradeError>
{
    let config = crate::core::PostgresConfig {
        pool_timeout_seconds: LINE_TABLE_LOCK_WAIT_SECONDS,
        ..crate::core::PostgresConfig::from_database_url(url)
    };
    run_upgrade_with(&config, &tokio_util::sync::CancellationToken::new()).await
}

/// A session of `database` in an open transaction that called the fence
/// for the line before this build's, as a producer write of that line does:
/// it holds ACCESS SHARE on `horsies_release_line` until it ends.
async fn open_fence_transaction(database: &MigrationTestDatabase) -> Client {
    let producer = database.database.connect().await;
    producer
        .batch_execute(&format!(
            "BEGIN; SELECT horsies_release_line_fence({})",
            line_before_this_build()
        ))
        .await
        .expect("open a producer transaction that called the fence");
    producer
}

/// One read of the locks of the line table of a database: the sessions
/// that wait for a lock on `horsies_release_line`, and the session that
/// holds the advance holder lock.
#[derive(Debug)]
struct LineTableLocks {
    waiting: Vec<i32>,
    holder: Option<i32>,
}

/// The [`LineTableLocks`] of `database`. `pg_locks` is read for this
/// database only: the test databases are copies of one template and share
/// relation ids.
async fn line_table_locks(database: &MigrationTestDatabase) -> LineTableLocks {
    let row = database
        .client()
        .query_one(
            "WITH this AS (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
             SELECT
                 ARRAY(SELECT l.pid FROM pg_locks l
                       WHERE l.locktype = 'relation'
                         AND l.database = (SELECT oid FROM this)
                         AND l.relation = 'horsies_release_line'::regclass
                         AND NOT l.granted
                       ORDER BY l.pid) AS waiting,
                 (SELECT l.pid FROM pg_locks l
                  WHERE l.locktype = 'advisory'
                    AND l.database = (SELECT oid FROM this)
                    AND l.objsubid = 1
                    AND l.granted
                    AND ((l.classid::bigint << 32) | l.objid::bigint)
                        = horsies_release_line_advance_key()) AS holder",
            &[],
        )
        .await
        .expect("read the locks of the line table");
    LineTableLocks {
        waiting: row.get("waiting"),
        holder: row.get("holder"),
    }
}

/// Reads the [`LineTableLocks`] of `database` until `wanted` holds, at
/// most [`LOCK_POLL_LIMIT`]; `what` names the state in the panic.
async fn poll_line_table_locks(
    database: &MigrationTestDatabase,
    what: &str,
    wanted: impl Fn(&LineTableLocks) -> bool,
) -> LineTableLocks {
    let polled = async {
        loop {
            let locks = line_table_locks(database).await;
            match wanted(&locks) {
                true => return locks,
                false => sleep(LOCK_POLL_INTERVAL).await,
            }
        }
    };
    tokio::time::timeout(LOCK_POLL_LIMIT, polled)
        .await
        .unwrap_or_else(|_elapsed| panic!("{what}: not within {LOCK_POLL_LIMIT:?}"))
}

/// A producer transaction that called the fence holds the line table when
/// the drain ends: the step that writes `MIGRATING` waits for it on the
/// holder session and meets its lock wait (55P03) before its deadline; the
/// transaction rolls back and the session keeps the advance holder lock.
/// After the producer commits, the next try on the same session writes
/// `MIGRATING`, and the run settles.
#[tokio::test]
async fn a_migrating_step_that_meets_its_lock_wait_keeps_the_holder_session_and_settles_later() {
    let database = MigrationTestDatabase::create_installed().await;
    settle_at_the_line_before_this_build(&database).await;
    let producer = open_fence_transaction(&database).await;
    let url = database.url().to_owned();
    let running = tokio::spawn(async move { run_upgrade_with_short_lock_wait(&url).await });

    let waiting = poll_line_table_locks(&database, "the step waits for the line table", |locks| {
        !locks.waiting.is_empty()
    })
    .await;
    let holder = waiting
        .holder
        .expect("the run holds the advance holder lock");
    assert_eq!(
        waiting.waiting,
        vec![holder],
        "the step waits on the holder session"
    );
    let waited = poll_line_table_locks(&database, "the lock wait of the step ends", |locks| {
        locks.waiting.is_empty()
    })
    .await;
    assert_eq!(
        waited.holder,
        Some(holder),
        "the holder session keeps the lock"
    );
    producer
        .batch_execute("COMMIT")
        .await
        .expect("commit the producer transaction");

    let ended = running.await.expect("the run ends");
    assert!(
        matches!(
            ended,
            Ok(crate::broker::release_line::UpgradeOutcome::Settled { from, to })
                if from.as_sql() == line_before_this_build() && to == RELEASE_LINE
        ),
        "{ended:?}"
    );
    assert_eq!(
        stored_release_line(&database).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql())
    );
    database.drop().await;
}

/// A producer transaction that called the fence stays open through every
/// try of the step that writes `MIGRATING`: each try waits for it on the
/// holder session and meets its lock wait, and the run ends
/// `LineTableLockWaitExhausted` after the last try, not
/// `DatabaseUnavailable` and not `OlderLineWorkersLive` (no worker was
/// waited for, so the advance wait is the slack alone). The request stays.
#[tokio::test]
async fn a_migrating_step_that_meets_its_lock_wait_on_every_try_ends_with_the_tries_exhausted() {
    use crate::broker::release_line::upgrade::MIGRATING_LOCK_WAIT_TRIES;

    let database = MigrationTestDatabase::create_installed().await;
    settle_at_the_line_before_this_build(&database).await;
    let producer = open_fence_transaction(&database).await;
    let url = database.url().to_owned();
    let running = tokio::spawn(async move { run_upgrade_with_short_lock_wait(&url).await });

    // One read of the locks at the start of each wait of the step.
    let watched = async {
        let mut waits: Vec<LineTableLocks> = Vec::new();
        let mut in_wait = false;
        while !running.is_finished() {
            let locks = line_table_locks(&database).await;
            match (in_wait, locks.waiting.is_empty()) {
                (false, false) => {
                    waits.push(locks);
                    in_wait = true;
                }
                (true, true) => in_wait = false,
                (false, true) | (true, false) => {}
            }
            sleep(LOCK_POLL_INTERVAL).await;
        }
        waits
    };
    let waits = tokio::time::timeout(LOCK_POLL_LIMIT, watched)
        .await
        .expect("the run ends");
    let ended = running.await.expect("the run ends");

    match ended {
        Err(crate::broker::release_line::UpgradeError::LineTableLockWaitExhausted {
            attempts,
            lock_wait,
            from,
            to,
        }) => {
            assert_eq!(attempts, MIGRATING_LOCK_WAIT_TRIES);
            assert_eq!(
                lock_wait,
                Duration::from_secs(u64::from(LINE_TABLE_LOCK_WAIT_SECONDS))
            );
            assert_eq!(from.as_sql(), line_before_this_build());
            assert_eq!(to, RELEASE_LINE);
        }
        other => panic!("expected LineTableLockWaitExhausted, got {other:?}"),
    }
    let tries = usize::try_from(MIGRATING_LOCK_WAIT_TRIES).expect("the tries fit usize");
    assert_eq!(waits.len(), tries, "{waits:?}");
    let holder = waits[0]
        .holder
        .expect("the run holds the advance holder lock");
    for wait in &waits {
        assert_eq!(
            wait.waiting,
            vec![holder],
            "every try waits on the holder session"
        );
        assert_eq!(wait.holder, Some(holder), "{waits:?}");
    }
    assert_eq!(
        stored_release_line(&database).await,
        ("ADVANCE_REQUESTED".to_owned(), line_before_this_build())
    );
    producer
        .batch_execute("ROLLBACK")
        .await
        .expect("end the producer transaction");
    database.drop().await;
}

/// Moves `database`, settled at the line before this build's, to
/// `MIGRATING` to this build's line: the request and the start of the
/// advance migrations, as the run writes them.
async fn begin_advance_to_this_build(database: &MigrationTestDatabase) {
    let before = line_before_this_build();
    let own = RELEASE_LINE.as_sql();
    database
        .execute(&format!(
            "SELECT horsies_request_line_advance({before}, {own}, 'migration test');
             BEGIN;
             SET LOCAL lock_timeout = '5s';
             SELECT horsies_begin_line_migration({own});
             COMMIT;"
        ))
        .await;
    assert_eq!(stored_release_line(database).await.0, "MIGRATING");
}

/// The install of `horsies upgrade` alone on a database that migrates to
/// this build's line with one pending migration: the transaction of that
/// migration settles the advance (no settle alone runs), and the fence
/// admits this build's line.
#[tokio::test]
async fn the_upgrade_install_settles_the_advance_in_the_last_migration() {
    let database = MigrationTestDatabase::create().await;
    let last = embedded_migrations().len() - 1;
    database
        .install_first_migrations(ClientFamily::Rust, last)
        .await;
    settle_at_the_line_before_this_build(&database).await;
    begin_advance_to_this_build(&database).await;

    let handle = core_handle(database.url());
    let open = handle
        .pools()
        .expect("the statement layer accepts the test URL");
    let ran = install_schema_on(
        open.pools().session_work(),
        ClientFamily::Rust,
        InstallLineRule::Upgrade,
        test_lock(),
        StatementLog::Off,
    )
    .await;
    drop(open);
    let _closed = handle.close().await;

    assert!(matches!(ran, Ok(InstallRan::Migrations)), "{ran:?}");
    assert_eq!(
        stored_release_line(&database).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql())
    );
    assert_eq!(
        fence_answer(&database, RELEASE_LINE.as_sql()).await,
        "ADMITTED"
    );
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(embedded_migrations().len())
    );
    database.drop().await;
}

/// An abandoned request to another line: the run releases its holder lock,
/// withdraws the request, takes the lock again, and advances to this
/// build's line.
#[tokio::test]
async fn an_upgrade_withdraws_an_abandoned_request_to_another_line_and_settles() {
    let database = MigrationTestDatabase::create_installed().await;
    settle_at_the_line_before_this_build(&database).await;
    let before = line_before_this_build();
    let other = RELEASE_LINE.as_sql() + 1;
    database
        .execute(&format!(
            "SELECT horsies_request_line_advance({before}, {other}, 'an abandoned run')"
        ))
        .await;
    let ended = run_upgrade_on(database.url(), &tokio_util::sync::CancellationToken::new()).await;
    assert!(
        matches!(
            ended,
            Ok(crate::broker::release_line::UpgradeOutcome::Settled { to, .. })
                if to == RELEASE_LINE
        ),
        "{ended:?}"
    );
    assert_eq!(
        stored_release_line(&database).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql())
    );
    database.drop().await;
}

/// Under the install lock, the install of `horsies upgrade` into a schema
/// before the release line reads the live workers again: a worker of an
/// earlier build that holds its lock refuses it, and nothing is applied.
#[tokio::test]
async fn the_upgrade_install_into_a_schema_before_the_line_refuses_a_live_older_worker() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_first_migrations(ClientFamily::Rust, release_line_position())
        .await;
    let worker = database
        .live_worker("worker-0.8.2", RecordedTolerance::NotRecorded)
        .await;
    let refused = database
        .upgrade_install(ClientFamily::Rust, InstallLockPlan::fleet())
        .await;
    assert!(
        matches!(
            &refused,
            Err(SchemaInstallError::PreLineWorkersLive {
                stored: crate::broker::release_line::StoredLine::SchemaBeforeLine,
                workers,
                ..
            }) if workers == &vec!["worker-0.8.2".to_owned()]
        ),
        "{refused:?}"
    );
    assert_eq!(
        bookkeeping_rows(&database).await,
        chain_rows(release_line_position())
    );
    drop(worker);
    database.drop().await;
}

/// The names of the statements that `capture` saw logged
/// ([`StatementLog::Info`], target `horsies.sql`), in order.
fn logged_statements(capture: &crate::test_support::LogCapture) -> Vec<String> {
    capture
        .events()
        .into_iter()
        .filter(|event| event.target == "horsies.sql")
        .filter_map(|event| event.field("statement").map(str::to_owned))
        .collect()
}

/// The confirmation of a ready install takes a transaction id and writes
/// WAL, so its commit waits for synchronous replication and covers every
/// earlier commit of the schema.
#[tokio::test]
async fn the_ready_install_confirmation_commits_with_a_wait() {
    let database = MigrationTestDatabase::create_installed().await;
    let writes = crate::test_support::commit_waits::call_writes(
        database.client(),
        CONFIRM_READY_INSTALL.name(),
        CONFIRM_READY_INSTALL.sql(),
        &[],
    )
    .await;
    assert_eq!(writes.rows.len(), 1);
    assert!(
        writes.commit_waits(),
        "transaction id taken: {}, WAL records: {}",
        writes.transaction_id_taken,
        writes.wal_records,
    );
    database.drop().await;
}

/// An install that finds the schema ready with no lock (the family row
/// recorded, every reader published) answers ready only after its
/// confirmation: the read of the state, then the confirmation, and nothing
/// after it.
#[tokio::test]
async fn a_ready_install_ends_with_its_confirmation() {
    let database = MigrationTestDatabase::create_installed().await;
    let capture = crate::test_support::LogCapture::new();
    let guard = capture.set_default();
    let installed = database
        .install_logged(ClientFamily::Rust, test_lock())
        .await;
    drop(guard);
    installed.expect("the install of a ready schema");
    let statements = logged_statements(&capture);
    assert_eq!(
        statements.last().map(String::as_str),
        Some(CONFIRM_READY_INSTALL.name()),
        "{statements:?}"
    );
    assert_eq!(
        statements
            .iter()
            .filter(|name| name.as_str() == CONFIRM_READY_INSTALL.name())
            .count(),
        1,
        "{statements:?}"
    );
    database.drop().await;
}

/// The install of an empty database applies the chain under the install
/// lock and answers ready after one confirmation.
#[tokio::test]
async fn a_first_install_confirms_the_ready_schema_once() {
    let database = MigrationTestDatabase::create().await;
    let capture = crate::test_support::LogCapture::new();
    let guard = capture.set_default();
    let installed = database
        .install_logged(ClientFamily::Rust, test_lock())
        .await;
    drop(guard);
    installed.expect("the first install");
    let statements = logged_statements(&capture);
    assert_eq!(
        statements
            .iter()
            .filter(|name| name.as_str() == CONFIRM_READY_INSTALL.name())
            .count(),
        1,
        "{statements:?}"
    );
    database.drop().await;
}

// ---- The install through a version ----

/// The version of the migration just before the first migration of this
/// build's line: the last migration of the line before this build's (1029).
const THROUGH_THE_LINE_BEFORE: i64 = RELEASE_LINE_START_MIGRATION_VERSION - 1;

impl MigrationTestDatabase {
    /// Runs the install through migration `through` for `own` with the fleet
    /// lock, through a new core handle, and closes the handle.
    async fn install_through(
        &self,
        own: ClientFamily,
        through: i64,
    ) -> Result<(), InstallThroughError> {
        let handle = core_handle(self.database.url());
        let open = handle
            .pools()
            .expect("the statement layer accepts the test URL");
        let installed = install_chain_through_on(
            open.pools().session_work(),
            own,
            through,
            InstallLockPlan::fleet(),
            StatementLog::Off,
        )
        .await;
        drop(open);
        let _closed = handle.close().await;
        installed
    }
}

/// An install through the last migration of the line before this build's
/// writes the version rows up to it, the family row and the line before this
/// build's, and leaves the tables under their old names.
#[tokio::test]
async fn the_install_through_the_line_before_writes_the_chain_up_to_it() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_through(ClientFamily::Rust, THROUGH_THE_LINE_BEFORE)
        .await
        .expect("the install through the last migration of the line before");

    let versions: Vec<i64> = bookkeeping_rows(&database)
        .await
        .iter()
        .map(|(version, ..)| *version)
        .collect();
    assert_eq!(versions.last(), Some(&THROUGH_THE_LINE_BEFORE));
    assert_eq!(
        versions.len(),
        position_of_version(THROUGH_THE_LINE_BEFORE) + 1
    );
    assert_eq!(family_row(&database).await.as_deref(), Some("RUST"));
    let (state, settled) = stored_release_line(&database).await;
    assert_eq!(
        (state.as_str(), settled),
        ("SETTLED", line_before_this_build())
    );
    assert!(relation_exists(&database, "horsies_workflows").await);
    assert!(!relation_exists(&database, "horsies_runs").await);
    database.drop().await;
}

/// An install through the newest migration is the whole chain, settled at
/// this build's line.
#[tokio::test]
async fn the_install_through_the_newest_migration_settles_this_builds_line() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_through(ClientFamily::Rust, expected_schema_version())
        .await
        .expect("the install through the newest migration");

    assert_eq!(
        bookkeeping_rows(&database).await.len(),
        embedded_migrations().len()
    );
    let (state, settled) = stored_release_line(&database).await;
    assert_eq!(
        (state.as_str(), settled),
        ("SETTLED", RELEASE_LINE.as_sql())
    );
    assert!(relation_exists(&database, "horsies_runs").await);
    database.drop().await;
}

/// A version above the chain refuses the install and writes nothing.
#[tokio::test]
async fn the_install_through_a_version_above_the_chain_changes_nothing() {
    let database = MigrationTestDatabase::create().await;
    let above = expected_schema_version() + 1;
    let refused = database.install_through(ClientFamily::Rust, above).await;

    match refused {
        Err(InstallThroughError::AboveChain { version, newest }) => {
            assert_eq!((version, newest), (above, expected_schema_version()));
        }
        other => panic!("expected AboveChain, got {other:?}"),
    }
    assert_empty(&database, "after the refusal").await;
    database.drop().await;
}

/// A version below the chain is not a migration.
#[tokio::test]
async fn the_install_through_a_version_below_the_chain_changes_nothing() {
    let database = MigrationTestDatabase::create().await;
    let refused = database.install_through(ClientFamily::Rust, 7).await;

    match refused {
        Err(InstallThroughError::BelowChain { version, first }) => {
            assert_eq!((version, first), (7, BASELINE_MIGRATION_VERSION));
        }
        other => panic!("expected BelowChain, got {other:?}"),
    }
    assert_empty(&database, "after the refusal").await;
    database.drop().await;
}

/// A version inside the chain that no migration has is refused: a chain
/// with a gap in its versions.
#[test]
fn a_version_inside_the_chain_with_no_migration_is_not_in_the_chain() {
    let versions = [1000, 1001, 1003, 1004];
    assert!(matches!(
        end_of_chain_through(&versions, 1002),
        Err(InstallThroughError::NotInChain { version: 1002 })
    ));
    assert_eq!(end_of_chain_through(&versions, 1003).ok(), Some(3));
}

/// The first migration of this build's line follows the chain of the line
/// before (1029). A chain through 1029 is of the line before this build's;
/// a chain through the first migration of the line is of this build's line.
#[test]
fn the_line_of_a_chain_starts_at_the_first_migration_of_this_line() {
    let start = position_of_version(RELEASE_LINE_START_MIGRATION_VERSION);
    assert_eq!(
        embedded_migrations()[start - 1].version,
        COMMAND_READ_WAITS_FOR_A_FOUND_COMMIT_MIGRATION_VERSION
    );
    assert_eq!(
        release_line_of_chain_of(start).as_sql(),
        line_before_this_build()
    );
    assert_eq!(release_line_of_chain_of(start + 1), RELEASE_LINE);
}

/// An install through a migration of this build's line other than the
/// newest (1030 to 1038) is refused with the next migration, which runs
/// only in an advance; an install through any migration of the line before
/// or through the newest one is not.
#[test]
fn an_install_through_a_migration_inside_this_line_is_refused() {
    let chain = embedded_migrations();
    for (position, migration) in chain.iter().enumerate() {
        let refused = refuse_a_stop_inside_this_line(migration.version, position + 1);
        match (
            migration.version >= RELEASE_LINE_START_MIGRATION_VERSION,
            position + 1 < chain.len(),
        ) {
            (true, true) => match refused {
                Err(InstallThroughError::InsideThisLine {
                    version,
                    line_start,
                    pending,
                }) => assert_eq!(
                    (version, line_start, pending),
                    (
                        migration.version,
                        RELEASE_LINE_START_MIGRATION_VERSION,
                        chain[position + 1].version
                    )
                ),
                other => panic!(
                    "{}: expected InsideThisLine, got {other:?}",
                    migration.version
                ),
            },
            (true, false) | (false, _) => {
                assert!(refused.is_ok(), "{}: {refused:?}", migration.version);
            }
        }
    }
}

/// An install through the run-tables migration, inside this build's line,
/// is refused and writes nothing.
#[tokio::test]
async fn the_install_through_a_migration_inside_this_line_changes_nothing() {
    let database = MigrationTestDatabase::create().await;
    let refused = database
        .install_through(ClientFamily::Rust, RUN_TABLES_MIGRATION_VERSION)
        .await;

    match refused {
        Err(InstallThroughError::InsideThisLine {
            version, pending, ..
        }) => assert_eq!(
            (version, pending),
            (
                RUN_TABLES_MIGRATION_VERSION,
                RUN_FUNCTION_NAMES_MIGRATION_VERSION
            )
        ),
        other => panic!("expected InsideThisLine, got {other:?}"),
    }
    assert_empty(&database, "after the refusal").await;
    database.drop().await;
}

/// A statement of a migration that fails names that migration in the
/// error; the migrations before it stay, and nothing of it remains.
#[tokio::test]
async fn the_install_through_a_version_names_the_migration_whose_statement_failed() {
    let database = MigrationTestDatabase::create().await;
    // A view is not a table, so the state read sees an empty schema; the
    // baseline's CREATE TABLE horsies_tasks then fails.
    database
        .execute("CREATE VIEW horsies_tasks AS SELECT 1 AS id")
        .await;

    let failed = database
        .install_through(ClientFamily::Rust, THROUGH_THE_LINE_BEFORE)
        .await;

    match failed {
        Err(InstallThroughError::Install {
            version,
            cause:
                SchemaInstallError::InMigration {
                    version: failed_version,
                    ..
                },
        }) => assert_eq!(
            (version, failed_version),
            (THROUGH_THE_LINE_BEFORE, BASELINE_MIGRATION_VERSION)
        ),
        other => panic!("expected Install with the failed migration, got {other:?}"),
    }
    assert!(!relation_exists(&database, MIGRATIONS_TABLE).await);
    database.drop().await;
}

/// A met lock wait is the exhausted lock wait of its migration (the install
/// through a version runs once); any other failure stays as it is.
#[test]
fn the_failure_cause_of_an_install_through_a_version_keeps_the_lock_wait_and_the_failure() {
    match run_failure_cause(met_lock_wait()) {
        SchemaInstallError::LockWaitExhausted {
            version,
            lock_wait,
            failure,
        } => {
            assert_eq!(version, 1014);
            assert_eq!(lock_wait, LOCK_WAIT_FLOOR);
            assert_eq!(failure.statement(), "migration_1014_test");
        }
        other => panic!("expected LockWaitExhausted, got {other:?}"),
    }
    match run_failure_cause(RunFailure::Install(SchemaInstallError::Statement(
        carried_failure(),
    ))) {
        SchemaInstallError::Statement(failure) => {
            assert_eq!(failure.statement(), carried_failure().statement());
        }
        other => panic!("expected the statement failure, got {other:?}"),
    }
}

/// A second installer that waited for the lock reads the state under it: the
/// database the first one filled is refused, not installed again.
#[tokio::test]
async fn the_install_through_a_version_reads_the_state_under_the_lock() {
    let database = MigrationTestDatabase::create().await;
    let holder = database.hold_lock(InstallLockPlan::fleet().key).await;
    let waiting = {
        let database_url = database.url().to_owned();
        tokio::spawn(async move {
            let handle = core_handle(&database_url);
            let open = handle.pools().expect("the test URL is accepted");
            let ended = install_chain_through_on(
                open.pools().session_work(),
                ClientFamily::Rust,
                THROUGH_THE_LINE_BEFORE,
                InstallLockPlan::fleet(),
                StatementLog::Off,
            )
            .await;
            drop(open);
            let _closed = handle.close().await;
            ended
        })
    };
    // The waiting installer holds no lock yet; the database is filled by
    // another installer before the lock is released.
    database
        .execute("CREATE TABLE horsies_tasks (id int)")
        .await;
    drop(holder);

    match waiting.await.expect("the waiting installer ends") {
        Err(InstallThroughError::DatabaseNotEmpty { version }) => {
            assert_eq!(version, THROUGH_THE_LINE_BEFORE);
        }
        other => panic!("expected DatabaseNotEmpty, got {other:?}"),
    }
    database.drop().await;
}

/// A database that holds horsies tables is refused and keeps them.
#[tokio::test]
async fn the_install_through_a_version_refuses_a_database_that_is_not_empty() {
    let database = MigrationTestDatabase::create().await;
    database
        .install_through(ClientFamily::Rust, THROUGH_THE_LINE_BEFORE)
        .await
        .expect("the first install");
    let rows_before = bookkeeping_rows(&database).await;

    let refused = database
        .install_through(ClientFamily::Rust, THROUGH_THE_LINE_BEFORE)
        .await;

    match refused {
        Err(InstallThroughError::DatabaseNotEmpty { version }) => {
            assert_eq!(version, THROUGH_THE_LINE_BEFORE);
        }
        other => panic!("expected DatabaseNotEmpty, got {other:?}"),
    }
    assert_eq!(bookkeeping_rows(&database).await, rows_before);
    database.drop().await;
}
