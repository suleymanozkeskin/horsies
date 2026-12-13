use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::operations::CallName;
use crate::refusal::convert::stored_code::{stored_code_in_test, StoredRefusalCode};

use super::*;
use crate::broker::pools::core_pool_for_test_url;
use crate::test_support::TestDatabase;

fn baseline_checksum(form: BaselineForm) -> Vec<u8> {
    embedded_baseline(form).checksum.to_vec()
}

// ---------------------------------------------------------------------------
// Pure unit tests
// ---------------------------------------------------------------------------

#[test]
fn the_chain_of_this_build_is_the_baseline_at_version_1() {
    assert_eq!(BASELINE_MIGRATION_VERSION, 1);
    assert_eq!(expected_schema_version(), 1);
}

#[test]
fn embedded_baseline_files_match_core_baseline_directory() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("baseline");
    let mut on_disk: Vec<String> = std::fs::read_dir(&dir)
        .expect("read core/baseline directory")
        .map(|entry| {
            entry
                .expect("directory entry")
                .file_name()
                .into_string()
                .expect("UTF-8 file name")
        })
        .filter(|name| name.ends_with(".sql"))
        .collect();
    on_disk.sort();

    let embedded: Vec<&str> = BASELINE_SQL_FILES.to_vec();
    assert_eq!(
        on_disk, embedded,
        "core/baseline/*.sql files must exactly match BASELINE_SQL_FILES"
    );

    let tagged = migration_sql_file_texts();
    assert_eq!(tagged.len(), BASELINE_SQL_FILE_TEXTS.len());
    for ((version, name, text), (expected_name, expected_text)) in
        tagged.iter().zip(BASELINE_SQL_FILE_TEXTS.iter())
    {
        assert_eq!(*version, BASELINE_MIGRATION_VERSION);
        assert_eq!(name, expected_name);
        assert_eq!(text, expected_text);
    }
}

#[test]
fn readable_form_omits_compact_checks_and_has_distinct_checksum() {
    let readable_names: Vec<&str> = READABLE_BASELINE_SQL_FILE_TEXTS
        .iter()
        .map(|(name, _)| *name)
        .collect();
    assert_eq!(
        readable_names,
        [
            "0000_bookkeeping.sql",
            "0001_schema.sql",
            "0003_bookkeeping_helpers.sql",
            "0004_task_functions.sql",
            "0005_workflow_functions.sql",
        ]
    );
    assert_ne!(
        baseline_checksum(BaselineForm::Compact),
        baseline_checksum(BaselineForm::Readable),
        "compact and readable baseline forms must have distinct SHA-384 checksums"
    );
    assert_eq!(baseline_checksum(BaselineForm::Compact).len(), 48);
    assert_eq!(baseline_checksum(BaselineForm::Readable).len(), 48);
}

#[test]
fn install_lock_key_matches_sha256_prefix_of_fixed_name() {
    let digest = Sha256::digest(b"horsies:schema:v1");
    let mut first = [0_u8; 8];
    first.copy_from_slice(&digest[..8]);
    let expected = i64::from_be_bytes(first);
    assert_eq!(install_lock_key(), expected);
    assert_eq!(InstallLockPlan::fleet().key, expected);
    assert_eq!(InstallLockPlan::fleet().wait, INSTALL_LOCK_WAIT);
}

#[test]
fn migration_lock_wait_clamps_to_server_bounds() {
    assert_eq!(
        MigrationLockWait::within_bounds(Duration::ZERO).duration(),
        Duration::from_millis(1)
    );
    assert_eq!(
        MigrationLockWait::within_bounds(Duration::from_millis(250)).setting(),
        "250ms"
    );
    assert_eq!(
        MigrationLockWait::within_bounds(Duration::from_secs(u64::from(u32::MAX))).duration(),
        Duration::from_millis(i32::MAX as u64)
    );
}

/// The bookkeeping of `rows`, recorded by `family`.
fn bookkeeping(rows: Vec<StoredMigration>, family: RecordedFamily) -> Bookkeeping {
    Bookkeeping {
        applied: rows,
        family,
    }
}

/// A bookkeeping row of `version` and `checksum`.
fn row(version: i64, checksum: &[u8]) -> StoredMigration {
    StoredMigration {
        version,
        checksum: checksum.to_vec(),
    }
}

/// Each bookkeeping state gives its own outcome: a version above the
/// newest of this build is newer; a ledger with no row or with a version
/// this build does not ship is not this build's chain; a baseline row of
/// another checksum is edited; the baseline row of this build with no
/// family row is not this build's chain; the baseline row of this build is
/// current with its recorded family.
#[test]
fn each_bookkeeping_state_is_classified_by_its_own_cause() {
    let baseline = embedded_baseline(BaselineForm::Compact);
    let own = baseline.version;
    let own_checksum = baseline.checksum.to_vec();
    let altered = vec![0xAA_u8; CHECKSUM_BYTES];
    let rust = RecordedFamily::Recorded(ClientFamily::Rust);
    let cases = [
        (
            bookkeeping(vec![], RecordedFamily::NotRecorded),
            DatabaseState::Unsupported(SchemaRefusal::NotOwnChain {
                content: SchemaContent::OtherVersions { versions: vec![] },
            }),
        ),
        (
            bookkeeping(vec![row(own - 1, &own_checksum)], rust),
            DatabaseState::Unsupported(SchemaRefusal::NotOwnChain {
                content: SchemaContent::OtherVersions {
                    versions: vec![own - 1],
                },
            }),
        ),
        (
            bookkeeping(vec![row(own, &altered)], rust),
            DatabaseState::Unsupported(SchemaRefusal::MigrationEdited {
                version: own,
                stored_checksum: altered.clone(),
                own_checksum: own_checksum.clone(),
            }),
        ),
        (
            bookkeeping(vec![row(own, &own_checksum)], RecordedFamily::NotRecorded),
            DatabaseState::Unsupported(SchemaRefusal::NotOwnChain {
                content: SchemaContent::NoClientFamily,
            }),
        ),
        (
            bookkeeping(vec![row(own, &own_checksum)], rust),
            DatabaseState::Current {
                family: ClientFamily::Rust,
            },
        ),
        (
            bookkeeping(vec![row(own, &own_checksum), row(own + 1, &altered)], rust),
            DatabaseState::Unsupported(SchemaRefusal::SchemaNewer {
                stored: own + 1,
                own,
            }),
        ),
    ];
    for (stored, state) in cases {
        let text = format!("{stored:?}");
        assert_eq!(classify_bookkeeping(stored, baseline), state, "{text}");
    }
}

/// The catalog columns of one read.
const fn columns(
    schema_present: bool,
    schema_empty: bool,
    migrations_table: bool,
    family_table: bool,
) -> CatalogColumns {
    CatalogColumns {
        schema_present,
        schema_empty,
        migrations_table,
        family_table,
    }
}

/// No schema is the install target whatever the other columns say; an
/// empty schema is a new target too; a schema of other objects with no
/// ledger table holds no chain; a schema with a ledger table reads the
/// ledger, with or without the family table.
#[test]
fn the_catalog_columns_give_the_state_of_the_schema() {
    for empty in [false, true] {
        for migrations in [false, true] {
            for family in [false, true] {
                assert_eq!(
                    schema_catalog_of(columns(false, empty, migrations, family)),
                    SchemaCatalog::NoSchema
                );
                assert_eq!(
                    schema_catalog_of(columns(true, true, migrations, family)),
                    SchemaCatalog::EmptySchema
                );
            }
        }
        assert_eq!(
            schema_catalog_of(columns(true, false, false, empty)),
            SchemaCatalog::NoChainTable
        );
    }
    assert_eq!(
        schema_catalog_of(columns(true, false, true, true)),
        SchemaCatalog::ChainTable {
            family: FamilyTable::Present
        }
    );
    assert_eq!(
        schema_catalog_of(columns(true, false, true, false)),
        SchemaCatalog::ChainTable {
            family: FamilyTable::Absent
        }
    );
}

/// The schema that the install creates and binds is [`HORSIES_SCHEMA`],
/// then `pg_temp`.
#[test]
fn the_install_creates_and_binds_the_horsies_schema() {
    assert_eq!(HORSIES_SCHEMA, "horsies");
    assert_eq!(
        CREATE_HORSIES_SCHEMA.sql(),
        format!("CREATE SCHEMA {HORSIES_SCHEMA}")
    );
    assert_eq!(install_search_path(), "horsies, pg_temp");
}

/// A schema that is not this build's chain maps to
/// `DATABASE_SCHEMA_NOT_OWN_CHAIN`, a newer chain to
/// `DATABASE_SCHEMA_NEWER_THAN_CLIENT`, a version of another checksum to
/// `DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT`, and another client family
/// to `DATABASE_OF_OTHER_CLIENT_FAMILY`; a chain with no family row is not
/// this build's chain.
#[test]
fn each_refusal_of_the_target_rule_has_its_deploy_code() {
    use crate::catalog::DeployCode;
    let own = BASELINE_MIGRATION_VERSION;
    let cases = [
        (
            SchemaInstallError::Refused(SchemaRefusal::NotOwnChain {
                content: SchemaContent::NoChainTable,
            }),
            Some(DeployCode::DatabaseSchemaNotOwnChain),
        ),
        (
            SchemaInstallError::Refused(SchemaRefusal::NotOwnChain {
                content: SchemaContent::OtherVersions {
                    versions: vec![own - 1],
                },
            }),
            Some(DeployCode::DatabaseSchemaNotOwnChain),
        ),
        (
            SchemaInstallError::Refused(SchemaRefusal::SchemaNewer {
                stored: own + 1,
                own,
            }),
            Some(DeployCode::DatabaseSchemaNewerThanClient),
        ),
        (
            SchemaInstallError::Refused(SchemaRefusal::MigrationEdited {
                version: own,
                stored_checksum: vec![0],
                own_checksum: vec![1],
            }),
            Some(DeployCode::DatabaseSchemaVersionDiffersFromClient),
        ),
        (
            SchemaInstallError::OtherFamily {
                stored: ClientFamily::Python,
                own: ClientFamily::Rust,
            },
            Some(DeployCode::DatabaseOfOtherClientFamily),
        ),
        (
            SchemaInstallError::Refused(SchemaRefusal::NotOwnChain {
                content: SchemaContent::NoClientFamily,
            }),
            Some(DeployCode::DatabaseSchemaNotOwnChain),
        ),
    ];
    for (error, code) in cases {
        assert!(!error.is_retryable(), "{error:?}");
        let text = format!("{error:?}");
        assert_eq!(
            stored_code_in_test(error, CallName::Send),
            code.map(StoredRefusalCode::Deploy),
            "{text}"
        );
    }
    let texts = [
        (
            DeployCode::DatabaseSchemaNotOwnChain,
            "DATABASE_SCHEMA_NOT_OWN_CHAIN",
        ),
        (
            DeployCode::DatabaseSchemaVersionDiffersFromClient,
            "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT",
        ),
        (
            DeployCode::DatabaseOfOtherClientFamily,
            "DATABASE_OF_OTHER_CLIENT_FAMILY",
        ),
    ];
    for (code, text) in texts {
        assert_eq!(code.as_str(), text);
    }
}

#[test]
fn schema_install_errors_map_cleanly_to_broker_errors() {
    let refused = BrokerError::from(SchemaInstallError::Refused(
        SchemaRefusal::MigrationEdited {
            version: BASELINE_MIGRATION_VERSION,
            stored_checksum: vec![0],
            own_checksum: vec![1],
        },
    ));
    assert!(!refused.is_retryable());

    let other_family = BrokerError::from(SchemaInstallError::OtherFamily {
        stored: ClientFamily::Python,
        own: ClientFamily::Rust,
    });
    assert!(!other_family.is_retryable());
    assert!(other_family.to_string().contains("PYTHON"));
    assert!(other_family.to_string().contains("RUST"));

    let lock_wait = BrokerError::from(SchemaInstallError::Lock(
        InstallLockFailure::WaitBoundReached {
            waited: Duration::from_secs(5),
        },
    ));
    assert!(lock_wait.is_retryable());
}

// ---------------------------------------------------------------------------
// PostgreSQL integration tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fresh_compact_install_creates_baseline_and_bookkeeping() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());

    let ran = install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("fresh compact install succeeds");
    assert_eq!(ran, InstallRan::Migrations);

    // Migration ledger row: the install is one transaction, so the ledger
    // records no run outcome.
    let row = database
        .client()
        .query_one(
            "SELECT version, checksum, execution_time FROM horsies.horsies_migrations",
            &[],
        )
        .await
        .expect("read horsies_migrations");
    assert_eq!(row.get::<_, i64>(0), BASELINE_MIGRATION_VERSION);
    assert_eq!(
        row.get::<_, Vec<u8>>(1),
        baseline_checksum(BaselineForm::Compact)
    );
    assert!(row.get::<_, i64>(2) >= 0);
    let ledger_columns: Vec<String> = database
        .client()
        .query(
            "SELECT column_name::text FROM information_schema.columns \
             WHERE table_schema = 'horsies' AND table_name = 'horsies_migrations' \
             ORDER BY ordinal_position",
            &[],
        )
        .await
        .expect("read the ledger columns")
        .into_iter()
        .map(|column| column.get(0))
        .collect();
    assert_eq!(
        ledger_columns,
        [
            "version",
            "description",
            "installed_on",
            "checksum",
            "execution_time"
        ]
    );

    // Client family row.
    let family: String = database
        .client()
        .query_one("SELECT family FROM horsies.horsies_client_family", &[])
        .await
        .expect("read horsies_client_family")
        .get(0);
    assert_eq!(family, "RUST");

    // Installation id row (v4 UUID).
    let installation_id: Uuid = database
        .client()
        .query_one(
            "SELECT installation_id FROM horsies.horsies_installation",
            &[],
        )
        .await
        .expect("read horsies_installation")
        .get(0);
    assert_eq!(installation_id.get_version_num(), 4);

    // The bookkeeping is the chain, the family and the installation id only.
    let bookkeeping: Vec<String> = database
        .client()
        .query(
            "SELECT c.relname::text FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'horsies' AND c.relkind = 'r' \
               AND c.relname IN ('horsies_migrations', 'horsies_client_family', \
                   'horsies_installation', 'horsies_schema_version', 'horsies_release_line') \
             ORDER BY 1",
            &[],
        )
        .await
        .expect("read the bookkeeping tables")
        .into_iter()
        .map(|table| table.get(0))
        .collect();
    assert_eq!(
        bookkeeping,
        [
            "horsies_client_family",
            "horsies_installation",
            "horsies_migrations"
        ]
    );

    // Compact CHECK form applied and preserves readable comment in pg_description.
    let check_row = database
        .client()
        .query_one(
            "SELECT pg_get_constraintdef(c.oid), obj_description(c.oid, 'pg_constraint')
             FROM pg_constraint c
             WHERE c.conname = 'horsies_task_names_mode_known'",
            &[],
        )
        .await
        .expect("read compact CHECK definition");
    let def: String = check_row.get(0);
    let comment: Option<String> = check_row.get(1);
    assert!(
        def.contains("'{1,2,3}'::smallint[]"),
        "compact install should apply compact array CHECK: {def}"
    );
    assert_eq!(
        comment.as_deref(),
        Some("readable form: execution_mode IN (1, 2, 3)")
    );

    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn fresh_readable_install_omits_compact_checks_and_differs_from_compact_checksum() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());

    let ran = install_schema_with_form_on(
        &pool,
        ClientFamily::Rust,
        BaselineForm::Readable,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("fresh readable install succeeds");
    assert_eq!(ran, InstallRan::Migrations);

    let checksum: Vec<u8> = database
        .client()
        .query_one(
            "SELECT checksum FROM horsies.horsies_migrations WHERE version = $1",
            &[&BASELINE_MIGRATION_VERSION],
        )
        .await
        .expect("read stored checksum")
        .get(0);
    assert_eq!(checksum, baseline_checksum(BaselineForm::Readable));

    let check_row = database
        .client()
        .query_one(
            "SELECT pg_get_constraintdef(c.oid), obj_description(c.oid, 'pg_constraint')
             FROM pg_constraint c
             WHERE c.conname = 'horsies_task_names_mode_known'",
            &[],
        )
        .await
        .expect("read readable CHECK definition");
    let def: String = check_row.get(0);
    let comment: Option<String> = check_row.get(1);
    assert!(
        !def.contains("'{1,2,3}'::smallint[]"),
        "readable install must not rewrite CHECKs into compact form: {def}"
    );
    assert_eq!(comment, None);

    // Second readable install is idempotent.
    let second = install_schema_with_form_on(
        &pool,
        ClientFamily::Rust,
        BaselineForm::Readable,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("second readable install succeeds");
    assert_eq!(second, InstallRan::NoMigration);

    // Compact install against a readable-installed DB refuses with MigrationEdited.
    let refused = install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect_err("compact install against readable DB must refuse checksum mismatch");
    assert!(
        matches!(
            refused,
            SchemaInstallError::Refused(SchemaRefusal::MigrationEdited {
                version: BASELINE_MIGRATION_VERSION,
                ..
            })
        ),
        "unexpected refusal: {refused:?}"
    );

    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn second_install_is_idempotent_and_leaves_bookkeeping_unchanged() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());

    let first = install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("first install");
    assert_eq!(first, InstallRan::Migrations);

    let before: (DateTime<Utc>, Uuid) = {
        let row = database
            .client()
            .query_one(
                "SELECT (SELECT installed_on FROM horsies.horsies_migrations WHERE version = $1),
                        (SELECT installation_id FROM horsies.horsies_installation)",
                &[&BASELINE_MIGRATION_VERSION],
            )
            .await
            .expect("read before second install");
        (row.get(0), row.get(1))
    };

    let second = install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("second install");
    assert_eq!(second, InstallRan::NoMigration);

    let after: (DateTime<Utc>, Uuid) = {
        let row = database
            .client()
            .query_one(
                "SELECT (SELECT installed_on FROM horsies.horsies_migrations WHERE version = $1),
                        (SELECT installation_id FROM horsies.horsies_installation)",
                &[&BASELINE_MIGRATION_VERSION],
            )
            .await
            .expect("read after second install");
        (row.get(0), row.get(1))
    };
    assert_eq!(before, after);

    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn checksum_mismatch_is_refused_without_modifying_database() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());

    install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("initial install");

    let mutated = vec![0x55_u8; CHECKSUM_BYTES];
    database
        .client()
        .execute(
            "UPDATE horsies.horsies_migrations SET checksum = $1 WHERE version = $2",
            &[&mutated, &BASELINE_MIGRATION_VERSION],
        )
        .await
        .expect("mutate stored checksum");

    let error = install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect_err("mutated checksum must be refused");

    match error {
        SchemaInstallError::Refused(SchemaRefusal::MigrationEdited {
            version,
            stored_checksum,
            own_checksum,
        }) => {
            assert_eq!(version, BASELINE_MIGRATION_VERSION);
            assert_eq!(stored_checksum, mutated);
            assert_eq!(own_checksum, baseline_checksum(BaselineForm::Compact));
        }
        other => panic!("expected MigrationEdited refusal, got {other:?}"),
    }

    let still_mutated: Vec<u8> = database
        .client()
        .query_one(
            "SELECT checksum FROM horsies.horsies_migrations WHERE version = $1",
            &[&BASELINE_MIGRATION_VERSION],
        )
        .await
        .expect("read stored checksum")
        .get(0);
    assert_eq!(still_mutated, mutated);

    pool.close();
    database.drop().await;
}

/// A database whose chain holds a version above this build's newest is
/// refused as newer, before the install lock, and the install writes
/// nothing.
#[tokio::test]
async fn a_newer_chain_is_refused_without_modifying_database() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());
    install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("initial install");
    let newer = BASELINE_MIGRATION_VERSION + 1;
    database
        .client()
        .execute(
            "INSERT INTO horsies.horsies_migrations \
                 (version, description, installed_on, checksum, execution_time) \
             VALUES ($1, 'a later version', now(), '\\x00'::bytea, 0)",
            &[&newer],
        )
        .await
        .expect("record a later version of the chain");

    let error = install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect_err("a newer chain must be refused");

    assert!(
        matches!(
            error,
            SchemaInstallError::Refused(SchemaRefusal::SchemaNewer { stored, own })
                if stored == newer && own == BASELINE_MIGRATION_VERSION
        ),
        "expected SchemaNewer, got {error:?}"
    );
    assert!(!error.is_retryable());
    let rows: i64 = database
        .client()
        .query_one("SELECT count(*) FROM horsies.horsies_migrations", &[])
        .await
        .expect("read the bookkeeping")
        .get(0);
    assert_eq!(rows, 2);

    pool.close();
    database.drop().await;
}

/// The relations of the schema `horsies` with the rows of its ledger (none
/// when it has no ledger table), for a check that an install wrote nothing.
async fn horsies_schema_contents(database: &TestDatabase) -> (Vec<String>, Vec<i64>) {
    let relations: Vec<String> = database
        .client()
        .query(
            "SELECT c.relname::text FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'horsies' ORDER BY 1",
            &[],
        )
        .await
        .expect("read the relations of the schema horsies")
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    let ledger: Vec<i64> = match relations.iter().any(|name| name == MIGRATIONS_TABLE) {
        true => database
            .client()
            .query(
                "SELECT version FROM horsies.horsies_migrations ORDER BY version",
                &[],
            )
            .await
            .expect("read the ledger")
            .into_iter()
            .map(|row| row.get(0))
            .collect(),
        false => Vec::new(),
    };
    (relations, ledger)
}

/// Installs into `database` and returns the refusal.
async fn refused_install(pool: &CorePool) -> SchemaInstallError {
    install_schema_on(
        pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect_err("the install must be refused")
}

/// A schema `horsies` that holds no `horsies_migrations` table (here an
/// object of a baseline name, made outside horsies) is not this build's
/// chain: the install is refused as `DATABASE_SCHEMA_NOT_OWN_CHAIN`, not
/// retryable, and writes nothing.
#[tokio::test]
async fn a_schema_horsies_with_no_chain_table_is_refused_as_not_own_chain_and_nothing_is_written() {
    let database = TestDatabase::create_empty().await;
    database
        .client()
        .batch_execute(
            "CREATE SCHEMA horsies; \
             CREATE TABLE horsies.horsies_client_family (only_row boolean)",
        )
        .await
        .expect("create a schema horsies of another origin");
    let before = horsies_schema_contents(&database).await;
    let pool = core_pool_for_test_url(database.url());

    let error = refused_install(&pool).await;

    assert!(
        matches!(
            &error,
            SchemaInstallError::Refused(SchemaRefusal::NotOwnChain {
                content: SchemaContent::NoChainTable
            })
        ),
        "expected NotOwnChain with no chain table, got {error:?}"
    );
    assert!(!error.is_retryable());
    assert_eq!(
        stored_code_in_test(error, CallName::Send),
        Some(StoredRefusalCode::Deploy(
            crate::catalog::DeployCode::DatabaseSchemaNotOwnChain
        ))
    );
    assert_eq!(horsies_schema_contents(&database).await, before);

    pool.close();
    database.drop().await;
}

/// A schema `horsies` whose ledger holds no version of this build's chain
/// (here an installed chain whose ledger row was deleted) is refused as
/// `DATABASE_SCHEMA_NOT_OWN_CHAIN`, and the install writes nothing.
#[tokio::test]
async fn a_ledger_of_other_versions_is_refused_as_not_own_chain_and_nothing_is_written() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());
    install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("initial install");
    database
        .client()
        .execute("DELETE FROM horsies.horsies_migrations", &[])
        .await
        .expect("empty the ledger");
    let before = horsies_schema_contents(&database).await;

    let error = refused_install(&pool).await;

    assert!(
        matches!(
            &error,
            SchemaInstallError::Refused(SchemaRefusal::NotOwnChain {
                content: SchemaContent::OtherVersions { versions }
            }) if versions.is_empty()
        ),
        "expected NotOwnChain with no version, got {error:?}"
    );
    assert_eq!(horsies_schema_contents(&database).await, before);

    pool.close();
    database.drop().await;
}

/// The oid of the schema `horsies` and the count of its relations,
/// functions and types; `None` when the schema does not exist.
async fn horsies_schema_objects(database: &TestDatabase) -> Option<(u32, i64)> {
    database
        .client()
        .query_opt(
            "SELECT n.oid, \
                    (SELECT count(*) FROM pg_class c WHERE c.relnamespace = n.oid) \
                  + (SELECT count(*) FROM pg_proc p WHERE p.pronamespace = n.oid) \
                  + (SELECT count(*) FROM pg_type t WHERE t.typnamespace = n.oid) \
             FROM pg_namespace n WHERE n.nspname = 'horsies'",
            &[],
        )
        .await
        .expect("read the schema horsies")
        .map(|row| (row.get(0), row.get(1)))
}

/// An empty schema `horsies` (no relation, function, type or sequence),
/// created before the install as a DBA would create it, is a new target:
/// the install runs in it with no `CREATE SCHEMA` (the schema keeps its
/// oid), applies the chain, and a second install finds the chain.
#[tokio::test]
async fn an_empty_schema_horsies_created_before_the_install_is_installed_into_as_it_is() {
    let database = TestDatabase::create_empty().await;
    database
        .client()
        .batch_execute("CREATE SCHEMA horsies")
        .await
        .expect("create the empty schema");
    let Some((created_oid, 0)) = horsies_schema_objects(&database).await else {
        panic!("the schema horsies is created empty");
    };
    let pool = core_pool_for_test_url(database.url());

    let ran = install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("the install runs in the empty schema");

    assert_eq!(ran, InstallRan::Migrations);
    let (installed_oid, objects) = horsies_schema_objects(&database)
        .await
        .expect("the schema horsies stays");
    assert_eq!(installed_oid, created_oid, "the install created no schema");
    assert!(objects > 0);
    let (_relations, ledger) = horsies_schema_contents(&database).await;
    assert_eq!(ledger, [BASELINE_MIGRATION_VERSION]);
    let again = install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("a second install finds the chain");
    assert_eq!(again, InstallRan::NoMigration);

    pool.close();
    database.drop().await;
}

/// A schema `horsies` that holds one object of another origin, of each
/// kind that the emptiness rule names (a table, a sequence, a function, a
/// type), is not empty and holds no chain: the install is refused as
/// `DATABASE_SCHEMA_NOT_OWN_CHAIN`, and writes nothing.
#[tokio::test]
async fn a_schema_horsies_with_one_foreign_object_of_any_kind_is_refused_as_not_own_chain() {
    let foreign_objects = [
        "CREATE TABLE horsies.foreign_rows (id integer)",
        "CREATE SEQUENCE horsies.foreign_numbers",
        "CREATE FUNCTION horsies.foreign_answer() RETURNS integer LANGUAGE sql AS 'SELECT 1'",
        "CREATE TYPE horsies.foreign_kind AS ENUM ('one')",
    ];
    for foreign in foreign_objects {
        let database = TestDatabase::create_empty().await;
        database
            .client()
            .batch_execute(&format!("CREATE SCHEMA horsies; {foreign}"))
            .await
            .expect("create a schema horsies with one foreign object");
        let before = horsies_schema_objects(&database).await;
        let pool = core_pool_for_test_url(database.url());

        let error = refused_install(&pool).await;

        assert!(
            matches!(
                &error,
                SchemaInstallError::Refused(SchemaRefusal::NotOwnChain {
                    content: SchemaContent::NoChainTable
                })
            ),
            "{foreign}: expected NotOwnChain with no chain table, got {error:?}"
        );
        assert_eq!(
            stored_code_in_test(error, CallName::Send),
            Some(StoredRefusalCode::Deploy(
                crate::catalog::DeployCode::DatabaseSchemaNotOwnChain
            )),
            "{foreign}"
        );
        assert_eq!(horsies_schema_objects(&database).await, before, "{foreign}");
        pool.close();
        database.drop().await;
    }
}

/// An object of a baseline name in another schema (`public`) is not a
/// horsies object: the install runs, and the object stays as it was.
#[tokio::test]
async fn an_object_of_a_baseline_name_outside_the_schema_does_not_stop_the_install() {
    let database = TestDatabase::create_empty().await;
    database
        .client()
        .batch_execute("CREATE TABLE public.horsies_client_family (only_row boolean)")
        .await
        .expect("create a table of a baseline name in public");
    let pool = core_pool_for_test_url(database.url());

    let ran = install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("the install runs");

    assert_eq!(ran, InstallRan::Migrations);
    let public_columns: i64 = database
        .client()
        .query_one(
            "SELECT count(*) FROM information_schema.columns \
             WHERE table_schema = 'public' AND table_name = 'horsies_client_family'",
            &[],
        )
        .await
        .expect("read the public table")
        .get(0);
    assert_eq!(public_columns, 1);

    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn other_client_family_is_refused_without_modifying_database() {
    for stored_family in [ClientFamily::Python, ClientFamily::TypeScript] {
        let database = TestDatabase::create_empty().await;
        let pool = core_pool_for_test_url(database.url());

        let installed = install_schema_on(
            &pool,
            stored_family,
            InstallLockPlan::fleet(),
            StatementLog::Off,
        )
        .await
        .expect("install for stored family");
        assert_eq!(installed, InstallRan::Migrations);

        let error = install_schema_on(
            &pool,
            ClientFamily::Rust,
            InstallLockPlan::fleet(),
            StatementLog::Off,
        )
        .await
        .expect_err("different client family must be refused");

        assert!(
            matches!(
                error,
                SchemaInstallError::OtherFamily {
                    stored,
                    own: ClientFamily::Rust,
                } if stored == stored_family
            ),
            "expected OtherFamily({stored_family:?}, Rust), got {error:?}"
        );

        let recorded: String = database
            .client()
            .query_one("SELECT family FROM horsies.horsies_client_family", &[])
            .await
            .expect("read client family")
            .get(0);
        assert_eq!(recorded, stored_family.as_str());

        pool.close();
        database.drop().await;
    }
}

#[tokio::test]
async fn concurrent_install_serializes_under_install_lock() {
    let database = TestDatabase::create_empty().await;
    let pool_a = core_pool_for_test_url(database.url());
    let pool_b = core_pool_for_test_url(database.url());

    let (result_a, result_b) = tokio::join!(
        install_schema_on(
            &pool_a,
            ClientFamily::Rust,
            InstallLockPlan::fleet(),
            StatementLog::Off,
        ),
        install_schema_on(
            &pool_b,
            ClientFamily::Rust,
            InstallLockPlan::fleet(),
            StatementLog::Off,
        ),
    );
    let ran_a = result_a.expect("installer A succeeds");
    let ran_b = result_b.expect("installer B succeeds");
    assert!(
        matches!(
            (ran_a, ran_b),
            (InstallRan::Migrations, InstallRan::NoMigration)
                | (InstallRan::NoMigration, InstallRan::Migrations)
        ),
        "exactly one concurrent installer should run migrations: ({ran_a:?}, {ran_b:?})"
    );

    pool_a.close();
    pool_b.close();
    database.drop().await;
}

#[tokio::test]
async fn install_waits_for_held_lock_and_respects_wait_bound() {
    let database = TestDatabase::create_empty().await;
    let holder = database.connect().await;
    let locked: bool = holder
        .query_one("SELECT pg_try_advisory_lock($1)", &[&install_lock_key()])
        .await
        .expect("acquire install lock on holder")
        .get(0);
    assert!(locked);

    let pool = core_pool_for_test_url(database.url());
    let short_lock = InstallLockPlan::fleet().waited_for(Duration::from_millis(120));

    let error = install_schema_on(&pool, ClientFamily::Rust, short_lock, StatementLog::Off)
        .await
        .expect_err("install must fail when lock is held past wait bound");
    assert!(
        matches!(
            error,
            SchemaInstallError::Lock(InstallLockFailure::WaitBoundReached { .. })
        ),
        "expected WaitBoundReached, got {error:?}"
    );

    let unlocked: bool = holder
        .query_one("SELECT pg_advisory_unlock($1)", &[&install_lock_key()])
        .await
        .expect("release install lock")
        .get(0);
    assert!(unlocked);

    let installed = install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("install succeeds once lock is released");
    assert_eq!(installed, InstallRan::Migrations);

    pool.close();
    drop(holder);
    database.drop().await;
}

#[tokio::test]
async fn clock_wrappers_exist_and_inline_in_planner() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());

    install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("install baseline");

    let row = database
        .client()
        .query_one(
            "SELECT horsies.horsies_now(), horsies.horsies_clock_timestamp()",
            &[],
        )
        .await
        .expect("call horsies clock wrappers");
    let now_ts: DateTime<Utc> = row.get(0);
    let clock_ts: DateTime<Utc> = row.get(1);
    assert!(clock_ts >= now_ts - chrono::TimeDelta::seconds(5));

    let plan_lines: Vec<String> = database
        .client()
        .query(
            "EXPLAIN (VERBOSE, COSTS OFF) SELECT horsies.horsies_now(), horsies.horsies_clock_timestamp()",
            &[],
        )
        .await
        .expect("explain clock wrappers")
        .into_iter()
        .map(|plan_row| plan_row.get::<_, String>(0))
        .collect();
    let plan = plan_lines.join("\n");
    assert!(
        plan.contains("now()"),
        "horsies_now() must inline to now() in planner: {plan}"
    );
    assert!(
        plan.contains("clock_timestamp()"),
        "horsies_clock_timestamp() must inline to clock_timestamp() in planner: {plan}"
    );
    assert!(
        !plan.contains("horsies_now") && !plan.contains("horsies_clock_timestamp"),
        "planner output must not retain wrapper function calls: {plan}"
    );

    pool.close();
    database.drop().await;
}

/// The functions that name the schema in their bodies instead of binding
/// their search path: the planner inlines them, or a statement calls them
/// once per row.
const QUALIFIED_BODY_FUNCTIONS: &[&str] = &[
    "horsies_clock_timestamp",
    "horsies_crash_limit_event_data",
    "horsies_feed_event",
    "horsies_feed_workflow_event_data",
    "horsies_now",
    "horsies_owe_notice",
    "horsies_run_limit_lock_key",
    "horsies_task_fact_leaf_name",
    "horsies_uuid_time",
    "horsies_workflow_fact_leaf_name",
    "horsies_workflow_run_lock_key",
];

/// The search path setting of a bound function.
const BOUND_SEARCH_PATH: &str = "search_path=horsies, pg_temp";

/// Every object of the install is in the schema `horsies` and none is in
/// `public`; each function binds its search path, except the functions of
/// [`QUALIFIED_BODY_FUNCTIONS`]; and those bodies, with a bound function,
/// run on a session whose search path is empty.
#[tokio::test]
async fn every_function_binds_its_search_path_or_names_the_schema_in_its_body() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());
    install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("install baseline");
    let client = database.client();

    let outside: i64 = client
        .query_one(
            "SELECT (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname <> 'horsies' AND c.relname LIKE 'horsies\\_%') \
                  + (SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace \
                     WHERE n.nspname <> 'horsies' AND p.proname LIKE 'horsies\\_%')",
            &[],
        )
        .await
        .expect("read the objects outside the schema")
        .get(0);
    assert_eq!(outside, 0);

    let functions = client
        .query(
            "SELECT p.proname::text, coalesce(p.proconfig, '{}') FROM pg_proc p \
             JOIN pg_namespace n ON n.oid = p.pronamespace \
             WHERE n.nspname = 'horsies' ORDER BY 1",
            &[],
        )
        .await
        .expect("read the functions of the schema");
    assert_eq!(functions.len(), 45);
    for function in &functions {
        let name: String = function.get(0);
        let config: Vec<String> = function.get(1);
        let expected: Vec<String> = match QUALIFIED_BODY_FUNCTIONS.contains(&name.as_str()) {
            true => Vec::new(),
            false => vec![BOUND_SEARCH_PATH.to_owned()],
        };
        assert_eq!(config, expected, "{name}");
    }

    client
        .batch_execute(
            "BEGIN; SET LOCAL search_path = ''; \
             SELECT horsies.horsies_owe_notice('horsies_schema_probe', 'payload'); \
             SELECT horsies.horsies_task_fact_leaf_name('horsies_task_runs', 1::smallint, gen_random_uuid()); \
             SELECT horsies.horsies_workflow_fact_leaf_name('horsies_workflow_runs', 1::smallint, gen_random_uuid()); \
             SELECT horsies.horsies_now(), horsies.horsies_clock_timestamp(), \
                    horsies.horsies_uuid_time(gen_random_uuid()), \
                    horsies.horsies_workflow_run_lock_key(gen_random_uuid()), \
                    horsies.horsies_run_limit_lock_key(1, gen_random_uuid()), \
                    horsies.horsies_crash_limit_detail(1::smallint, 3::smallint), \
                    horsies.horsies_crash_limit_event_data(1::smallint, 3::smallint), \
                    horsies.horsies_feed_event(1::smallint, NULL, NULL, NULL, NULL, NULL, now(), NULL, NULL), \
                    horsies.horsies_feed_workflow_event_data(NULL, NULL, NULL), \
                    horsies.horsies_id_range_admit(ARRAY[1]); \
             ROLLBACK;",
        )
        .await
        .expect("the functions run with an empty search path");

    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn task_functions_install_on_both_compact_and_readable_forms() {
    const EXPECTED_FUNCTIONS: &[&str] = &[
        "horsies_arm_wake_up",
        "horsies_begin_wake_up",
        "horsies_crash_limit_detail",
        "horsies_crash_limit_event_data",
        "horsies_end_task_run",
        "horsies_end_task_run_batch",
        "horsies_end_workflow_run",
        "horsies_enter_workflow_ending",
        "horsies_insert_version_move_refused_at_ending",
        "horsies_keep_wake_up_for_fresh_confirmation",
        "horsies_lease_expiry_pass",
        "horsies_quarantine_workflow_run",
        "horsies_release_attempt",
        "horsies_release_unreached_confirmation",
        "horsies_release_wake_up",
        "horsies_renew_attempt_leases",
        "horsies_return_attempt_permits",
        "horsies_return_wake_up_permits",
        "horsies_run_limit_arrive_attempt_locked",
        "horsies_run_limit_arrive_locked",
        "horsies_run_limit_arrive_wake_up_locked",
        "horsies_run_limit_grow_key",
        "horsies_run_limit_move_place_locked",
        "horsies_run_limit_next_place",
        "horsies_run_limit_remove_waiter_locked",
        "horsies_run_limit_shrink_free",
        "horsies_task_fact_leaf_name",
        "horsies_workflow_fact_leaf_name",
    ];

    for form in [BaselineForm::Compact, BaselineForm::Readable] {
        let database = TestDatabase::create_empty().await;
        let pool = core_pool_for_test_url(database.url());

        install_schema_with_form_on(
            &pool,
            ClientFamily::Rust,
            form,
            InstallLockPlan::fleet(),
            StatementLog::Off,
        )
        .await
        .expect("install baseline form");

        let rows = database
            .client()
            .query(
                "SELECT p.proname::text
                 FROM pg_proc p
                 JOIN pg_namespace n ON n.oid = p.pronamespace
                 WHERE n.nspname = 'horsies'
                   AND p.proname = ANY($1)
                 ORDER BY p.proname",
                &[&EXPECTED_FUNCTIONS],
            )
            .await
            .expect("query installed task functions");
        let installed: Vec<String> = rows.into_iter().map(|r| r.get(0)).collect();
        let expected: Vec<String> = EXPECTED_FUNCTIONS.iter().map(|s| (*s).to_owned()).collect();
        assert_eq!(installed, expected, "form={form:?}");

        pool.close();
        database.drop().await;
    }
}
