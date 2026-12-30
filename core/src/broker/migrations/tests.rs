use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::client_calls::refusal_of::stored_code::{stored_code_in_test, StoredRefusalCode};
use perennial_core_model::core::call_name::CallName;

use super::stored_chain::{stored_chain_in_test, StoredMigration};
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
fn the_chain_of_this_build_is_the_baseline_and_migration_2() {
    assert_eq!(BASELINE_MIGRATION_VERSION, 1);
    let versions: Vec<i64> = shipped_chain()
        .migrations()
        .map(|one| one.version)
        .collect();
    assert_eq!(versions, [1, 2]);
    assert_eq!(expected_schema_version(), 2);
}

/// A tool that runs the texts of the install chain gets each file of the
/// baseline and each later migration, so it sees the schema of this build.
#[test]
fn the_install_chain_texts_are_the_baseline_files_and_every_later_migration() {
    let texts: Vec<InstallChainText> = install_chain_sql_texts().collect();
    let baseline: Vec<(&str, &str)> = texts
        .iter()
        .filter(|text| text.version == BASELINE_MIGRATION_VERSION)
        .map(|text| (text.name, text.sql))
        .collect();
    assert_eq!(baseline, BASELINE_SQL_FILE_TEXTS);
    let mut versions: Vec<i64> = texts.iter().map(|text| text.version).collect();
    versions.dedup();
    let shipped: Vec<i64> = shipped_chain()
        .migrations()
        .map(|migration| migration.version)
        .collect();
    assert_eq!(versions, shipped);
}

/// A function of the schema raises an own SQLSTATE (one with the letter `H`)
/// for a cause that its caller reads as a typed error. A code that is not in
/// this list would reach the caller as a refused statement with no meaning.
#[test]
fn each_own_sqlstate_that_a_function_raises_has_its_typed_error() {
    let raised: BTreeSet<&str> = BASELINE_SQL_FILE_TEXTS
        .iter()
        .flat_map(|(_name, text)| text.split("ERRCODE = '").skip(1))
        .filter_map(|after| after.split('\'').next())
        .filter(|code| code.len() == 5 && code.contains('H'))
        .collect();

    assert_eq!(
        raised,
        BTreeSet::from([
            crate::workflow_engine::hooks::run_end::ENDING_CAUSE_MISSING_SQLSTATE,
            crate::broker::terminalization::ERROR_CODE_NOT_REGISTERED_SQLSTATE,
            perennial_core_db::db::claim_of_call::CLAIM_OF_CALL_LOST_SQLSTATE,
            perennial_core_db::db::claim_of_call::CLAIM_OF_CALL_LOCKED_SQLSTATE,
        ])
    );
}

/// The database of an earlier build of this version holds the checksum of the joined
/// text, and the install sends the joined text.
#[test]
fn the_baseline_runs_and_is_hashed_as_its_files_with_no_separator() {
    for (form, files) in [
        (BaselineForm::RowRules, BASELINE_SQL_FILE_TEXTS),
        (BaselineForm::Readable, READABLE_BASELINE_SQL_FILE_TEXTS),
    ] {
        let joined: String = files.iter().map(|(_name, text)| *text).collect();
        assert_eq!(
            baseline_checksum(form),
            Sha384::digest(joined.as_bytes()).to_vec(),
            "{form:?}"
        );
        let texts = files.iter().map(|(_name, text)| *text);
        let change = SchemaChangeText::of_parts("the baseline of a test", texts);
        assert!(change.sql().ends_with(&joined), "{form:?}");
    }
}

#[test]
fn the_server_floor_is_postgresql_16_and_refuses_below_it_with_its_deploy_code() {
    assert_eq!(MINIMUM_SERVER_VERSION_NUM, 160_000);
    let refusal = check_server_version(150_000).expect_err("PostgreSQL 15 must be refused");
    assert_eq!(
        refusal,
        SchemaRefusal::ServerVersionUnsupported {
            found: 150_000,
            minimum: 160_000,
        }
    );
    assert_eq!(
        refusal.deploy_code(),
        perennial_core_model::catalog::DeployCode::DatabaseServerVersionUnsupported
    );
    assert_eq!(refusal.schema_versions(), None);
    let text = refusal.to_string();
    assert!(text.contains("150000") && text.contains("160000"), "{text}");
    assert!(check_server_version(160_000).is_ok());
    assert!(check_server_version(180_007).is_ok());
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

    let embedded: Vec<&str> = BASELINE_SQL_FILE_TEXTS
        .iter()
        .map(|(name, _text)| *name)
        .collect();
    assert_eq!(
        on_disk, embedded,
        "core/baseline/*.sql files must exactly match BASELINE_SQL_FILE_TEXTS"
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
fn readable_form_omits_the_row_rules_and_has_a_distinct_checksum() {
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
        baseline_checksum(BaselineForm::RowRules),
        baseline_checksum(BaselineForm::Readable),
        "the default and the readable baseline form must have distinct SHA-384 checksums"
    );
    assert_eq!(baseline_checksum(BaselineForm::RowRules).len(), 48);
    assert_eq!(baseline_checksum(BaselineForm::Readable).len(), 48);
}

#[test]
fn install_lock_key_matches_sha256_prefix_of_fixed_name() {
    let digest = Sha256::digest(b"perennial:schema:v1");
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

/// A lock wait with a part below one millisecond reaches PostgreSQL rounded
/// UP to whole milliseconds, so the wait is never shorter than asked and a
/// part below one millisecond never becomes `0ms` (no limit).
#[test]
fn a_lock_wait_with_a_part_below_one_millisecond_is_sent_rounded_up() {
    for (wait, setting) in [
        (Duration::from_micros(1), "1ms"),
        (Duration::from_micros(1_000), "1ms"),
        (Duration::from_micros(1_001), "2ms"),
        (Duration::from_micros(250_400), "251ms"),
    ] {
        assert_eq!(
            MigrationLockWait::within_bounds(wait).setting(),
            setting,
            "{wait:?}"
        );
    }
}

#[test]
fn stored_versions_name_the_lowest_and_the_newest_above_the_build() {
    let text = |lowest: &[i64], above_build| {
        StoredVersions {
            lowest: lowest.to_vec(),
            above_build,
        }
        .to_string()
    };
    assert_eq!(text(&[], NewestAboveBuild::NoVersion), "no version");
    assert_eq!(
        text(&[1, 2], NewestAboveBuild::NoVersion),
        "the lowest versions 1, 2"
    );
    assert_eq!(
        text(&[], NewestAboveBuild::Version(70)),
        "the newest version 70"
    );
    assert_eq!(
        text(&[1], NewestAboveBuild::Version(70)),
        "the lowest versions 1 and the newest version 70"
    );
}

/// The chain of a build that ships no migration after the baseline.
fn chain_of_the_baseline_alone() -> ShippedChain {
    shipped_chain_of(&EmbeddedBaseline::build_with(BaselineForm::RowRules, &[]))
}

/// The bookkeeping of `rows`, recorded by `family`, as a build with
/// [`chain_of_the_baseline_alone`] reads it.
fn bookkeeping(rows: &[StoredMigration], family: RecordedFamily) -> Bookkeeping {
    Bookkeeping {
        applied: stored_chain_in_test(rows, &chain_of_the_baseline_alone()),
        family,
    }
}

/// The stored versions `lowest`, with none above the newest of the build.
fn within_build(lowest: Vec<i64>) -> StoredVersions {
    StoredVersions {
        lowest,
        above_build: NewestAboveBuild::NoVersion,
    }
}

/// A bookkeeping row of `version` and `checksum` that every build serves.
fn row(version: i64, checksum: &[u8]) -> StoredMigration {
    row_with_minimum(version, checksum, 1)
}

/// A bookkeeping row of `version`, `checksum` and `min_compatible_version`.
fn row_with_minimum(version: i64, checksum: &[u8], minimum: i64) -> StoredMigration {
    StoredMigration {
        version,
        checksum: checksum.to_vec(),
        min_compatible_version: minimum,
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
    let baseline = &EmbeddedBaseline::build_with(BaselineForm::RowRules, &[]);
    let own = baseline.version;
    let own_checksum = baseline.checksum.to_vec();
    let altered = vec![0xAA_u8; CHECKSUM_BYTES];
    let rust = RecordedFamily::Recorded(ClientFamily::Rust);
    let cases = [
        (
            bookkeeping(&[], RecordedFamily::NotRecorded),
            DatabaseState::Unsupported(SchemaRefusal::NotOwnChain {
                content: SchemaContent::OtherVersions {
                    versions: within_build(vec![]),
                },
            }),
        ),
        (
            bookkeeping(&[row(own - 1, &own_checksum)], rust),
            DatabaseState::Unsupported(SchemaRefusal::NotOwnChain {
                content: SchemaContent::OtherVersions {
                    versions: within_build(vec![own - 1]),
                },
            }),
        ),
        (
            bookkeeping(&[row(own, &altered)], rust),
            DatabaseState::Unsupported(SchemaRefusal::MigrationEdited {
                version: own,
                stored_checksum: altered.clone(),
                own_checksum: own_checksum.clone(),
            }),
        ),
        (
            bookkeeping(&[row(own, &own_checksum)], RecordedFamily::NotRecorded),
            DatabaseState::Unsupported(SchemaRefusal::NotOwnChain {
                content: SchemaContent::NoClientFamily,
            }),
        ),
        (
            bookkeeping(&[row(own, &own_checksum)], rust),
            DatabaseState::Current {
                family: ClientFamily::Rust,
            },
        ),
        (
            bookkeeping(
                &[
                    row(own, &own_checksum),
                    row_with_minimum(own + 1, &altered, own + 1),
                ],
                rust,
            ),
            DatabaseState::Unsupported(SchemaRefusal::SchemaNewer {
                stored: own + 1,
                own,
                minimum: own + 1,
            }),
        ),
        (
            bookkeeping(
                &[
                    row(own, &own_checksum),
                    row_with_minimum(own + 1, &altered, own),
                ],
                rust,
            ),
            DatabaseState::CompatibleNewer {
                family: ClientFamily::Rust,
            },
        ),
    ];
    let shipped = chain_of_the_baseline_alone();
    for (stored, state) in cases {
        let text = format!("{stored:?}");
        assert_eq!(classify_bookkeeping(stored, &shipped), state, "{text}");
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

/// The schema that the install creates and binds is [`PERENNIAL_SCHEMA`],
/// then `pg_temp`.
#[test]
fn the_install_creates_and_binds_the_perennial_schema() {
    assert_eq!(PERENNIAL_SCHEMA, "perennial");
    assert_eq!(
        CREATE_PERENNIAL_SCHEMA.sql(),
        format!("CREATE SCHEMA {PERENNIAL_SCHEMA}")
    );
    assert_eq!(install_search_path(), "perennial, pg_temp");
}

/// A schema that is not this build's chain maps to
/// `DATABASE_SCHEMA_NOT_OWN_CHAIN`, a newer chain to
/// `DATABASE_SCHEMA_NEWER_THAN_CLIENT`, a version of another checksum to
/// `DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT`, and another client family
/// to `DATABASE_OF_OTHER_CLIENT_FAMILY`; a chain with no family row is not
/// this build's chain.
#[test]
fn each_refusal_of_the_target_rule_has_its_deploy_code() {
    use perennial_core_model::catalog::DeployCode;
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
                    versions: within_build(vec![own - 1]),
                },
            }),
            Some(DeployCode::DatabaseSchemaNotOwnChain),
        ),
        (
            SchemaInstallError::Refused(SchemaRefusal::SchemaNewer {
                stored: own + 1,
                own,
                minimum: own + 1,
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
        (
            SchemaInstallError::Refused(SchemaRefusal::ServerVersionUnsupported {
                found: 150_000,
                minimum: 160_000,
            }),
            Some(DeployCode::DatabaseServerVersionUnsupported),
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
async fn fresh_default_install_creates_baseline_and_bookkeeping() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());

    let ran = install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("fresh default install succeeds");
    assert_eq!(ran, InstallRan::Migrations);

    // Migration ledger row: each migration is one transaction, so the ledger
    // records no run outcome.
    let row = database
        .client()
        .query_one(
            "SELECT version, checksum, execution_time FROM perennial.perennial_migrations \
             WHERE version = $1",
            &[&BASELINE_MIGRATION_VERSION],
        )
        .await
        .expect("read perennial_migrations");
    assert_eq!(row.get::<_, i64>(0), BASELINE_MIGRATION_VERSION);
    assert_eq!(
        row.get::<_, Vec<u8>>(1),
        baseline_checksum(BaselineForm::RowRules)
    );
    assert!(row.get::<_, i64>(2) >= 0);
    let ledger_columns: Vec<String> = database
        .client()
        .query(
            "SELECT column_name::text FROM information_schema.columns \
             WHERE table_schema = 'perennial' AND table_name = 'perennial_migrations' \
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
            "execution_time",
            "min_compatible_version"
        ]
    );

    // Client family row.
    let family: String = database
        .client()
        .query_one("SELECT family FROM perennial.perennial_client_family", &[])
        .await
        .expect("read perennial_client_family")
        .get(0);
    assert_eq!(family, "RUST");

    // Installation id row (v4 UUID).
    let installation_id: Uuid = database
        .client()
        .query_one(
            "SELECT installation_id FROM perennial.perennial_installation",
            &[],
        )
        .await
        .expect("read perennial_installation")
        .get(0);
    assert_eq!(installation_id.get_version_num(), 4);

    // The bookkeeping is the chain, the family and the installation id only.
    let bookkeeping: Vec<String> = database
        .client()
        .query(
            "SELECT c.relname::text FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'perennial' AND c.relkind = 'r' \
               AND c.relname IN ('perennial_migrations', 'perennial_client_family', \
                   'perennial_installation', 'perennial_schema_version', 'perennial_release_line') \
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
            "perennial_client_family",
            "perennial_installation",
            "perennial_migrations"
        ]
    );

    // The row rules are applied: a table has one CHECK, which calls its row rule function.
    assert_eq!(
        checks_of_task_names(database.client()).await,
        ["perennial_task_names_row_rules"]
    );
    assert_eq!(
        row_rule_calls(database.client()).await.len(),
        ROW_RULE_FUNCTIONS
    );

    pool.close();
    database.drop().await;
}

/// The names of the CHECKs of `perennial.perennial_task_names`, in name order.
async fn checks_of_task_names(client: &tokio_postgres::Client) -> Vec<String> {
    client
        .query(
            "SELECT c.conname::text FROM pg_constraint c \
             WHERE c.conrelid = 'perennial.perennial_task_names'::regclass AND c.contype = 'c' \
             ORDER BY 1",
            &[],
        )
        .await
        .expect("read the CHECKs of perennial_task_names")
        .iter()
        .map(|check| check.get(0))
        .collect()
}

#[tokio::test]
async fn fresh_readable_install_omits_the_row_rules_and_differs_from_the_default_checksum() {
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
            "SELECT checksum FROM perennial.perennial_migrations WHERE version = $1",
            &[&BASELINE_MIGRATION_VERSION],
        )
        .await
        .expect("read stored checksum")
        .get(0);
    assert_eq!(checksum, baseline_checksum(BaselineForm::Readable));

    // The readable form keeps the CHECKs of the schema file and has no row rule function.
    assert!(
        checks_of_task_names(database.client())
            .await
            .contains(&"perennial_task_names_mode_known".to_owned()),
        "the readable install must keep the CHECKs of 0001_schema.sql"
    );
    assert!(row_rule_calls(database.client()).await.is_empty());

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

    // The default install against a readable-installed DB refuses with MigrationEdited.
    let refused = install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect_err("the default install against a readable DB must refuse the checksum mismatch");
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
                "SELECT (SELECT installed_on FROM perennial.perennial_migrations WHERE version = $1),
                        (SELECT installation_id FROM perennial.perennial_installation)",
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
                "SELECT (SELECT installed_on FROM perennial.perennial_migrations WHERE version = $1),
                        (SELECT installation_id FROM perennial.perennial_installation)",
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
            "UPDATE perennial.perennial_migrations SET checksum = $1 WHERE version = $2",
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
            assert_eq!(own_checksum, baseline_checksum(BaselineForm::RowRules));
        }
        other => panic!("expected MigrationEdited refusal, got {other:?}"),
    }

    let still_mutated: Vec<u8> = database
        .client()
        .query_one(
            "SELECT checksum FROM perennial.perennial_migrations WHERE version = $1",
            &[&BASELINE_MIGRATION_VERSION],
        )
        .await
        .expect("read stored checksum")
        .get(0);
    assert_eq!(still_mutated, mutated);

    pool.close();
    database.drop().await;
}

/// A planted PostgreSQL 15 server version is refused before any install
/// statement, and the install writes nothing.
#[tokio::test]
async fn a_planted_server_version_below_16_is_refused_with_server_version_unsupported_and_writes_nothing(
) {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());
    let error = install_schema_with_planted_server_version_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
        150_000,
    )
    .await
    .expect_err("PostgreSQL 15 must be refused");
    let SchemaInstallError::Refused(refusal) = &error else {
        panic!("expected Refused, got {error:?}");
    };
    assert_eq!(
        refusal,
        &SchemaRefusal::ServerVersionUnsupported {
            found: 150_000,
            minimum: 160_000,
        }
    );
    assert_eq!(
        refusal.deploy_code(),
        perennial_core_model::catalog::DeployCode::DatabaseServerVersionUnsupported
    );
    assert!(!error.is_retryable());
    let contents = perennial_schema_contents(&database).await;
    assert!(
        contents.0.is_empty(),
        "the install wrote relations: {contents:?}"
    );
    assert!(
        contents.1.is_empty(),
        "the install wrote ledger rows: {contents:?}"
    );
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
    let newer = expected_schema_version() + 1;
    database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES ($1, 'a later version', now(), '\\x00'::bytea, 0, $1)",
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
            SchemaInstallError::Refused(SchemaRefusal::SchemaNewer { stored, own, minimum })
                if stored == newer && own == expected_schema_version() && minimum == newer
        ),
        "expected SchemaNewer, got {error:?}"
    );
    assert!(!error.is_retryable());
    let rows: i64 = database
        .client()
        .query_one("SELECT count(*) FROM perennial.perennial_migrations", &[])
        .await
        .expect("read the bookkeeping")
        .get(0);
    assert_eq!(rows, newer);

    pool.close();
    database.drop().await;
}

/// The relations of the schema `perennial` with the rows of its ledger (none
/// when it has no ledger table), for a check that an install wrote nothing.
async fn perennial_schema_contents(database: &TestDatabase) -> (Vec<String>, Vec<i64>) {
    let relations: Vec<String> = database
        .client()
        .query(
            "SELECT c.relname::text FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'perennial' ORDER BY 1",
            &[],
        )
        .await
        .expect("read the relations of the schema perennial")
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    let ledger: Vec<i64> = match relations.iter().any(|name| name == MIGRATIONS_TABLE) {
        true => database
            .client()
            .query(
                "SELECT version FROM perennial.perennial_migrations ORDER BY version",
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

/// A schema `perennial` that holds no `perennial_migrations` table (here an
/// object of a baseline name, made outside Perennial) is not this build's
/// chain: the install is refused as `DATABASE_SCHEMA_NOT_OWN_CHAIN`, not
/// retryable, and writes nothing.
#[tokio::test]
async fn a_schema_perennial_with_no_chain_table_is_refused_as_not_own_chain_and_nothing_is_written()
{
    let database = TestDatabase::create_empty().await;
    database
        .client()
        .batch_execute(
            "CREATE SCHEMA perennial; \
             CREATE TABLE perennial.perennial_client_family (only_row boolean)",
        )
        .await
        .expect("create a schema perennial of another origin");
    let before = perennial_schema_contents(&database).await;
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
            perennial_core_model::catalog::DeployCode::DatabaseSchemaNotOwnChain
        ))
    );
    assert_eq!(perennial_schema_contents(&database).await, before);

    pool.close();
    database.drop().await;
}

/// A schema `perennial` whose ledger holds no version of this build's chain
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
        .execute("DELETE FROM perennial.perennial_migrations", &[])
        .await
        .expect("empty the ledger");
    let before = perennial_schema_contents(&database).await;

    let error = refused_install(&pool).await;

    assert!(
        matches!(
            &error,
            SchemaInstallError::Refused(SchemaRefusal::NotOwnChain {
                content: SchemaContent::OtherVersions { versions }
            }) if *versions == within_build(vec![])
        ),
        "expected NotOwnChain with no version, got {error:?}"
    );
    assert_eq!(perennial_schema_contents(&database).await, before);

    pool.close();
    database.drop().await;
}

/// The oid of the schema `perennial` and the count of its relations,
/// functions and types; `None` when the schema does not exist.
async fn perennial_schema_objects(database: &TestDatabase) -> Option<(u32, i64)> {
    database
        .client()
        .query_opt(
            "SELECT n.oid, \
                    (SELECT count(*) FROM pg_class c WHERE c.relnamespace = n.oid) \
                  + (SELECT count(*) FROM pg_proc p WHERE p.pronamespace = n.oid) \
                  + (SELECT count(*) FROM pg_type t WHERE t.typnamespace = n.oid) \
             FROM pg_namespace n WHERE n.nspname = 'perennial'",
            &[],
        )
        .await
        .expect("read the schema perennial")
        .map(|row| (row.get(0), row.get(1)))
}

/// An empty schema `perennial` (no relation, function, type or sequence),
/// created before the install as a DBA would create it, is a new target:
/// the install runs in it with no `CREATE SCHEMA` (the schema keeps its
/// oid), applies the chain, and a second install finds the chain.
#[tokio::test]
async fn an_empty_schema_perennial_created_before_the_install_is_installed_into_as_it_is() {
    let database = TestDatabase::create_empty().await;
    database
        .client()
        .batch_execute("CREATE SCHEMA perennial")
        .await
        .expect("create the empty schema");
    let Some((created_oid, 0)) = perennial_schema_objects(&database).await else {
        panic!("the schema perennial is created empty");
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
    let (installed_oid, objects) = perennial_schema_objects(&database)
        .await
        .expect("the schema perennial stays");
    assert_eq!(installed_oid, created_oid, "the install created no schema");
    assert!(objects > 0);
    let (_relations, ledger) = perennial_schema_contents(&database).await;
    assert_eq!(ledger, [BASELINE_MIGRATION_VERSION, 2]);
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

/// A schema `perennial` that holds one object of another origin, of each
/// kind that the emptiness rule names (a table, a sequence, a function, a
/// type), is not empty and holds no chain: the install is refused as
/// `DATABASE_SCHEMA_NOT_OWN_CHAIN`, and writes nothing.
#[tokio::test]
async fn a_schema_perennial_with_one_foreign_object_of_any_kind_is_refused_as_not_own_chain() {
    let foreign_objects = [
        "CREATE TABLE perennial.foreign_rows (id integer)",
        "CREATE SEQUENCE perennial.foreign_numbers",
        "CREATE FUNCTION perennial.foreign_answer() RETURNS integer LANGUAGE sql AS 'SELECT 1'",
        "CREATE TYPE perennial.foreign_kind AS ENUM ('one')",
    ];
    for foreign in foreign_objects {
        let database = TestDatabase::create_empty().await;
        database
            .client()
            .batch_execute(&format!("CREATE SCHEMA perennial; {foreign}"))
            .await
            .expect("create a schema perennial with one foreign object");
        let before = perennial_schema_objects(&database).await;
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
                perennial_core_model::catalog::DeployCode::DatabaseSchemaNotOwnChain
            )),
            "{foreign}"
        );
        assert_eq!(
            perennial_schema_objects(&database).await,
            before,
            "{foreign}"
        );
        pool.close();
        database.drop().await;
    }
}

/// An object of a baseline name in another schema (`public`) is not a
/// Perennial object: the install runs, and the object stays as it was.
#[tokio::test]
async fn an_object_of_a_baseline_name_outside_the_schema_does_not_stop_the_install() {
    let database = TestDatabase::create_empty().await;
    database
        .client()
        .batch_execute("CREATE TABLE public.perennial_client_family (only_row boolean)")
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
             WHERE table_schema = 'public' AND table_name = 'perennial_client_family'",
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
            .query_one("SELECT family FROM perennial.perennial_client_family", &[])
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
            "SELECT perennial.perennial_now(), perennial.perennial_clock_timestamp()",
            &[],
        )
        .await
        .expect("call Perennial clock wrappers");
    let now_ts: DateTime<Utc> = row.get(0);
    let clock_ts: DateTime<Utc> = row.get(1);
    assert!(clock_ts >= now_ts - chrono::TimeDelta::seconds(5));

    let plan_lines: Vec<String> = database
        .client()
        .query(
            "EXPLAIN (VERBOSE, COSTS OFF) SELECT perennial.perennial_now(), perennial.perennial_clock_timestamp()",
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
        "perennial_now() must inline to now() in planner: {plan}"
    );
    assert!(
        plan.contains("clock_timestamp()"),
        "perennial_clock_timestamp() must inline to clock_timestamp() in planner: {plan}"
    );
    assert!(
        !plan.contains("perennial_now") && !plan.contains("perennial_clock_timestamp"),
        "planner output must not retain wrapper function calls: {plan}"
    );

    pool.close();
    database.drop().await;
}

/// The functions that name the schema in their bodies instead of binding
/// their search path: the planner inlines them, or a statement calls them
/// once per row.
const QUALIFIED_BODY_FUNCTIONS: &[&str] = &[
    "perennial_clock_timestamp",
    "perennial_crash_limit_event_data",
    "perennial_feed_event",
    "perennial_feed_workflow_event_data",
    "perennial_now",
    "perennial_owe_notice",
    "perennial_owe_permit_notice",
    "perennial_run_limit_lock_key",
    "perennial_task_fact_leaf_name",
    "perennial_uuid_time",
    "perennial_workflow_fact_leaf_name",
    "perennial_workflow_run_lock_key",
];

/// The search path setting of a bound function.
const BOUND_SEARCH_PATH: &str = "search_path=perennial, pg_temp";

/// The row rule functions of `0002_row_rules.sql`, one for each table of
/// `0001_schema.sql` that has a CHECK.
const ROW_RULE_FUNCTIONS: usize = 58;

/// Whether `name` is a row rule function: a statement calls it once per
/// written row, and its body names no object of the schema, so it binds no
/// search path.
fn is_row_rule_function(name: &str) -> bool {
    name.ends_with("_row_rules")
}

/// One call of each row rule function of the schema `perennial` with NULL in
/// every argument, which plans the test of all rules of the function.
async fn row_rule_calls(client: &tokio_postgres::Client) -> Vec<String> {
    client
        .query(
            "SELECT format('SELECT perennial.%I(%s)', p.proname, \
                        (SELECT string_agg(format('NULL::%s', format_type(t.type_oid, NULL)), ', ' \
                                           ORDER BY t.place) \
                         FROM unnest(p.proargtypes::oid[]) WITH ORDINALITY AS t(type_oid, place))) \
             FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace \
             WHERE n.nspname = 'perennial' AND p.proname LIKE '%\\_row\\_rules' ORDER BY p.proname",
            &[],
        )
        .await
        .expect("read the row rule functions of the schema")
        .iter()
        .map(|call| call.get(0))
        .collect()
}

/// The name of each function that the contract snapshot lists, sorted. A function with two
/// signatures is in the list twice. Pure.
fn functions_of_the_contract() -> Vec<String> {
    let snapshot = include_str!("../../../contract/contract.snapshot");
    let mut names: Vec<String> = snapshot
        .lines()
        .filter_map(|line| line.strip_prefix("function ")?.split_once('('))
        .map(|(name, _signature)| name.to_owned())
        .collect();
    names.sort_unstable();
    names
}

/// Every object of the install is in the schema `perennial` and none is in
/// `public`; each function binds its search path, except the functions of
/// [`QUALIFIED_BODY_FUNCTIONS`] and the row rule functions; and those
/// bodies, with a bound function, run on a session whose search path is
/// empty. The functions of the install are the ones that the contract snapshot lists.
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
                     WHERE n.nspname <> 'perennial' AND c.relname LIKE 'perennial\\_%') \
                  + (SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace \
                     WHERE n.nspname <> 'perennial' AND p.proname LIKE 'perennial\\_%')",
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
             WHERE n.nspname = 'perennial' ORDER BY 1",
            &[],
        )
        .await
        .expect("read the functions of the schema");
    let mut names: Vec<String> = functions.iter().map(|row| row.get(0)).collect();
    names.sort_unstable();
    assert_eq!(names, functions_of_the_contract());
    for function in &functions {
        let name: String = function.get(0);
        let config: Vec<String> = function.get(1);
        let unbound =
            QUALIFIED_BODY_FUNCTIONS.contains(&name.as_str()) || is_row_rule_function(&name);
        let expected: Vec<String> = match unbound {
            true => Vec::new(),
            false => vec![BOUND_SEARCH_PATH.to_owned()],
        };
        let expected: Vec<String> = match name.as_str() {
            "perennial_begin_wake_up"
            | "perennial_count_refused_wake_up"
            | "perennial_give_back_unbegun_wake_up" => {
                [expected.as_slice(), &["lock_timeout=1s".to_owned()]].concat()
            }
            _ => expected,
        };
        assert_eq!(config, expected, "{name}");
    }

    client
        .batch_execute(
            "BEGIN; SET LOCAL search_path = ''; \
             SELECT perennial.perennial_owe_notice('perennial_schema_probe', 'payload'); \
             SELECT perennial.perennial_owe_permit_notice(1::smallint, 1::smallint), \
                    perennial.perennial_owe_permit_notice(2::smallint, NULL); \
             SELECT perennial.perennial_task_fact_leaf_name('perennial_task_runs', 1::smallint, gen_random_uuid()); \
             SELECT perennial.perennial_workflow_fact_leaf_name('perennial_workflow_runs', 1::smallint, gen_random_uuid()); \
             SELECT perennial.perennial_now(), perennial.perennial_clock_timestamp(), \
                    perennial.perennial_uuid_time(gen_random_uuid()), \
                    perennial.perennial_workflow_run_lock_key(gen_random_uuid()), \
                    perennial.perennial_run_limit_lock_key(1, gen_random_uuid()), \
                    perennial.perennial_crash_limit_detail(1::smallint, 3::smallint), \
                    perennial.perennial_crash_limit_event_data(1::smallint, 3::smallint), \
                    perennial.perennial_feed_event(1::smallint, NULL, NULL, NULL, NULL, NULL, now(), NULL, NULL), \
                    perennial.perennial_feed_workflow_event_data(NULL, NULL, NULL), \
                    perennial.perennial_id_range_admit(ARRAY[1]), perennial.perennial_id_range_admit_one(1), \
                    perennial.perennial_hold_leaf('perennial_task_runs'); \
             ROLLBACK;",
        )
        .await
        .expect("the functions run with an empty search path");

    let calls = row_rule_calls(client).await;
    assert_eq!(calls.len(), ROW_RULE_FUNCTIONS);
    for call in &calls {
        client
            .batch_execute("BEGIN; SET LOCAL search_path = ''")
            .await
            .expect("a transaction with an empty search path");
        let answer = client.batch_execute(call).await;
        client
            .batch_execute("ROLLBACK")
            .await
            .expect("end the transaction of the call");
        // The rules of some tables refuse a row of NULLs: that refusal shows
        // that the function ran its rules. A name that the empty search path
        // does not resolve gives another error.
        match answer {
            Ok(()) => {}
            Err(refused) => assert_eq!(
                refused.code(),
                Some(&tokio_postgres::error::SqlState::CHECK_VIOLATION),
                "{call}: {refused}"
            ),
        }
    }

    pool.close();
    database.drop().await;
}

/// `perennial_uuid_time` extracts the 48-bit UTC millisecond prefix for boundary
/// UUIDs (version 0), client UUIDv7 and engine UUIDv8 on every supported server.
/// PostgreSQL 18's `uuid_extract_timestamp` returns NULL for versions 0 and 8,
/// and PostgreSQL 16 and 17 do not have it.
#[tokio::test]
async fn uuid_time_extracts_the_millisecond_prefix_of_boundary_client_and_engine_ids() {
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
    let timestamp_ms = 1_700_000_000_000_i64;
    let expected = DateTime::from_timestamp_millis(timestamp_ms).expect("valid timestamp");
    let prefix = (timestamp_ms as u128) << 80;
    let boundary_v0 = Uuid::from_u128(prefix);
    let client_v7 = Uuid::from_u128(prefix | (0x7_u128 << 76) | (0b10_u128 << 62));
    let engine_v8 = Uuid::from_u128(prefix | (0x8_u128 << 76) | (0b10_u128 << 62));
    for (name, id) in [
        ("boundary_v0", boundary_v0),
        ("client_v7", client_v7),
        ("engine_v8", engine_v8),
    ] {
        let got: DateTime<Utc> = client
            .query_one("SELECT perennial.perennial_uuid_time($1)", &[&id])
            .await
            .expect("read the uuid time")
            .get(0);
        assert_eq!(got, expected, "{name}");
    }
    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn task_functions_install_on_both_forms() {
    const EXPECTED_FUNCTIONS: &[&str] = &[
        "perennial_arm_wake_up",
        "perennial_begin_wake_up",
        "perennial_count_failed_begin",
        "perennial_crash_limit_detail",
        "perennial_crash_limit_event_data",
        "perennial_database_failure_delay",
        "perennial_end_task_run",
        "perennial_end_task_run_batch",
        "perennial_end_workflow_run",
        "perennial_enter_workflow_ending",
        "perennial_failed_wake_ups_in_a_row",
        "perennial_hold_claim_of_attempt",
        "perennial_hold_claim_of_inline_step",
        "perennial_insert_version_move_refused_at_ending",
        "perennial_keep_wake_up_for_fresh_confirmation",
        "perennial_lease_expiry_pass",
        "perennial_next_wake_up_route",
        "perennial_next_wake_up_runs_no_code",
        "perennial_owed_permit_returns_of",
        "perennial_quarantine_workflow_run",
        "perennial_release_attempt",
        "perennial_release_attempt_to_isolated_route",
        "perennial_release_begun_attempt",
        "perennial_release_unreached_attempt",
        "perennial_release_unreached_wake_up",
        "perennial_release_wake_up",
        "perennial_renew_attempt_leases",
        "perennial_return_attempt_permits",
        "perennial_return_owed_permits",
        "perennial_return_permits",
        "perennial_return_permits_now",
        "perennial_return_permits_of_entries",
        "perennial_return_wake_up_permits",
        "perennial_run_limit_arrive_attempt_locked",
        "perennial_run_limit_arrive_locked",
        "perennial_run_limit_arrive_wake_up_locked",
        "perennial_run_limit_grow_key",
        "perennial_run_limit_move_place_locked",
        "perennial_run_limit_next_place",
        "perennial_run_limit_remove_waiter_locked",
        "perennial_run_limit_shrink_free",
        "perennial_steps_recorded_since",
        "perennial_task_fact_leaf_name",
        "perennial_wake_up_claim_expiry_pass",
        "perennial_workflow_fact_leaf_name",
    ];

    for form in [BaselineForm::RowRules, BaselineForm::Readable] {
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
                 WHERE n.nspname = 'perennial'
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

// ---------------------------------------------------------------------------
// The retry rule, the install lock and the failed install
// ---------------------------------------------------------------------------

/// Makes the DDL commands of `database` that `tag_filter` selects (every
/// command when it is empty) fail with `sqlstate` for the first `failing`
/// commands, through an event trigger. One sequence counts the commands, and one
/// the failures: `nextval` is not rolled back with the failed transaction.
async fn inject_ddl_failures(
    database: &TestDatabase,
    sqlstate: &str,
    failing: i64,
    tag_filter: &str,
) {
    database
        .client()
        .batch_execute(&format!(
            "CREATE SEQUENCE public.install_fault_probe; \
             CREATE SEQUENCE public.install_faults_raised; \
             CREATE FUNCTION public.install_fault_probe() RETURNS event_trigger \
             LANGUAGE plpgsql AS $$ \
             BEGIN \
                 IF nextval('public.install_fault_probe') <= {failing} THEN \
                     PERFORM nextval('public.install_faults_raised'); \
                     RAISE EXCEPTION 'injected fault' USING ERRCODE = '{sqlstate}'; \
                 END IF; \
             END $$; \
             CREATE EVENT TRIGGER install_fault_probe ON ddl_command_start {tag_filter} \
             EXECUTE FUNCTION public.install_fault_probe()"
        ))
        .await
        .expect("inject the DDL failures");
}

/// The DDL commands that the injected failures met.
async fn injected_commands_met(database: &TestDatabase) -> i64 {
    database
        .client()
        .query_one("SELECT last_value FROM public.install_fault_probe", &[])
        .await
        .expect("read the probe count")
        .get(0)
}

/// The injected failures that were raised.
async fn injected_failures_raised(database: &TestDatabase) -> i64 {
    database
        .client()
        .query_one(
            "SELECT CASE WHEN is_called THEN last_value ELSE 0 END \
             FROM public.install_faults_raised",
            &[],
        )
        .await
        .expect("read the count of the raised failures")
        .get(0)
}

async fn install_fleet(pool: &CorePool) -> Result<InstallRan, SchemaInstallError> {
    install_schema_on(
        pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
}

/// A deadlock runs the whole install again: the first two runs meet one, the
/// third installs.
#[tokio::test]
async fn a_deadlock_runs_the_install_again() {
    let database = TestDatabase::create_empty().await;
    inject_ddl_failures(&database, "40P01", 2, "").await;
    let pool = core_pool_for_test_url(database.url());

    let ran = install_fleet(&pool).await.expect("the third run installs");

    assert_eq!(ran, InstallRan::Migrations);
    assert_eq!(
        injected_failures_raised(&database).await,
        2,
        "two runs met the fault, and the third ran the baseline"
    );
    pool.close();
    database.drop().await;
}

/// A deadlock on every run ends after [`INSTALL_MAX_ATTEMPTS`] runs with the
/// deadlock, and nothing is installed.
#[tokio::test]
async fn a_deadlock_on_every_run_stops_after_the_last_attempt() {
    let database = TestDatabase::create_empty().await;
    inject_ddl_failures(&database, "40P01", i64::MAX, "").await;
    let pool = core_pool_for_test_url(database.url());

    let failed = install_fleet(&pool).await;

    match failed {
        Err(error @ SchemaInstallError::InMigration { .. }) => {
            assert!(error.is_deadlock(), "{error:?}");
        }
        other => panic!("expected the deadlock, got {other:?}"),
    }
    assert_eq!(
        injected_commands_met(&database).await,
        i64::from(INSTALL_MAX_ATTEMPTS)
    );
    let installed: bool = database
        .client()
        .query_one(
            "SELECT to_regclass('perennial.perennial_migrations') IS NOT NULL",
            &[],
        )
        .await
        .expect("read the catalog")
        .get(0);
    assert!(!installed);
    pool.close();
    database.drop().await;
}

/// A failure that is no deadlock ends the install at once: one run only.
#[tokio::test]
async fn a_failure_that_is_no_deadlock_does_not_run_the_install_again() {
    for sqlstate in ["40001", "42P07", "XX999"] {
        let database = TestDatabase::create_empty().await;
        inject_ddl_failures(&database, sqlstate, i64::MAX, "").await;
        let pool = core_pool_for_test_url(database.url());

        let failed = install_fleet(&pool).await;

        assert!(
            matches!(&failed, Err(error @ SchemaInstallError::InMigration { .. }) if !error.is_deadlock()),
            "{sqlstate}: {failed:?}"
        );
        assert_eq!(injected_commands_met(&database).await, 1, "{sqlstate}");
        pool.close();
        database.drop().await;
    }
}

/// Only a deadlock (`40P01`) qualifies for a second run, whichever way the
/// statement of the install was refused; a statement that was not sent, a
/// lost lock and a refusal of the database do not.
#[tokio::test]
async fn only_a_deadlock_runs_the_install_again() {
    use perennial_core_db::db::{CheckoutFailure, NotSentCause, PoolRole, RefusalCause};

    let refusal = |code: &'static str| async move {
        StatementFailure::StatementRefused {
            statement: "install_statement",
            cause: RefusalCause::Server(Box::new(
                perennial_core_db::db_test_support::errors::raised_server_error(
                    code,
                    "test refusal",
                )
                .await,
            )),
        }
    };
    for (code, expected) in [
        ("40P01", true),
        ("40001", false),
        ("55P03", false),
        ("42P07", false),
    ] {
        assert_eq!(
            SchemaInstallError::Statement(refusal(code).await).is_deadlock(),
            expected,
            "{code} outside the migration"
        );
        assert_eq!(
            SchemaInstallError::InMigration {
                version: 1,
                failure: refusal(code).await
            }
            .is_deadlock(),
            expected,
            "{code} in the migration"
        );
    }
    let not_sent = StatementFailure::NotSent {
        statement: "install_statement",
        cause: NotSentCause::Checkout(CheckoutFailure::PoolClosed {
            role: PoolRole::Main,
        }),
    };
    assert!(!SchemaInstallError::Statement(not_sent).is_deadlock());
    assert!(!SchemaInstallError::Lock(InstallLockFailure::OwnershipLost).is_deadlock());
    assert!(!SchemaInstallError::Refused(SchemaRefusal::SchemaNewer {
        stored: 2,
        own: 1,
        minimum: 2,
    })
    .is_deadlock());
}

/// The pause between two runs of an install after a deadlock is at least 50
/// ms and at most 50 ms plus 200 ms doubled for each earlier attempt.
#[test]
fn a_deadlock_pause_stays_within_its_bounds() {
    for attempt in 1..INSTALL_MAX_ATTEMPTS {
        let longest = Duration::from_millis(50 + 200 * (1_u64 << (attempt - 1)));
        for _ in 0..64 {
            let pause = retry_backoff(attempt);
            assert!(
                pause >= Duration::from_millis(50) && pause <= longest,
                "attempt {attempt}: {pause:?}"
            );
        }
    }
}

/// A statement of the baseline fails: its transaction rolls back with the
/// schema, the bookkeeping row and the family row, and the install lock is
/// released.
#[tokio::test]
async fn a_failed_migration_rolls_back_and_releases_the_lock() {
    let database = TestDatabase::create_empty().await;
    inject_ddl_failures(
        &database,
        "XX999",
        i64::MAX,
        "WHEN TAG IN ('CREATE FUNCTION')",
    )
    .await;
    let pool = core_pool_for_test_url(database.url());

    let failed = install_fleet(&pool).await;

    assert!(
        matches!(failed, Err(SchemaInstallError::InMigration { .. })),
        "{failed:?}"
    );
    let (schema_left, bookkeeping_left): (bool, bool) = {
        let row = database
            .client()
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'perennial'), \
                        to_regclass('perennial.perennial_migrations') IS NOT NULL",
                &[],
            )
            .await
            .expect("read the catalog");
        (row.get(0), row.get(1))
    };
    assert!(
        !schema_left,
        "the schema of the failed install is rolled back"
    );
    assert!(!bookkeeping_left);
    let lock_is_free: bool = database
        .connect()
        .await
        .query_one(
            "SELECT pg_try_advisory_lock($1)",
            &[&InstallLockPlan::fleet().key],
        )
        .await
        .expect("try the install lock from another session")
        .get(0);
    assert!(lock_is_free, "the failed install released its lock");
    pool.close();
    database.drop().await;
}

fn random_lock_plan() -> InstallLockPlan {
    InstallLockPlan {
        key: rand::rng().random_range(1..i64::MAX),
        wait: Duration::from_secs(60),
    }
}

/// A release that frees no lock is reported as lost ownership.
#[tokio::test]
async fn a_release_that_frees_no_lock_is_ownership_lost() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());
    let deadline = pool.caller_work_deadline();
    let connection = pool
        .checkout_before(perennial_core_db::db::CheckoutClass::Batch, deadline)
        .await
        .expect("check out a connection");
    let session = LockSession {
        attempt: LockAttempt {
            connection,
            hold: LockHold::MayHold,
        },
        held: InstallLockHeld::not_held_for_test(pool.caller_work_bound()),
    };

    let released = session
        .release(random_lock_plan().key, StatementLog::Off)
        .await;

    assert!(
        matches!(
            released,
            Err(SchemaInstallError::Lock(InstallLockFailure::OwnershipLost))
        ),
        "{released:?}"
    );
    pool.close();
    database.drop().await;
}

/// A lock session dropped while it may hold the lock (an install whose
/// caller left) discards its connection. The server ends that session and
/// its lock, so another session takes the lock.
#[tokio::test]
async fn a_dropped_lock_session_frees_the_lock_with_its_session() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());
    let lock = random_lock_plan();
    let session = LockSession::acquire(&pool, lock, StatementLog::Off)
        .await
        .expect("a free lock is taken");
    let observer = database.connect().await;
    let taken_by_another_session = || async {
        observer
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
    pool.close();
    drop(observer);
    database.drop().await;
}

/// The longest an index build of the next test may take.
const INDEX_BUILD_STATEMENT_TIMEOUT: &str = "10s";
/// Polls of the wait for the installer's first lock try.
const LOCK_TRY_POLLS: u32 = 200;
const LOCK_TRY_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Whether a backend other than `observer` and `holder_pid` ran the lock try
/// of the install ([`TRY_INSTALL_LOCK`]) within [`LOCK_TRY_POLLS`] polls.
async fn wait_for_a_lock_try(observer: &tokio_postgres::Client, holder_pid: i32) -> bool {
    for _ in 0..LOCK_TRY_POLLS {
        let seen: bool = observer
            .query_one(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE datname = current_database() \
                       AND pid NOT IN (pg_backend_pid(), $1) \
                       AND query LIKE '%' || $2 || '%')",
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

/// An installer that waits for the install lock holds no snapshot while it
/// waits: it tries the lock in one statement every [`INSTALL_LOCK_POLL`] and
/// holds no transaction between the tries. An index build that waits for
/// every older snapshot (`CREATE INDEX CONCURRENTLY`) ends within its
/// statement timeout while the installer waits, and the installer installs
/// once the lock is released.
#[tokio::test]
async fn an_installer_that_waits_for_the_lock_does_not_block_a_concurrent_index_build() {
    let database = TestDatabase::create_empty().await;
    let lock = random_lock_plan();
    let holder = database.connect().await;
    let holder_locked: bool = holder
        .query_one("SELECT pg_try_advisory_lock($1)", &[&lock.key])
        .await
        .expect("take the lock")
        .get(0);
    assert!(holder_locked);
    let holder_pid: i32 = holder
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("read the pid of the lock holder")
        .get(0);
    database
        .client()
        .batch_execute("CREATE TABLE public.lock_wait_probe (name text)")
        .await
        .expect("create the probe table");
    let builder = database.connect().await;
    builder
        .batch_execute(&format!(
            "SET statement_timeout = '{INDEX_BUILD_STATEMENT_TIMEOUT}'"
        ))
        .await
        .expect("bound the index build");
    let pool = core_pool_for_test_url(database.url());
    let build_during_the_wait = async {
        assert!(
            wait_for_a_lock_try(database.client(), holder_pid).await,
            "the installer tries the lock"
        );
        builder
            .batch_execute(
                "CREATE INDEX CONCURRENTLY lock_wait_probe_name ON public.lock_wait_probe (name)",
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
        install_schema_on(&pool, ClientFamily::Rust, lock, StatementLog::Off),
        build_during_the_wait
    );

    assert_eq!(
        installed.expect("the installer installs after the release"),
        InstallRan::Migrations
    );
    pool.close();
    drop(builder);
    drop(holder);
    database.drop().await;
}

// ---------------------------------------------------------------------------
// What the refusals say, what the baseline holds
// ---------------------------------------------------------------------------

/// Each refusal names what the database holds: the versions it holds, the
/// version this build ships, the family it misses, or the checksums.
#[test]
fn each_refusal_names_what_the_database_holds() {
    let cases = [
        (
            SchemaRefusal::SchemaNewer {
                stored: 7,
                own: 1,
                minimum: 5,
            },
            "database schema version 7 is newer than this build supports (1); the database \
             serves builds of schema version 5 and newer"
                .to_owned(),
        ),
        (
            SchemaRefusal::LiveWorkersBelowMinimum {
                stored: 1,
                build: 2,
                version: 2,
                minimum: 2,
                workers: LiveWorkersBelow {
                    total: 3,
                    named: vec![LiveWorkerBelow {
                        worker_id: 4,
                        hostname: "alpha".to_owned(),
                        pid: 77,
                        schema_version: 1,
                    }],
                },
            },
            "schema migration 2 needs schema version 2 or newer, and 3 live worker(s) run an \
             older schema version: worker 4 on alpha (pid 77, schema version 1); and more"
                .to_owned(),
        ),
        (
            SchemaRefusal::NotOwnChain {
                content: SchemaContent::NoChainTable,
            },
            "it holds no perennial_migrations table".to_owned(),
        ),
        (
            SchemaRefusal::NotOwnChain {
                content: SchemaContent::OtherVersions {
                    versions: StoredVersions {
                        lowest: vec![1, 2],
                        above_build: NewestAboveBuild::Version(5),
                    },
                },
            },
            "perennial_migrations holds the lowest versions 1, 2 and the newest version 5; this \
             build ships 1"
                .to_owned(),
        ),
        (
            SchemaRefusal::NotOwnChain {
                content: SchemaContent::OtherVersions {
                    versions: within_build(Vec::new()),
                },
            },
            "perennial_migrations holds no version; this build ships 1".to_owned(),
        ),
        (
            SchemaRefusal::NotOwnChain {
                content: SchemaContent::NoClientFamily,
            },
            "it records no client family (no perennial_client_family row)".to_owned(),
        ),
        (
            SchemaRefusal::MigrationEdited {
                version: 1,
                stored_checksum: vec![0, 255],
                own_checksum: vec![1],
            },
            "stored checksum 00ff, this build 01".to_owned(),
        ),
    ];
    for (refusal, expected) in cases {
        let text = refusal.to_string();
        assert!(text.contains(&expected), "{text:?} lacks {expected:?}");
    }
}

/// The families that the chain admits are the families of
/// [`ClientFamily`]: the installed CHECK of `perennial_client_family` names
/// each of them and no other.
#[tokio::test]
async fn the_admitted_families_of_the_chain_are_the_family_check() {
    fn every_family() -> [ClientFamily; 3] {
        let all = [
            ClientFamily::Python,
            ClientFamily::Rust,
            ClientFamily::TypeScript,
        ];
        for family in all {
            match family {
                ClientFamily::Python | ClientFamily::Rust | ClientFamily::TypeScript => {}
            }
        }
        all
    }
    let database = crate::test_support::installed_database().await;

    let definition: String = database
        .client()
        .query_one(
            "SELECT pg_get_constraintdef(c.oid) FROM pg_constraint c \
             JOIN pg_namespace n ON n.oid = c.connamespace \
             WHERE n.nspname = 'perennial' AND c.conname = 'perennial_client_family_family_known'",
            &[],
        )
        .await
        .expect("read the family CHECK")
        .get(0);

    for family in every_family() {
        assert!(
            definition.contains(&format!("'{}'", family.as_str())),
            "{family:?} missing from {definition}"
        );
    }
    assert_eq!(
        definition.matches('\'').count(),
        2 * every_family().len(),
        "{definition} names a family that ClientFamily does not"
    );
    database.drop().await;
}

/// The baseline text names no schema that the install does not set and
/// holds no transaction control. The install runs the text inside its own
/// transaction with the bookkeeping row, so a COMMIT in the text would
/// split the two; it names its objects with no schema, so a qualifier on a
/// table, index or function would put the object elsewhere.
#[test]
fn the_baseline_text_names_no_schema_on_its_objects_and_holds_no_transaction_control() {
    for (name, text) in BASELINE_SQL_FILE_TEXTS {
        assert!(!text.contains("public."), "{name} names the public schema");
        for line in text.lines() {
            let statement = line.trim().to_uppercase();
            assert!(
                !["BEGIN;", "COMMIT;", "ROLLBACK;", "START TRANSACTION;"]
                    .contains(&statement.as_str()),
                "{name} holds transaction control: {line}"
            );
            for creation in [
                "CREATE TABLE",
                "CREATE INDEX",
                "CREATE UNIQUE INDEX",
                "CREATE FUNCTION",
            ] {
                assert!(
                    !statement.starts_with(&format!("{creation} PERENNIAL.")),
                    "{name} qualifies the object it creates: {line}"
                );
            }
        }
    }
}

/// No partitioned table of the schema, and no class tree under it, has a
/// DEFAULT partition: a row of a retention class or a position with no
/// leaf is refused, and never lands in a catch-all. The check reads the
/// trees after the coverage pass has built the leaves of the fixture.
#[tokio::test]
async fn no_partitioned_tree_of_the_schema_has_a_default_partition() {
    let fx = crate::test_support::task_send_fixture::TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;

    let rows = client
        .query(
            "SELECT c.relname::text, p.partdefid <> 0 \
             FROM pg_partitioned_table p \
             JOIN pg_class c ON c.oid = p.partrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'perennial' ORDER BY 1",
            &[],
        )
        .await
        .expect("read the partitioned tables");

    let trees: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
    assert!(
        trees.len() >= 14,
        "the fact trees and their class trees are partitioned: {trees:?}"
    );
    let with_default: Vec<&str> = rows
        .iter()
        .filter(|row| row.get::<_, bool>(1))
        .map(|row| row.get::<_, &str>(0))
        .collect();
    assert!(
        with_default.is_empty(),
        "default partitions on {with_default:?}"
    );
}
