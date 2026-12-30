//! The tests of `broker::migrations` that use the layer operations.

use crate::client_calls::refusal_of::stored_code::{stored_code_in_test, StoredRefusalCode};
use perennial_core_db::db::CorePool;
use perennial_core_model::core::call_name::CallName;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::migrations::stored_chain::StoredMigration;
use perennial_core_store::broker::migrations::tests::{
    perennial_schema_contents, perennial_schema_objects,
};
use perennial_core_store::broker::migrations::{
    install_schema_on, InstallLockPlan, NewestAboveBuild, SchemaContent, SchemaInstallError,
    SchemaRefusal, StoredVersions, BASELINE_MIGRATION_VERSION,
};
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::test_support::TestDatabase;
use rand::RngExt;
use sha2::Digest;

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
                    versions: within_build(vec![0]),
                },
            }),
            Some(DeployCode::DatabaseSchemaNotOwnChain),
        ),
        (
            SchemaInstallError::Refused(SchemaRefusal::NoUpgradePath {
                stored: own - 1,
                own,
            }),
            Some(DeployCode::DatabaseSchemaHasNoUpgradePath),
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
            DeployCode::DatabaseSchemaHasNoUpgradePath,
            "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH",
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
