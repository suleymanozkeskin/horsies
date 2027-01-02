//! The tests of `broker::connect` that use the layer operations.

use crate::client_calls::refusal_of::RefusalOf;
use perennial_core_db::db::{EnvironmentError, LoopWork, PoolRole, UrlError};
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::PostgresConfig;
use perennial_core_store::broker::client_family::{admit_family_on, FamilyMismatch};
use perennial_core_store::broker::connect::tests::{baseline_rows, install_deploy_code_of};
use perennial_core_store::broker::connect::{
    connect_process, family_error, ConnectingProcess, ConnectionSettingsSource,
    ProcessConnectError, ProcessConnection,
};
use perennial_core_store::broker::connect_inputs::ConnectInputs;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::migrations::{
    expected_schema_version, NewestAboveBuild, SchemaContent, SchemaInstallError, SchemaRefusal,
    BASELINE_MIGRATION_VERSION,
};
use perennial_core_store::broker::pools::PoolProfile;
use perennial_core_store::test_support::TestDatabase;
use std::time::Duration;

/// The loops of a worker parent, as the worker builder passes them.
const WORKER_LOOPS: LoopWork = LoopWork::WorkerParent {
    beat_interval: Duration::from_secs(5),
};

/// A config of `url` with small pools: four connections, two of them kept
/// for the reserved work of a worker profile pool.
fn small_config(url: &str) -> PostgresConfig {
    let mut config = PostgresConfig::from_database_url(url);
    config.pool_size = 4;
    config.max_overflow = 0;
    config
}

/// The settings of `config`, parsed for the pools of `profile`.
fn inputs_of(config: PostgresConfig, profile: PoolProfile) -> ConnectInputs {
    ConnectInputs::parse_config(config, profile).expect("the settings of the test parse")
}

/// The deploy code that an error answers on the path of an app, through the
/// conversion of the core. `None` for an error that is not a deploy refusal.
fn deploy_code_of(error: ProcessConnectError) -> Option<DeployCode> {
    use crate::client_calls::refusal_of::RefusalOf;
    use perennial_core_model::core::call_name::CallName;
    use perennial_core_model::core::call_site::{CallSite, LostReplyRepair, StatementAccess};
    use perennial_core_model::refusal::failure::Failure;
    use perennial_core_model::refusal::RefusalKind;
    let site = CallSite {
        call: CallName::Send,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    };
    match error.failure(&site) {
        Failure::Refused {
            kind: RefusalKind::Deploy(code),
            ..
        } => Some(code),
        Failure::Refused { .. } | Failure::Defect(_) => None,
    }
}

async fn connect_worker(url: &str) -> Result<ProcessConnection, ProcessConnectError> {
    connect_process(
        &inputs_of(small_config(url), PoolProfile::Worker),
        ClientFamily::Rust,
        ConnectingProcess::Worker {
            loops: WORKER_LOOPS,
        },
    )
    .await
}

async fn connect_app(url: &str) -> Result<ProcessConnection, ProcessConnectError> {
    connect_process(
        &inputs_of(small_config(url), PoolProfile::Producer),
        ClientFamily::Rust,
        ConnectingProcess::App,
    )
    .await
}

/// Whether `database` holds the schema `perennial`.
async fn holds_the_schema(database: &TestDatabase) -> bool {
    database
        .client()
        .query_one("SELECT to_regnamespace('perennial') IS NOT NULL", &[])
        .await
        .expect("read the catalog")
        .get(0)
}

/// A database with no schema `perennial` (or an empty one) is
/// `DATABASE_SCHEMA_OBJECT_MISSING`; a schema that is not this build's chain
/// at the install, and a schema that records no client family at the family
/// read, are `DATABASE_SCHEMA_NOT_OWN_CHAIN`; a database that records
/// another client family is `DATABASE_OF_OTHER_CLIENT_FAMILY`, at the
/// install and at the family read; each chain refusal of an app has its own
/// code; a wait that expired has no deploy code.
#[test]
fn the_schema_refusals_of_a_connect_have_their_deploy_codes() {
    let cases = [
        (
            ProcessConnectError::SchemaMissing,
            Some(DeployCode::DatabaseSchemaObjectMissing),
        ),
        (
            ProcessConnectError::FamilyRefused(FamilyMismatch {
                stored: ClientFamily::TypeScript,
                own: ClientFamily::Rust,
            }),
            Some(DeployCode::DatabaseOfOtherClientFamily),
        ),
        (
            ProcessConnectError::NoClientFamily,
            Some(DeployCode::DatabaseSchemaNotOwnChain),
        ),
        (
            ProcessConnectError::SchemaOlder { stored: 1, own: 2 },
            Some(DeployCode::DatabaseSchemaOlderThanClient),
        ),
        (
            ProcessConnectError::SchemaNewer {
                stored: 3,
                own: 2,
                minimum: 3,
            },
            Some(DeployCode::DatabaseSchemaNewerThanClient),
        ),
        (
            ProcessConnectError::SchemaEdited { version: 1 },
            Some(DeployCode::DatabaseSchemaVersionDiffersFromClient),
        ),
        (
            ProcessConnectError::SchemaNotOwnChain {
                content: SchemaContent::NoChainTable,
            },
            Some(DeployCode::DatabaseSchemaNotOwnChain),
        ),
        (
            ProcessConnectError::ConnectionSettingsUnreadable {
                source: ConnectionSettingsSource::Environment(EnvironmentError::NotUnicode {
                    name: "PGPASSWORD",
                }),
            },
            Some(DeployCode::DatabaseConnectionSettingsUnreadable),
        ),
        (
            ProcessConnectError::ConnectionVariableRefused {
                role: PoolRole::Main,
                cause: UrlError::EnvironmentNotSupported { name: "PGSERVICE" },
            },
            Some(DeployCode::DatabaseConnectionVariableRefused),
        ),
        (
            ProcessConnectError::InstallLockWaitExpired {
                waited: Duration::from_secs(1),
            },
            None,
        ),
    ];
    for (error, code) in cases {
        let text = error.to_string();
        assert_eq!(deploy_code_of(error), code, "{text}");
    }
}

/// A database of another family refuses an installing connect at the
/// install, and a connect that does not install at its family read; both
/// are not retryable and write nothing.
#[tokio::test]
async fn a_database_of_another_family_refuses_the_install_and_the_family_read() {
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .execute(
            "UPDATE perennial.perennial_client_family SET family = 'PYTHON'",
            &[],
        )
        .await
        .expect("record another family");

    let installing = connect_worker(database.url())
        .await
        .err()
        .expect("another family refuses the install");
    let reading = connect_app(database.url())
        .await
        .err()
        .expect("another family refuses the family read");

    assert!(
        matches!(
            &installing,
            ProcessConnectError::SchemaInstall(SchemaInstallError::OtherFamily {
                stored: ClientFamily::Python,
                own: ClientFamily::Rust,
            })
        ),
        "{installing:?}"
    );
    assert!(
        matches!(
            &reading,
            ProcessConnectError::FamilyRefused(FamilyMismatch {
                stored: ClientFamily::Python,
                own: ClientFamily::Rust,
            })
        ),
        "{reading:?}"
    );
    assert!(!installing.is_retryable() && !reading.is_retryable());
    assert_eq!(
        install_deploy_code_of(&installing),
        Some(DeployCode::DatabaseOfOtherClientFamily)
    );
    assert_eq!(
        deploy_code_of(reading),
        Some(DeployCode::DatabaseOfOtherClientFamily)
    );
    let family: String = database
        .client()
        .query_one("SELECT family FROM perennial.perennial_client_family", &[])
        .await
        .expect("read the family row")
        .get(0);
    assert_eq!(family, "PYTHON");
    database.drop().await;
}

/// An app handle that does not install is refused on a database that was
/// never installed (no schema `perennial`) as `DATABASE_SCHEMA_OBJECT_MISSING`,
/// not retryable, and creates nothing.
#[tokio::test]
async fn an_app_that_does_not_install_is_refused_on_a_database_that_was_never_installed() {
    let database = TestDatabase::create_empty().await;

    let refused = connect_app(database.url())
        .await
        .err()
        .expect("a database that was never installed admits no reader");

    assert!(
        matches!(&refused, ProcessConnectError::SchemaMissing),
        "{refused:?}"
    );
    assert!(!refused.is_retryable());
    assert_eq!(
        deploy_code_of(refused),
        Some(DeployCode::DatabaseSchemaObjectMissing)
    );
    assert!(!holds_the_schema(&database).await);
    database.drop().await;
}

/// An app handle that does not install treats an empty schema `perennial`
/// (created by a DBA before any install) as a missing schema: it is refused
/// as `DATABASE_SCHEMA_OBJECT_MISSING`, not retryable, and the schema stays
/// empty.
#[tokio::test]
async fn an_app_that_does_not_install_is_refused_on_an_empty_schema_perennial_as_a_missing_schema()
{
    let database = TestDatabase::create_empty().await;
    database
        .client()
        .batch_execute("CREATE SCHEMA perennial")
        .await
        .expect("create the empty schema");

    let refused = connect_app(database.url())
        .await
        .err()
        .expect("an empty schema admits no reader");

    assert!(
        matches!(&refused, ProcessConnectError::SchemaMissing),
        "{refused:?}"
    );
    assert!(!refused.is_retryable());
    assert_eq!(
        deploy_code_of(refused),
        Some(DeployCode::DatabaseSchemaObjectMissing)
    );
    assert_eq!(schema_objects(&database).await, Some(0));
    database.drop().await;
}

/// The relations, functions and types of the schema `perennial`; `None` when
/// the schema does not exist.
async fn schema_objects(database: &TestDatabase) -> Option<i64> {
    database
        .client()
        .query_opt(
            "SELECT (SELECT count(*) FROM pg_class c WHERE c.relnamespace = n.oid) \
                  + (SELECT count(*) FROM pg_proc p WHERE p.pronamespace = n.oid) \
                  + (SELECT count(*) FROM pg_type t WHERE t.typnamespace = n.oid) \
             FROM pg_namespace n WHERE n.nspname = 'perennial'",
            &[],
        )
        .await
        .expect("read the schema perennial")
        .map(|row| row.get(0))
}

/// The rows of `perennial_client_family`; `None` when the table is gone.
async fn family_rows(database: &TestDatabase) -> Option<i64> {
    let present: bool = database
        .client()
        .query_one(
            "SELECT to_regclass('perennial.perennial_client_family') IS NOT NULL",
            &[],
        )
        .await
        .expect("read the catalog")
        .get(0);
    match present {
        false => None,
        true => Some(
            database
                .client()
                .query_one(
                    "SELECT count(*) FROM perennial.perennial_client_family",
                    &[],
                )
                .await
                .expect("count the family rows")
                .get(0),
        ),
    }
}

/// Connects an installing worker and an app handle that does not install
/// to `database`, and checks that each is refused as a schema that records
/// no client family: `DATABASE_SCHEMA_NOT_OWN_CHAIN`, not retryable.
async fn assert_no_family_is_not_own_chain(database: &TestDatabase, state: &str) {
    let installing = connect_worker(database.url())
        .await
        .err()
        .expect("a chain with no family row refuses the install");
    let reading = connect_app(database.url())
        .await
        .err()
        .expect("a chain with no family row refuses the family read");
    assert!(
        matches!(
            &installing,
            ProcessConnectError::SchemaInstall(SchemaInstallError::Refused(
                SchemaRefusal::NotOwnChain {
                    content: SchemaContent::NoClientFamily
                }
            ))
        ),
        "{state}: {installing:?}"
    );
    assert!(
        matches!(&reading, ProcessConnectError::NoClientFamily),
        "{state}: {reading:?}"
    );
    assert!(
        !installing.is_retryable() && !reading.is_retryable(),
        "{state}"
    );
    assert_eq!(
        install_deploy_code_of(&installing),
        Some(DeployCode::DatabaseSchemaNotOwnChain),
        "{state}: {installing:?}"
    );
    let text = format!("{reading:?}");
    assert_eq!(
        deploy_code_of(reading),
        Some(DeployCode::DatabaseSchemaNotOwnChain),
        "{state}: {text}"
    );
}

/// The install writes the family row with the chain, so a chain whose
/// family row was deleted, or whose family table was dropped, is not this
/// build's chain: the install and the family read both refuse it as
/// `DATABASE_SCHEMA_NOT_OWN_CHAIN`, and no connect writes a family row.
#[tokio::test]
async fn a_chain_with_no_family_row_or_no_family_table_is_refused_as_not_own_chain() {
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .execute("DELETE FROM perennial.perennial_client_family", &[])
        .await
        .expect("delete the family row");
    assert_no_family_is_not_own_chain(&database, "no family row").await;
    assert_eq!(family_rows(&database).await, Some(0), "no row was written");

    database
        .client()
        .batch_execute("DROP TABLE perennial.perennial_client_family")
        .await
        .expect("drop the family table");
    assert_no_family_is_not_own_chain(&database, "no family table").await;
    assert_eq!(family_rows(&database).await, None, "no table was created");
    database.drop().await;
}

/// An app handle on a database whose chain holds a version above this
/// build's newest is refused as newer, not retryable, and writes nothing.
#[tokio::test]
async fn an_app_on_a_newer_chain_is_refused_as_newer_than_the_client() {
    let database = perennial_core_store::test_support::installed_database().await;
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
    let before = baseline_rows(&database).await;

    let refused = connect_app(database.url())
        .await
        .err()
        .expect("a newer chain refuses the app");

    assert!(
        matches!(
            &refused,
            ProcessConnectError::SchemaNewer { stored, own, minimum }
                if *stored == newer
                    && *own == expected_schema_version()
                    && *minimum == newer
        ),
        "{refused:?}"
    );
    assert!(!refused.is_retryable());
    assert_eq!(
        deploy_code_of(refused),
        Some(DeployCode::DatabaseSchemaNewerThanClient)
    );
    assert_eq!(baseline_rows(&database).await, before);
    database.drop().await;
}

/// An app handle on a database whose baseline row has another checksum is
/// refused as edited, not retryable.
#[tokio::test]
async fn an_app_on_an_edited_chain_is_refused_as_differing_from_the_client() {
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .execute(
            "UPDATE perennial.perennial_migrations SET checksum = '\\x00'::bytea",
            &[],
        )
        .await
        .expect("edit the checksum of the baseline row");

    let refused = connect_app(database.url())
        .await
        .err()
        .expect("an edited chain refuses the app");

    assert!(
        matches!(
            &refused,
            ProcessConnectError::SchemaEdited { version } if *version == BASELINE_MIGRATION_VERSION
        ),
        "{refused:?}"
    );
    assert!(!refused.is_retryable());
    assert_eq!(
        deploy_code_of(refused),
        Some(DeployCode::DatabaseSchemaVersionDiffersFromClient)
    );
    database.drop().await;
}

/// An app on a database that an older release installed is refused with its own code
/// and the two versions. The connect writes nothing.
#[tokio::test]
async fn an_app_on_a_database_of_0_9_0_is_refused_with_no_upgrade_path() {
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .execute(
            "UPDATE perennial.perennial_migrations \
             SET version = 1, min_compatible_version = 1, checksum = '\\x0a'::bytea",
            &[],
        )
        .await
        .expect("write the row of 0.9.0");

    let refused = connect_app(database.url())
        .await
        .err()
        .expect("a database of 0.9.0 refuses the app");

    assert!(
        matches!(
            &refused,
            ProcessConnectError::SchemaHasNoUpgradePath { stored: 1, own }
                if *own == expected_schema_version()
        ),
        "{refused:?}"
    );
    assert!(!refused.is_retryable());
    assert_eq!(
        deploy_code_of(refused),
        Some(DeployCode::DatabaseSchemaHasNoUpgradePath)
    );
    database.drop().await;
}

/// An app handle on a database whose bookkeeping holds a version that no build
/// ships is refused as not this build's chain.
#[tokio::test]
async fn an_app_on_versions_that_are_not_its_chain_is_refused_as_not_own_chain() {
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .batch_execute(
            "ALTER TABLE perennial.perennial_migrations \
                 DROP CONSTRAINT perennial_migrations_min_compatible_range; \
             UPDATE perennial.perennial_migrations SET version = 0",
        )
        .await
        .expect("record a version below the baseline");

    let refused = connect_app(database.url())
        .await
        .err()
        .expect("another chain refuses the app");

    assert!(
        matches!(
            &refused,
            ProcessConnectError::SchemaNotOwnChain {
                content: SchemaContent::OtherVersions { versions }
            } if versions.lowest == [0] && versions.above_build == NewestAboveBuild::NoVersion
        ),
        "{refused:?}"
    );
    assert_eq!(
        deploy_code_of(refused),
        Some(DeployCode::DatabaseSchemaNotOwnChain)
    );
    database.drop().await;
}

/// The admission of an app against a chain that has one version more than the
/// database: the chain is older, so the connect error is
/// `DATABASE_SCHEMA_OLDER_THAN_CLIENT`.
#[tokio::test]
async fn an_app_admission_against_a_longer_chain_than_the_database_holds_is_older() {
    use perennial_core_store::broker::migrations::{chain::ShippedMigration, shipped_chain};
    let database = perennial_core_store::test_support::installed_database().await;
    let own_version = expected_schema_version();
    let shipped = shipped_chain().then(ShippedMigration {
        version: own_version + 1,
        checksum: vec![2],
        min_compatible_version: 1,
    });
    let connection = connect_app(database.url())
        .await
        .expect("the app connects to the chain of this build");
    let open = connection.core().pools().expect("the pools are open");

    let refused = admit_family_on(open.main(), ClientFamily::Rust, &shipped, StatementLog::Off)
        .await
        .map_err(family_error)
        .expect_err("the database lacks the last version");

    assert!(
        matches!(
            &refused,
            ProcessConnectError::SchemaOlder { stored, own }
                if *stored == own_version && *own == own_version + 1
        ),
        "{refused:?}"
    );
    assert!(!refused.is_retryable());
    assert_eq!(
        deploy_code_of(refused),
        Some(DeployCode::DatabaseSchemaOlderThanClient)
    );
    let _closed = connection.close().await;
    database.drop().await;
}
