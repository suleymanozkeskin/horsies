//! The connect path: the plan of each process kind (pure), the retry rule
//! of its errors (pure), and the connect of a worker and of an app handle
//! on a database of their own.

use std::time::Duration;

use super::*;
use crate::broker::error::InstallLockFailure;
use crate::broker::migrations::{
    install_lock_key, SchemaContent, SchemaRefusal, BASELINE_MIGRATION_VERSION,
};
use crate::broker::process_listener::{fixed_channel, CheckInterruption, ListenError};
use crate::db::PayloadFilter;
use crate::test_support::TestDatabase;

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

async fn connect_worker(url: &str) -> Result<ProcessConnection, ProcessConnectError> {
    connect_process(
        &small_config(url),
        ClientFamily::Rust,
        ConnectingProcess::Worker {
            loops: WORKER_LOOPS,
        },
    )
    .await
}

async fn connect_app(
    url: &str,
    schema: SchemaMode,
) -> Result<ProcessConnection, ProcessConnectError> {
    connect_process(
        &small_config(url),
        ClientFamily::Rust,
        ConnectingProcess::App { schema },
    )
    .await
}

/// The stored installation id of `database`.
async fn stored_installation(database: &TestDatabase) -> InstallationId {
    let id: uuid::Uuid = database
        .client()
        .query_one(
            "SELECT installation_id FROM horsies.horsies_installation",
            &[],
        )
        .await
        .expect("read the installation row")
        .get(0);
    InstallationId::from_uuid(id)
}

/// The rows of the migration bookkeeping table of `database`: its count and
/// the install time of the baseline row.
async fn baseline_rows(database: &TestDatabase) -> (i64, chrono::DateTime<chrono::Utc>) {
    let row = database
        .client()
        .query_one(
            "SELECT count(*), max(installed_on) FILTER (WHERE version = $1) \
             FROM horsies.horsies_migrations",
            &[&BASELINE_MIGRATION_VERSION],
        )
        .await
        .expect("read the bookkeeping");
    (row.get(0), row.get(1))
}

/// Whether `database` holds the schema `horsies`.
async fn holds_the_schema(database: &TestDatabase) -> bool {
    database
        .client()
        .query_one("SELECT to_regnamespace('horsies') IS NOT NULL", &[])
        .await
        .expect("read the catalog")
        .get(0)
}

/// The most reads of `pg_locks` while a test waits for a lock state.
const LOCK_STATE_READS: u32 = 500;

/// The pause between two reads of `pg_locks`.
const LOCK_STATE_PAUSE: Duration = Duration::from_millis(20);

/// Waits until `database` has an advisory lock on the install lock key in
/// `mode` whose grant is `granted`. An advisory lock belongs to its
/// database, and the tests of other databases take the same key, so the
/// read names the database of the test.
///
/// # Panics
///
/// When no such lock appears within [`LOCK_STATE_READS`] reads.
async fn wait_for_install_lock_state(database: &TestDatabase, mode: &str, granted: bool) {
    let key = install_lock_key();
    for _ in 0..LOCK_STATE_READS {
        let present: bool = database
            .client()
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_locks \
                     WHERE locktype = 'advisory' AND mode = $1 AND granted = $2 \
                       AND database = (SELECT oid FROM pg_database \
                                       WHERE datname = current_database()) \
                       AND classid::bigint = (($3::bigint >> 32) & 4294967295) \
                       AND objid::bigint = ($3::bigint & 4294967295))",
                &[&mode, &granted, &key],
            )
            .await
            .expect("read pg_locks")
            .get(0);
        if present {
            return;
        }
        tokio::time::sleep(LOCK_STATE_PAUSE).await;
    }
    panic!("no {mode} install lock with granted = {granted} appeared");
}

// ---------------------------------------------------------------------------
// Pure
// ---------------------------------------------------------------------------

/// A worker gets the worker pools with its loops, the install and a checked
/// listener; an app handle gets producer pools with no loops, and the
/// install and the listener of its schema mode.
#[test]
fn each_process_kind_plans_its_pools_schema_step_and_listener() {
    assert_eq!(
        ProcessPlan::of(ConnectingProcess::Worker {
            loops: WORKER_LOOPS
        }),
        ProcessPlan {
            profile: PoolProfile::Worker,
            loops: WORKER_LOOPS,
            schema: SchemaStep::Install,
            session: SessionUse::CheckedListener,
        }
    );
    for (mode, schema, session) in [
        (
            SchemaMode::MigrateAndValidate,
            SchemaStep::Install,
            SessionUse::Listener,
        ),
        (
            SchemaMode::ObserveOnly,
            SchemaStep::NoInstall,
            SessionUse::Listener,
        ),
        (
            SchemaMode::AssumeInitialized,
            SchemaStep::NoInstall,
            SessionUse::NoListener,
        ),
    ] {
        assert_eq!(
            ProcessPlan::of(ConnectingProcess::App { schema: mode }),
            ProcessPlan {
                profile: PoolProfile::Producer,
                loops: LoopWork::NoLoops,
                schema,
                session,
            },
            "{mode:?}"
        );
    }
}

/// Each step error keeps the retry rule of its cause: settings, a family
/// refusal and a missing installation never clear; a held install lock and
/// an interrupted check do; a newer chain and another family at the install
/// do not.
#[test]
fn each_step_error_keeps_the_retry_rule_of_its_cause() {
    let cases = [
        (
            ProcessConnectError::SettingsRefused(PostgresConfigError::InvalidUrlScheme(
                "mysql".to_owned(),
            )),
            false,
        ),
        (
            ProcessConnectError::SchemaInstall(SchemaInstallError::Refused(
                SchemaRefusal::SchemaNewer {
                    stored: BASELINE_MIGRATION_VERSION + 1,
                    own: BASELINE_MIGRATION_VERSION,
                },
            )),
            false,
        ),
        (
            ProcessConnectError::SchemaInstall(SchemaInstallError::OtherFamily {
                stored: ClientFamily::Python,
                own: ClientFamily::Rust,
            }),
            false,
        ),
        (
            ProcessConnectError::SchemaInstall(SchemaInstallError::Lock(
                InstallLockFailure::WaitBoundReached {
                    waited: Duration::from_secs(1),
                },
            )),
            true,
        ),
        (
            ProcessConnectError::FamilyRefused(FamilyMismatch {
                stored: ClientFamily::Python,
                own: ClientFamily::Rust,
            }),
            false,
        ),
        (ProcessConnectError::NoClientFamily, false),
        (ProcessConnectError::SchemaMissing, false),
        (
            ProcessConnectError::InstallLockWaitExpired {
                waited: Duration::from_secs(1),
            },
            true,
        ),
        (ProcessConnectError::InstallationNotRecorded, false),
        (ProcessConnectError::NoInstallationTable, false),
        (
            ProcessConnectError::SessionCheck(SessionCheckFailure::Interrupted(
                CheckInterruption::Reconnected,
            )),
            true,
        ),
    ];
    for (error, retryable) in cases {
        assert_eq!(error.is_retryable(), retryable, "{error}");
    }
}

/// A database with no schema `horsies` (or an empty one) is
/// `DATABASE_SCHEMA_OBJECT_MISSING`; a schema that is not this build's chain
/// at the install, and a schema that records no client family at the family
/// read, are `DATABASE_SCHEMA_NOT_OWN_CHAIN`; a database that records
/// another client family is `DATABASE_OF_OTHER_CLIENT_FAMILY`, at the
/// install and at the family read; a wait that expired has no deploy code.
#[test]
fn the_schema_refusals_of_a_connect_have_their_deploy_codes() {
    assert_eq!(
        ProcessConnectError::SchemaMissing.deploy_code(),
        Some(DeployCode::DatabaseSchemaObjectMissing)
    );
    assert_eq!(
        ProcessConnectError::SchemaInstall(SchemaInstallError::Refused(
            SchemaRefusal::NotOwnChain {
                content: SchemaContent::NoChainTable,
            }
        ))
        .deploy_code(),
        Some(DeployCode::DatabaseSchemaNotOwnChain)
    );
    assert_eq!(
        ProcessConnectError::SchemaInstall(SchemaInstallError::OtherFamily {
            stored: ClientFamily::Python,
            own: ClientFamily::Rust,
        })
        .deploy_code(),
        Some(DeployCode::DatabaseOfOtherClientFamily)
    );
    assert_eq!(
        ProcessConnectError::FamilyRefused(FamilyMismatch {
            stored: ClientFamily::TypeScript,
            own: ClientFamily::Rust,
        })
        .deploy_code(),
        Some(DeployCode::DatabaseOfOtherClientFamily)
    );
    assert_eq!(
        ProcessConnectError::NoClientFamily.deploy_code(),
        Some(DeployCode::DatabaseSchemaNotOwnChain)
    );
    assert_eq!(
        ProcessConnectError::SchemaInstall(SchemaInstallError::Refused(
            SchemaRefusal::NotOwnChain {
                content: SchemaContent::NoClientFamily,
            }
        ))
        .deploy_code(),
        Some(DeployCode::DatabaseSchemaNotOwnChain)
    );
    assert_eq!(
        ProcessConnectError::InstallLockWaitExpired {
            waited: Duration::from_secs(1)
        }
        .deploy_code(),
        None
    );
}

// ---------------------------------------------------------------------------
// Database
// ---------------------------------------------------------------------------

/// The connect of a worker, as the worker builder calls it, on a fresh
/// database: the baseline is installed, the family recorded, the
/// installation id read and the session check passed.
#[tokio::test]
async fn a_worker_connect_on_a_fresh_database_installs_admits_the_family_reads_the_installation_and_passes_the_session_check(
) {
    let database = TestDatabase::create_empty().await;

    let connection = connect_worker(database.url())
        .await
        .expect("the worker connects");

    assert_eq!(connection.schema(), SchemaStepOutcome::Installed);
    assert_eq!(
        connection.installation(),
        stored_installation(&database).await
    );
    let family: String = database
        .client()
        .query_one("SELECT family FROM horsies.horsies_client_family", &[])
        .await
        .expect("read the family row")
        .get(0);
    assert_eq!(family, "RUST");
    assert_eq!(baseline_rows(&database).await.0, 1);
    let _closed = connection.close().await;
    database.drop().await;
}

/// A second worker connect on the database that a first connect installed
/// finds the schema installed: it migrates nothing, keeps the baseline row
/// as the first install wrote it, and reads the same installation id.
#[tokio::test]
async fn a_second_worker_connect_finds_the_schema_installed_and_installs_nothing() {
    let database = TestDatabase::create_empty().await;
    let first = connect_worker(database.url())
        .await
        .expect("the first worker connects");
    let installed = baseline_rows(&database).await;
    let _closed = first.close().await;

    let second = connect_worker(database.url())
        .await
        .expect("the second worker connects");

    assert_eq!(second.schema(), SchemaStepOutcome::FoundInstalled);
    assert_eq!(baseline_rows(&database).await, installed);
    assert_eq!(second.installation(), stored_installation(&database).await);
    let _closed = second.close().await;
    database.drop().await;
}

/// A database whose chain holds a version above this build's newest
/// refuses the connect at the install as newer and not retryable; nothing
/// is written.
#[tokio::test]
async fn a_database_with_a_newer_chain_refuses_the_connect_at_the_install() {
    let database = TestDatabase::create().await;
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
    let before = baseline_rows(&database).await;

    let refused = connect_worker(database.url())
        .await
        .err()
        .expect("a newer chain refuses the worker");

    assert!(
        matches!(
            &refused,
            ProcessConnectError::SchemaInstall(SchemaInstallError::Refused(
                SchemaRefusal::SchemaNewer { stored, own }
            )) if *stored == newer && *own == BASELINE_MIGRATION_VERSION
        ),
        "{refused:?}"
    );
    assert!(!refused.is_retryable());
    assert_eq!(baseline_rows(&database).await, before);
    database.drop().await;
}

/// A database of another family refuses an installing connect at the
/// install, and a connect that does not install at its family read; both
/// are not retryable and write nothing.
#[tokio::test]
async fn a_database_of_another_family_refuses_the_install_and_the_family_read() {
    let database = TestDatabase::create().await;
    database
        .client()
        .execute(
            "UPDATE horsies.horsies_client_family SET family = 'PYTHON'",
            &[],
        )
        .await
        .expect("record another family");

    let installing = connect_worker(database.url())
        .await
        .err()
        .expect("another family refuses the install");
    let reading = connect_app(database.url(), SchemaMode::ObserveOnly)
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
    for refused in [&installing, &reading] {
        assert_eq!(
            refused.deploy_code(),
            Some(DeployCode::DatabaseOfOtherClientFamily),
            "{refused:?}"
        );
    }
    let family: String = database
        .client()
        .query_one("SELECT family FROM horsies.horsies_client_family", &[])
        .await
        .expect("read the family row")
        .get(0);
    assert_eq!(family, "PYTHON");
    database.drop().await;
}

/// An app handle that does not install is refused on a database that was
/// never installed (no schema `horsies`) as `DATABASE_SCHEMA_OBJECT_MISSING`,
/// not retryable, and creates nothing.
#[tokio::test]
async fn an_app_that_does_not_install_is_refused_on_a_database_that_was_never_installed() {
    let database = TestDatabase::create_empty().await;

    let refused = connect_app(database.url(), SchemaMode::ObserveOnly)
        .await
        .err()
        .expect("a database that was never installed admits no reader");

    assert!(
        matches!(&refused, ProcessConnectError::SchemaMissing),
        "{refused:?}"
    );
    assert_eq!(
        refused.deploy_code(),
        Some(DeployCode::DatabaseSchemaObjectMissing)
    );
    assert!(!refused.is_retryable());
    assert!(!holds_the_schema(&database).await);
    database.drop().await;
}

/// An app handle that does not install treats an empty schema `horsies`
/// (created by a DBA before any install) as a missing schema: it is refused
/// as `DATABASE_SCHEMA_OBJECT_MISSING`, not retryable, and the schema stays
/// empty.
#[tokio::test]
async fn an_app_that_does_not_install_is_refused_on_an_empty_schema_horsies_as_a_missing_schema() {
    let database = TestDatabase::create_empty().await;
    database
        .client()
        .batch_execute("CREATE SCHEMA horsies")
        .await
        .expect("create the empty schema");

    let refused = connect_app(database.url(), SchemaMode::ObserveOnly)
        .await
        .err()
        .expect("an empty schema admits no reader");

    assert!(
        matches!(&refused, ProcessConnectError::SchemaMissing),
        "{refused:?}"
    );
    assert_eq!(
        refused.deploy_code(),
        Some(DeployCode::DatabaseSchemaObjectMissing)
    );
    assert!(!refused.is_retryable());
    assert_eq!(schema_objects(&database).await, Some(0));
    database.drop().await;
}

/// The relations, functions and types of the schema `horsies`; `None` when
/// the schema does not exist.
async fn schema_objects(database: &TestDatabase) -> Option<i64> {
    database
        .client()
        .query_opt(
            "SELECT (SELECT count(*) FROM pg_class c WHERE c.relnamespace = n.oid) \
                  + (SELECT count(*) FROM pg_proc p WHERE p.pronamespace = n.oid) \
                  + (SELECT count(*) FROM pg_type t WHERE t.typnamespace = n.oid) \
             FROM pg_namespace n WHERE n.nspname = 'horsies'",
            &[],
        )
        .await
        .expect("read the schema horsies")
        .map(|row| row.get(0))
}

/// The rows of `horsies_client_family`; `None` when the table is gone.
async fn family_rows(database: &TestDatabase) -> Option<i64> {
    let present: bool = database
        .client()
        .query_one(
            "SELECT to_regclass('horsies.horsies_client_family') IS NOT NULL",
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
                .query_one("SELECT count(*) FROM horsies.horsies_client_family", &[])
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
    let reading = connect_app(database.url(), SchemaMode::ObserveOnly)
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
    for refused in [&installing, &reading] {
        assert!(!refused.is_retryable(), "{state}: {refused:?}");
        assert_eq!(
            refused.deploy_code(),
            Some(DeployCode::DatabaseSchemaNotOwnChain),
            "{state}: {refused:?}"
        );
    }
}

/// The install writes the family row with the chain, so a chain whose
/// family row was deleted, or whose family table was dropped, is not this
/// build's chain: the install and the family read both refuse it as
/// `DATABASE_SCHEMA_NOT_OWN_CHAIN`, and no connect writes a family row.
#[tokio::test]
async fn a_chain_with_no_family_row_or_no_family_table_is_refused_as_not_own_chain() {
    let database = TestDatabase::create().await;
    database
        .client()
        .execute("DELETE FROM horsies.horsies_client_family", &[])
        .await
        .expect("delete the family row");
    assert_no_family_is_not_own_chain(&database, "no family row").await;
    assert_eq!(family_rows(&database).await, Some(0), "no row was written");

    database
        .client()
        .batch_execute("DROP TABLE horsies.horsies_client_family")
        .await
        .expect("drop the family table");
    assert_no_family_is_not_own_chain(&database, "no family table").await;
    assert_eq!(family_rows(&database).await, None, "no table was created");
    database.drop().await;
}

/// A stored family that the table CHECK refuses cannot exist, so its read
/// is a defect: the installing connect and the connect that does not
/// install both fail loud (a panic), with no catalog error.
#[tokio::test]
async fn a_stored_family_that_its_check_refuses_fails_each_connect_loud() {
    let database = TestDatabase::create().await;
    database
        .client()
        .batch_execute(
            "ALTER TABLE horsies.horsies_client_family \
                 DROP CONSTRAINT horsies_client_family_family_known; \
             UPDATE horsies.horsies_client_family SET family = 'COBOL'",
        )
        .await
        .expect("store a family that the CHECK refuses");
    let url = database.url().to_owned();
    let installing = tokio::spawn({
        let url = url.clone();
        async move { connect_worker(&url).await.map(|_connected| ()) }
    })
    .await;
    let reading = tokio::spawn(async move {
        connect_app(&url, SchemaMode::ObserveOnly)
            .await
            .map(|_connected| ())
    })
    .await;
    for (connect, joined) in [("installing", installing), ("reading", reading)] {
        match joined {
            Err(failure) if failure.is_panic() => {}
            other => panic!("the {connect} connect did not fail loud: {other:?}"),
        }
    }
    database.drop().await;
}

/// An app handle that does not install, connecting while a worker installs,
/// waits for the install lock in share mode until the install commits, and
/// then admits the family of the installed database. The worker's install
/// is held in its baseline transaction by an uncommitted `CREATE SCHEMA` of
/// another session until the app handle waits.
#[tokio::test]
async fn an_app_that_does_not_install_waits_for_a_concurrent_install_and_then_connects() {
    let database = TestDatabase::create_empty().await;
    let blocker = crate::test_support::connect(database.url()).await;
    blocker
        .batch_execute("BEGIN; CREATE SCHEMA horsies")
        .await
        .expect("hold an uncommitted schema of the same name");
    let url = database.url().to_owned();
    let worker = tokio::spawn(async move { connect_worker(&url).await });
    wait_for_install_lock_state(&database, "ExclusiveLock", true).await;

    let url = database.url().to_owned();
    let app = tokio::spawn(async move { connect_app(&url, SchemaMode::ObserveOnly).await });
    wait_for_install_lock_state(&database, "ShareLock", false).await;
    blocker
        .batch_execute("ROLLBACK")
        .await
        .expect("release the schema name");

    let worker = worker
        .await
        .expect("the worker task ends")
        .expect("the worker installs");
    let app = app
        .await
        .expect("the app task ends")
        .expect("the app connects after the install");
    assert_eq!(worker.schema(), SchemaStepOutcome::Installed);
    assert_eq!(app.schema(), SchemaStepOutcome::NotRun);
    assert_eq!(app.installation(), stored_installation(&database).await);
    let _closed = app.close().await;
    let _closed = worker.close().await;
    drop(blocker);
    database.drop().await;
}

/// An app handle that does not install waits for an install lock that is
/// held for longer than its caller work bound, and is refused as a lock
/// wait that expired: retryable, and nothing is written.
#[tokio::test]
async fn an_app_that_does_not_install_is_refused_when_the_install_lock_is_held_past_its_wait() {
    let database = TestDatabase::create().await;
    let holder = crate::test_support::connect(database.url()).await;
    let _held = holder
        .query_one("SELECT pg_advisory_lock($1)", &[&install_lock_key()])
        .await
        .expect("hold the install lock");
    let before = baseline_rows(&database).await;
    let mut config = small_config(database.url());
    config.pool_timeout_seconds = 1;

    let refused = connect_process(
        &config,
        ClientFamily::Rust,
        ConnectingProcess::App {
            schema: SchemaMode::ObserveOnly,
        },
    )
    .await
    .err()
    .expect("a held install lock refuses the reader");

    assert!(
        matches!(
            &refused,
            ProcessConnectError::InstallLockWaitExpired { waited } if *waited == Duration::from_secs(1)
        ),
        "{refused:?}"
    );
    assert!(refused.is_retryable());
    assert_eq!(baseline_rows(&database).await, before);
    drop(holder);
    database.drop().await;
}

/// An app handle in `AssumeInitialized` on an installed database runs no
/// schema statement, reads the installation id, and has no listener.
#[tokio::test]
async fn an_app_that_assumes_the_schema_reads_the_installation_and_has_no_listener() {
    let database = TestDatabase::create().await;
    let before = baseline_rows(&database).await;

    let connection = connect_app(database.url(), SchemaMode::AssumeInitialized)
        .await
        .expect("the app connects");

    assert_eq!(connection.schema(), SchemaStepOutcome::NotRun);
    assert_eq!(
        connection.installation(),
        stored_installation(&database).await
    );
    assert_eq!(baseline_rows(&database).await, before);
    let refused = connection
        .listener()
        .subscribe_wake(
            fixed_channel("horsies_connect_test"),
            PayloadFilter::AnyPayload,
        )
        .await
        .err()
        .expect("an app that assumes the schema has no listener");
    assert!(matches!(refused, ListenError::NoSessionUrl), "{refused}");
    let _closed = connection.close().await;
    database.drop().await;
}
