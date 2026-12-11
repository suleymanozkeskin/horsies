//! The connect path: the plan of each process kind (pure), the retry rule
//! of its errors (pure), and the connect of a worker and of an app handle
//! on a database of their own.

use std::time::Duration;

use super::*;
use crate::broker::client_family::FamilyCheckFailure;
use crate::broker::client_family::RecordedFamily;
use crate::broker::error::InstallLockFailure;
use crate::broker::migrations::{SchemaRefusal, BASELINE_MIGRATION_VERSION};
use crate::broker::process_listener::{fixed_channel, CheckInterruption, ListenError};
use crate::db::{PayloadFilter, StatementFailure};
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
        .query_one("SELECT installation_id FROM horsies_installation", &[])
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
             FROM horsies_migrations",
            &[&BASELINE_MIGRATION_VERSION],
        )
        .await
        .expect("read the bookkeeping");
    (row.get(0), row.get(1))
}

/// Whether `database` holds the migration bookkeeping table.
async fn holds_the_bookkeeping(database: &TestDatabase) -> bool {
    database
        .client()
        .query_one("SELECT to_regclass('horsies_migrations') IS NOT NULL", &[])
        .await
        .expect("read the catalog")
        .get(0)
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
                stored: RecordedFamily::NotRecorded,
                own: ClientFamily::Rust,
            }),
            false,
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
        .query_one("SELECT family FROM horsies_client_family", &[])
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
            "INSERT INTO horsies_migrations \
                 (version, description, installed_on, success, checksum, execution_time) \
             VALUES ($1, 'a later version', now(), true, '\\x00'::bytea, 0)",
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
        .execute("UPDATE horsies_client_family SET family = 'PYTHON'", &[])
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
                stored: RecordedFamily::Recorded(ClientFamily::Python),
                own: ClientFamily::Rust,
            })
        ),
        "{reading:?}"
    );
    assert!(!installing.is_retryable() && !reading.is_retryable());
    let family: String = database
        .client()
        .query_one("SELECT family FROM horsies_client_family", &[])
        .await
        .expect("read the family row")
        .get(0);
    assert_eq!(family, "PYTHON");
    database.drop().await;
}

/// An app handle that does not install is refused on an empty database at
/// its family read, by the server's refusal of the missing family table
/// (SQLSTATE `42P01`), not retryable, and creates nothing.
#[tokio::test]
async fn an_app_that_does_not_install_is_refused_on_an_empty_database_and_creates_nothing() {
    let database = TestDatabase::create_empty().await;

    let refused = connect_app(database.url(), SchemaMode::ObserveOnly)
        .await
        .err()
        .expect("an empty database admits no reader");

    assert!(
        matches!(
            &refused,
            ProcessConnectError::FamilyReadFailed(FamilyCheckFailure::Statement(
                StatementFailure::StatementRefused { cause, .. }
            )) if cause.server_error().code().code() == "42P01"
        ),
        "{refused:?}"
    );
    assert!(!refused.is_retryable());
    assert!(!holds_the_bookkeeping(&database).await);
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
