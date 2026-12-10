//! The connect path: the plan of each process kind (pure), the retry rule
//! of its errors (pure), and the connect of a worker and of an app handle
//! on a database of their own.

use std::time::Duration;

use super::*;
use crate::broker::client_family::RecordedFamily;
use crate::broker::error::InstallLockFailure;
use crate::broker::process_listener::{fixed_channel, CheckInterruption, ListenError};
use crate::broker::release_line::{LineStage, ReleaseLine, ReleaseLineRefusal, StoredLine};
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
            "SELECT count(*), max(installed_on) FILTER (WHERE version = 1000) \
             FROM horsies_migrations",
            &[],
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

fn next_line() -> ReleaseLine {
    ReleaseLine::from_stored(RELEASE_LINE.as_sql() + 1).expect("the line after this build's")
}

// ---------------------------------------------------------------------------
// Pure
// ---------------------------------------------------------------------------

/// A worker gets the worker pools with its loops, the worker's line rule,
/// the install and a checked listener; an app handle gets producer pools
/// with no loops, the line rule of other processes, and the install and the
/// listener of its schema mode.
#[test]
fn each_process_kind_plans_its_pools_line_rule_schema_step_and_listener() {
    assert_eq!(
        ProcessPlan::of(ConnectingProcess::Worker {
            loops: WORKER_LOOPS
        }),
        ProcessPlan {
            profile: PoolProfile::Worker,
            loops: WORKER_LOOPS,
            role: LineRole::Worker,
            schema: LineCheckMode::Install,
            session: SessionUse::CheckedListener,
        }
    );
    for (mode, schema, session) in [
        (
            SchemaMode::MigrateAndValidate,
            LineCheckMode::Install,
            SessionUse::Listener,
        ),
        (
            SchemaMode::ObserveOnly,
            LineCheckMode::NoInstall,
            SessionUse::Listener,
        ),
        (
            SchemaMode::AssumeInitialized,
            LineCheckMode::NoInstall,
            SessionUse::NoListener,
        ),
    ] {
        assert_eq!(
            ProcessPlan::of(ConnectingProcess::App { schema: mode }),
            ProcessPlan {
                profile: PoolProfile::Producer,
                loops: LoopWork::NoLoops,
                role: LineRole::Other,
                schema,
                session,
            },
            "{mode:?}"
        );
    }
}

/// Each step error keeps the retry rule of its cause: settings, a family
/// refusal and a missing installation never clear; a line not admitted yet,
/// a held install lock and an interrupted check do; a newer line and
/// another family at the install do not.
#[test]
fn each_step_error_keeps_the_retry_rule_of_its_cause() {
    let newer = ReleaseLineRefusal::Newer {
        stored: LineStage::Settled { line: next_line() },
        own_line: RELEASE_LINE,
    };
    let not_yet = ReleaseLineRefusal::NotYetAdvanced {
        stored: StoredLine::NoSchema,
        own_line: RELEASE_LINE,
    };
    let cases = [
        (
            ProcessConnectError::SettingsRefused(PostgresConfigError::InvalidUrlScheme(
                "mysql".to_owned(),
            )),
            false,
        ),
        (
            ProcessConnectError::LineCheck(LineCheckError::Refused(newer)),
            false,
        ),
        (
            ProcessConnectError::LineCheck(LineCheckError::Refused(not_yet)),
            true,
        ),
        (
            ProcessConnectError::LineCheck(LineCheckError::InstallLock {
                waited: Duration::from_secs(1),
            }),
            true,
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
    let stage = database
        .client()
        .query_one(
            "SELECT state, settled_line FROM horsies_release_line_stage()",
            &[],
        )
        .await
        .expect("read the stored line");
    assert_eq!(stage.get::<_, String>(0), "SETTLED");
    assert_eq!(stage.get::<_, i32>(1), RELEASE_LINE.as_sql());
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

/// A database at a line above this build's line refuses the connect at the
/// line check, before any install, as newer and not retryable; nothing is
/// written.
#[tokio::test]
async fn a_database_at_a_newer_release_line_refuses_the_connect_before_any_install() {
    let database = TestDatabase::create().await;
    database
        .client()
        .execute(
            "UPDATE horsies_release_line SET settled_line = $1",
            &[&next_line().as_sql()],
        )
        .await
        .expect("move the stored line past this build's line");
    let before = baseline_rows(&database).await;

    let refused = connect_worker(database.url())
        .await
        .err()
        .expect("a newer line refuses the worker");

    assert!(
        matches!(
            &refused,
            ProcessConnectError::LineCheck(LineCheckError::Refused(ReleaseLineRefusal::Newer {
                stored: LineStage::Settled { line },
                own_line,
            })) if *line == next_line() && *own_line == RELEASE_LINE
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

/// An app handle that does not install is refused on an empty database as
/// not yet advanced (after its read under the install lock), retryable, and
/// creates nothing.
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
            ProcessConnectError::LineCheck(LineCheckError::Refused(
                ReleaseLineRefusal::NotYetAdvanced {
                    stored: StoredLine::NoSchema,
                    ..
                }
            ))
        ),
        "{refused:?}"
    );
    assert!(refused.is_retryable());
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
