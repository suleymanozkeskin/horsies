//! The schema install of the app (`Horsies::install_schema` and its blocking
//! form) on PostgreSQL: one test per answer, and the database ping, which
//! runs no schema statement.
//!
//! Each test that reaches a database runs on one of its own
//! (`core/src/test_support/database.rs`): an empty one, or a copy of the test
//! template (the installed schema, Rust family, settled at this build's
//! release line). One test uses an address where no server listens.

#![cfg(feature = "tokio-postgres")]

use horsies::{
    AppConfig, DatabaseErrorCode, DatabaseOperationError, Horsies, SchemaInstall, SchemaMode,
};
use horsies_core::{expected_schema_version, PostgresBroker, RELEASE_LINE};

/// The test databases of the core.
#[allow(dead_code)]
#[path = "../../../../core/src/test_support/database.rs"]
mod test_database;

use test_database::TestDatabase;

/// A database URL with nothing listening on its port.
const UNREACHABLE_URL: &str = "postgresql://horsies@127.0.0.1:1/horsies";

/// The release line of this build as its stored SQL value.
fn own_line() -> i32 {
    i32::from(RELEASE_LINE.get())
}

/// Installs the schema into a test template through the public API, with
/// the Rust client family.
async fn install_template(url: &str) {
    let broker = PostgresBroker::connect(url, horsies_core::ClientFamily::Rust)
        .await
        .expect("connect the template broker");
    broker
        .migrate()
        .await
        .expect("install the schema into the test template");
    broker.close().await;
}

/// An app on the database of `url` in the schema mode `mode`. No I/O.
fn app_on(url: &str, mode: SchemaMode) -> Horsies {
    Horsies::with_schema_mode(
        AppConfig::from_database_url(
            url,
            horsies::OutageTolerance::none(),
            horsies::KeyHorizon::from_days(1).expect("one day is a key horizon"),
        ),
        mode,
    )
    .expect("the app")
}

/// The count of the horsies tables of the database of `database`.
async fn horsies_tables(database: &TestDatabase) -> i64 {
    database
        .client()
        .query_one(
            "SELECT count(*) FROM pg_tables WHERE tablename LIKE 'horsies\\_%'",
            &[],
        )
        .await
        .expect("count the horsies tables")
        .get(0)
}

/// The answer of `install_schema` of a new installing app on the database
/// of `url`.
async fn install_once(url: &str) -> Result<SchemaInstall, DatabaseOperationError> {
    app_on(url, SchemaMode::MigrateAndValidate)
        .install_schema()
        .await
}

/// Settles the stored release line of `database` at `line`.
async fn settle_at(database: &TestDatabase, line: i32) {
    let _moved = database
        .client()
        .execute(
            "UPDATE horsies_release_line SET settled_line = $1",
            &[&line],
        )
        .await
        .expect("settle the stored release line");
}

/// On an empty database the install call installs the chain and settles
/// this build's release line; a second call answers the same.
#[tokio::test]
async fn an_install_on_an_empty_database_is_installed_at_the_build_line() {
    let database = TestDatabase::create_empty().await;
    let app = app_on(database.url(), SchemaMode::MigrateAndValidate);

    let first = app.install_schema().await;
    let second = app.install_schema().await;
    let row = database
        .client()
        .query_one("SELECT state, settled_line FROM horsies_release_line", &[])
        .await
        .expect("the install wrote the release line row");
    let stored: (String, i32) = (row.get(0), row.get(1));
    database.drop().await;

    let installed = SchemaInstall::Installed {
        version: expected_schema_version(),
    };
    for answered in [first, second] {
        match answered {
            Ok(answer) => assert_eq!(answer, installed),
            Err(error) => panic!("the install on an empty database: {error}"),
        }
    }
    assert_eq!(stored, ("SETTLED".to_owned(), own_line()));
}

/// An app that does not install answers not run on an installed database
/// at this build's release line.
#[tokio::test]
async fn an_observing_install_on_an_installed_database_is_not_run() {
    let database = TestDatabase::create().await;
    let mut answers = Vec::new();
    for mode in [SchemaMode::ObserveOnly, SchemaMode::AssumeInitialized] {
        answers.push((mode, app_on(database.url(), mode).install_schema().await));
    }
    database.drop().await;

    for (mode, answered) in answers {
        assert!(
            matches!(answered, Ok(SchemaInstall::NotRun)),
            "{mode:?}: {answered:?}"
        );
    }
}

/// The blocking form answers as the async call, on a thread that runs no
/// tokio runtime; on a runtime thread it runs nothing and answers
/// `ASYNC_CONTEXT`.
#[tokio::test]
async fn the_blocking_install_answers_off_a_runtime_and_refuses_on_one() {
    let database = TestDatabase::create_empty().await;
    let url = database.url().to_owned();
    let on_the_runtime = app_on(&url, SchemaMode::MigrateAndValidate)
        .blocking()
        .install_schema();
    let joined = tokio::task::spawn_blocking(move || {
        std::thread::spawn(move || {
            app_on(&url, SchemaMode::MigrateAndValidate)
                .blocking()
                .install_schema()
        })
        .join()
    })
    .await
    .expect("the thread of the blocking call is joined");
    let off_the_runtime = match joined {
        Ok(answer) => answer,
        Err(panic) => std::panic::resume_unwind(panic),
    };
    database.drop().await;

    match on_the_runtime {
        Err(error) => assert_eq!(error.code(), DatabaseErrorCode::AsyncContext),
        Ok(answer) => panic!("a blocking call on a runtime thread runs nothing: {answer:?}"),
    }
    match off_the_runtime {
        Ok(answer) => assert_eq!(
            answer,
            SchemaInstall::Installed {
                version: expected_schema_version(),
            }
        ),
        Err(error) => panic!("the blocking install off the runtime: {error}"),
    }
}

/// An app that does not install runs no schema statement: on an empty
/// database the release line read finds no schema, the call is
/// `RELEASE_LINE_NOT_YET_ADVANCED`, and the database stays empty.
#[tokio::test]
async fn an_observing_install_on_an_empty_database_is_not_yet_advanced() {
    let database = TestDatabase::create_empty().await;
    let answered = app_on(database.url(), SchemaMode::ObserveOnly)
        .install_schema()
        .await;
    let tables = horsies_tables(&database).await;
    database.drop().await;

    match answered {
        Err(DatabaseOperationError::ReleaseLineNotYetAdvanced {
            stored, own_line, ..
        }) => {
            assert_eq!(stored, horsies_core::StoredLine::NoSchema);
            assert_eq!(own_line, RELEASE_LINE);
        }
        other => panic!("expected RELEASE_LINE_NOT_YET_ADVANCED, got {other:?}"),
    }
    assert_eq!(tables, 0);
}

/// A database settled at the line below this build's line does not admit
/// it yet: `RELEASE_LINE_NOT_YET_ADVANCED`, retryable, nothing written.
#[tokio::test]
async fn an_install_on_an_older_line_is_not_yet_advanced() {
    let database = TestDatabase::create().await;
    settle_at(&database, own_line() - 1).await;
    let answered = install_once(database.url()).await;
    database.drop().await;

    match answered {
        Err(error @ DatabaseOperationError::ReleaseLineNotYetAdvanced { .. }) => {
            assert_eq!(error.code(), DatabaseErrorCode::ReleaseLineNotYetAdvanced);
            assert!(error.retryable());
        }
        other => panic!("expected RELEASE_LINE_NOT_YET_ADVANCED, got {other:?}"),
    }
}

/// A database settled at the line above this build's line is newer:
/// `RELEASE_LINE_NEWER`, not retryable, nothing written.
#[tokio::test]
async fn an_install_on_a_newer_line_is_newer() {
    let database = TestDatabase::create().await;
    settle_at(&database, own_line() + 1).await;
    let answered = install_once(database.url()).await;
    database.drop().await;

    match answered {
        Err(error @ DatabaseOperationError::ReleaseLineNewer { .. }) => {
            assert_eq!(error.code(), DatabaseErrorCode::ReleaseLineNewer);
            assert!(!error.retryable());
        }
        other => panic!("expected RELEASE_LINE_NEWER, got {other:?}"),
    }
}

/// While an advance away from this build's line migrates, the install is
/// superseded: `RELEASE_LINE_SUPERSEDED` with the line of the advance, not
/// retryable, nothing written.
#[tokio::test]
async fn an_install_during_an_advance_away_from_the_build_line_is_superseded() {
    let database = TestDatabase::create().await;
    let next = own_line() + 1;
    let mut client = database.connect().await;
    let requested: String = client
        .query_one(
            "SELECT outcome FROM horsies_request_line_advance($1, $2, 'install test')",
            &[&own_line(), &next],
        )
        .await
        .expect("request the advance past this build's line")
        .get(0);
    assert_eq!(requested, "REQUESTED");
    let transition = client
        .transaction()
        .await
        .expect("begin the start of the advance migrations");
    transition
        .batch_execute("SET LOCAL lock_timeout = '10s'")
        .await
        .expect("bound the lock wait of the transition");
    let began: String = transition
        .query_one("SELECT horsies_begin_line_migration($1)", &[&next])
        .await
        .expect("start the advance migrations")
        .get(0);
    assert_eq!(began, "MIGRATING");
    transition
        .commit()
        .await
        .expect("commit the start of the advance migrations");
    drop(client);

    let answered = install_once(database.url()).await;
    database.drop().await;

    match answered {
        Err(error @ DatabaseOperationError::ReleaseLineSuperseded { .. }) => {
            assert_eq!(error.code(), DatabaseErrorCode::ReleaseLineSuperseded);
            assert!(!error.retryable());
            match error {
                DatabaseOperationError::ReleaseLineSuperseded {
                    own_line, to_line, ..
                } => {
                    assert_eq!(own_line, RELEASE_LINE);
                    assert_eq!(i32::from(to_line.get()), next);
                }
                other => panic!("expected RELEASE_LINE_SUPERSEDED, got {other:?}"),
            }
        }
        other => panic!("expected RELEASE_LINE_SUPERSEDED, got {other:?}"),
    }
}

/// A database that cannot be reached is `SCHEMA_INIT_FAILED`, retryable:
/// the connect of the step failed, and nothing ran on a database.
#[tokio::test]
async fn an_install_that_cannot_reach_the_database_is_schema_init_failed() {
    match install_once(UNREACHABLE_URL).await {
        Err(error @ DatabaseOperationError::OperationFailed { .. }) => {
            assert_eq!(error.code(), DatabaseErrorCode::SchemaInitFailed);
            assert!(error.retryable(), "{error}");
        }
        other => panic!("expected SCHEMA_INIT_FAILED, got {other:?}"),
    }
}

/// The database ping is a probe: on an empty database it answers, and the
/// database stays empty (no install, no release line read).
#[tokio::test]
async fn the_database_ping_runs_no_schema_statement() {
    let database = TestDatabase::create_empty().await;
    let app = app_on(database.url(), SchemaMode::MigrateAndValidate);
    let ping = app.ping_database().await;
    let tables = horsies_tables(&database).await;
    database.drop().await;

    match ping {
        Ok(answer) => assert!(answer.latency_ms >= 0.0, "{answer:?}"),
        Err(error) => panic!("the ping of an empty database: {error}"),
    }
    assert_eq!(tables, 0);
}
