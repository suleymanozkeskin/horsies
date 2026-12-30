//! Test support of the library's tests: the test databases with no schema
//! ([`database`]) and with the installed schema ([`installed_database`]), the statements of the tests ([`sql`]), the stored rows that
//! break their contract ([`broken_rows`]), the rules of a table where the
//! schema keeps them ([`schema_rules`]), the prepared database with its
//! partitions ([`classes_database`]), the core handle on
//! one of them, the terminal writes of seeds ([`terminal_writes`]), the
//! drains of the owed notices ([`owed_notices`]), the listener on the
//! doorbells of the claim routes ([`route_doorbells`]), the relay that holds
//! the answers of the server ([`reply_relay`]), the
//! capture of the `tracing` events of a test ([`log_capture`]), and the
//! telemetry of a worker under test ([`telemetry`]), and the record of the protocol
//! messages of a connection ([`wire_recorder`]). The test binary
//! allocates through [`allocator`], which counts the heap bytes of each
//! thread.

pub(crate) mod allocator;
pub(crate) mod broken_rows;
pub(crate) mod classes_database;
pub(crate) mod commit_waits;
mod database;
mod database_drop_tests;
pub(crate) mod gated_server;
mod installed_database;
pub(crate) mod isolation;
pub(crate) mod listening;
pub(crate) mod lock_waits;
mod log_capture;
pub(crate) mod notices;
pub(crate) mod overtaken;
pub(crate) mod owed_notices;
pub(crate) mod own_process;
pub(crate) mod partitions;
pub(crate) mod queue_plans;
pub(crate) mod reply_relay;
pub(crate) mod route_doorbells;
pub(crate) mod schema_rules;
pub(crate) mod silent_server;
pub(crate) mod sql;
pub(crate) mod stack;
pub(crate) mod task_send_fixture;
pub(crate) mod telemetry;
pub(crate) mod wire_recorder;

pub(crate) use database::{
    close_sessions_of, connect, copy_database, database_name_prefix, drop_database_now,
    is_generated_name, is_valid_prefix, proxied_url, resolve_server_url, server_address,
    server_url, with_database, TestDatabase, DATABASE_PREFIX_VARIABLE, DEFAULT_DATABASE_PREFIX,
    SERVER_URL_VARIABLE, TERMINATE_WAIT_MS,
};
pub(crate) use installed_database::{
    database_of_this_test, set_death_spans, set_settle_spans, PreparedDatabase,
};
pub(crate) use log_capture::{CapturedEvent, LogCapture};

/// The shell of the scripted children. A script reads and writes the socket
/// descriptor that the spawner appends (`>&"$0"`), and that descriptor can
/// have two digits. dash, the `/bin/sh` of Debian and Ubuntu, takes one
/// digit only in a redirection ("Bad fd number"); bash takes any.
pub(crate) const SCRIPT_SHELL: &str = "/bin/bash";

/// The registered workers of a copied fixture database started now: their rows
/// are as old as the prepared database.
pub(crate) const WORKERS_START_NOW_SQL: &str = "UPDATE perennial.perennial_workers \
     SET booted_at = perennial.perennial_now(), alive_at = perennial.perennial_now()";

/// The app key horizon of the tests' app configs: one day.
pub(crate) const TEST_KEY_HORIZON: crate::KeyHorizon = match crate::KeyHorizon::from_days(1) {
    Ok(horizon) => horizon,
    Err(_) => panic!("one day is a key horizon"),
};

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio_postgres::AsyncMessage;

use crate::broker::client_family::ClientFamily;
use crate::broker::core_rows::StatementLog;
use crate::broker::migrations::{install_schema_on, InstallLockPlan, InstallRan};
use crate::broker::pools::{CoreHandle, PoolProfile};
use crate::core::PostgresConfig;
use crate::db::{
    open_connection, parse_connection_url, ConnectPlan, ConnectPurpose, ConnectionEnvironment,
    WorkDeadline, DEFAULT_SOCKET_SETTINGS,
};

/// The time that a test gives one unit of work on a healthy test database.
pub(crate) const TEST_WORK_BOUND: Duration = Duration::from_secs(60);

/// The deadline of a unit of work in a test, from now.
pub(crate) fn test_deadline() -> WorkDeadline {
    WorkDeadline::caller_work(TEST_WORK_BOUND)
}

/// The sessions of the pool that [`migrated_pool`] returns.
const MIGRATED_POOL_CONNECTIONS: u32 = 5;

/// The database of the running test ([`database_of_this_test`]): a copy of
/// the test template holding the installed baseline schema. Every call in one
/// test gets the same database; it is dropped when the test's runtime shuts
/// down.
pub(crate) async fn migrated_pool() -> sql::TestPool {
    let database = database_of_this_test().await;
    sql::TestPoolOptions::new()
        .max_connections(MIGRATED_POOL_CONNECTIONS)
        .connect(database.url())
        .await
        .expect("connect the database of this test")
}

/// The URL of the database of the running test ([`migrated_pool`]).
pub(crate) async fn migrated_database_url() -> String {
    database_of_this_test().await.url().to_owned()
}

/// A core handle (producer pools) on the database of `url`. The caller
/// closes it ([`CoreHandle::close`]) before the database is dropped, or
/// leaves it to the forced drop at the end of the test.
pub(crate) fn core_handle(url: &str) -> CoreHandle {
    core_handle_with(&PostgresConfig::from_database_url(url))
}

/// A core handle (producer pools) with `config`, for a test that sets a
/// pool value. The caller closes it as for [`core_handle`].
pub(crate) fn core_handle_with(config: &PostgresConfig) -> CoreHandle {
    CoreHandle::open_with_environment(
        config,
        PoolProfile::Producer,
        ConnectionEnvironment::capture().expect("read the connection environment of the test"),
    )
    .expect("the statement layer accepts the test database URL")
}

/// Opens one direct connection to `url` whose server notices are collected
/// in arrival order (for example the plans that `auto_explain` sends with
/// `log_level = notice`). Its driver runs as a task of the current runtime
/// and ends with it. The driver hands a notice to the collector before it
/// reads the messages after it, so the notices of a statement are in the
/// list when the call of that statement returns.
///
/// # Panics
///
/// When the URL is refused or the server cannot be reached: the test cannot
/// run.
pub(crate) async fn connect_collecting_notices(
    url: &str,
) -> (tokio_postgres::Client, Arc<Mutex<Vec<String>>>) {
    let environment =
        ConnectionEnvironment::capture().expect("read the connection environment of the test");
    let settings = parse_connection_url(url, &environment)
        .unwrap_or_else(|error| panic!("the test database URL is refused: {error}"));
    let plan = ConnectPlan::load(
        &settings,
        &environment,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .unwrap_or_else(|error| panic!("the test connection plan does not load: {error}"));
    let (client, mut connection) = open_connection(&plan)
        .await
        .unwrap_or_else(|error| panic!("connecting to the test server failed: {error}"));
    let notices = Arc::new(Mutex::new(Vec::new()));
    let collected = Arc::clone(&notices);
    drop(tokio::spawn(async move {
        while let Some(Ok(message)) =
            std::future::poll_fn(|context| connection.poll_message(context)).await
        {
            match message {
                AsyncMessage::Notice(notice) => collected
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(notice.message().to_owned()),
                _ => {}
            }
        }
    }));
    (client, notices)
}

/// One notification: its channel and its payload.
pub(crate) type ReceivedNotice = (String, String);

/// Opens one direct connection to `url` that listens on each of `channels`
/// and hands each notification it receives to the returned receiver, in
/// arrival order. Its driver runs as a task of the current runtime and ends
/// with it. The LISTEN statements have returned when this returns.
///
/// # Panics
///
/// When the URL is refused, the server cannot be reached, or a LISTEN
/// fails: the test cannot run.
pub(crate) async fn listening_connection(
    url: &str,
    channels: &[&str],
) -> (
    tokio_postgres::Client,
    tokio::sync::mpsc::UnboundedReceiver<ReceivedNotice>,
) {
    let environment =
        ConnectionEnvironment::capture().expect("read the connection environment of the test");
    let settings = parse_connection_url(url, &environment)
        .unwrap_or_else(|error| panic!("the test database URL is refused: {error}"));
    let plan = ConnectPlan::load(
        &settings,
        &environment,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .unwrap_or_else(|error| panic!("the test connection plan does not load: {error}"));
    let (client, mut connection) = open_connection(&plan)
        .await
        .unwrap_or_else(|error| panic!("connecting to the test server failed: {error}"));
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    drop(tokio::spawn(async move {
        while let Some(Ok(message)) =
            std::future::poll_fn(|context| connection.poll_message(context)).await
        {
            match message {
                AsyncMessage::Notification(notification) => {
                    let _sent = sender.send((
                        notification.channel().to_owned(),
                        notification.payload().to_owned(),
                    ));
                }
                _ => {}
            }
        }
    }));
    for channel in channels {
        client
            .batch_execute(&format!("LISTEN \"{channel}\""))
            .await
            .unwrap_or_else(|error| panic!("LISTEN {channel}: {error}"));
    }
    (client, receiver)
}

/// The server error of a statement that raises SQLSTATE `code` with the
/// primary message `message`, on the test database of this test. `code` is
/// five characters of `[0-9A-Z]` and `message` holds no quote.
///
/// # Panics
///
/// When the server does not raise: the test cannot run.
pub(crate) async fn raised_server_error(
    code: &str,
    message: &str,
) -> tokio_postgres::error::DbError {
    let database = TestDatabase::create_empty().await;
    let pool = sql::TestPool::connect(database.url())
        .await
        .expect("connect the empty test database");
    let refused = sql::raw_sql(&format!(
        "DO $$ BEGIN RAISE EXCEPTION '{message}' USING ERRCODE = '{code}'; END $$"
    ))
    .execute(&pool)
    .await
    .expect_err("the server raises the SQLSTATE");
    let error = refused
        .as_database_error()
        .expect("the refusal is a server error")
        .clone();
    pool.close().await;
    database.drop().await;
    error
}

/// Sets the nesting depth of the workflow run `run`, which has no parent, so
/// that a test needs no chain of parents. The schema binds a depth to a parent:
/// the database of the test loses that rule (a second call finds it lifted).
pub(crate) async fn set_run_depth(client: &tokio_postgres::Client, run: uuid::Uuid, depth: i16) {
    broken_rows::lift_checks(
        client,
        "perennial_workflow_runs",
        &["perennial_workflow_runs_parent_shape"],
    )
    .await;
    let updated = client
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET depth = $2 WHERE id = $1",
            &[&run, &depth],
        )
        .await
        .expect("set the depth of the run");
    assert_eq!(updated, 1, "the run {run}");
}

/// Moves the client clock (its deadlines and its timers) `by` ahead, with no
/// real wait. The clock of the server stays. For a test with a runtime of one
/// thread.
pub(crate) async fn pass_time(by: std::time::Duration) {
    /// Starts the clock again, also when the future that moves it is dropped.
    struct StandingClock;
    impl Drop for StandingClock {
        fn drop(&mut self) {
            tokio::time::resume();
        }
    }
    tokio::time::pause();
    let _standing = StandingClock;
    tokio::time::advance(by).await;
}

/// Installs the baseline schema into the template of this process: the
/// statement-layer install for the Rust client, then the handle is closed so
/// that the template has no session left.
async fn install_template(url: &str) {
    let handle = core_handle(url);
    let open = handle
        .pools()
        .expect("the statement layer accepts the template URL");
    install_schema_on(
        open.pools().session_work(),
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .map(|_ran: InstallRan| ())
    .expect("install the schema into the test template");
    drop(open);
    let _closed = handle.close().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_url_requires_perennial_test_database_url_and_ignores_legacy_variables() {
        assert_eq!(SERVER_URL_VARIABLE, "PERENNIAL_TEST_DATABASE_URL");

        let only_legacy = |name: &str| match name {
            "DATABASE_URL" => Some("postgresql://postgres:pw@db-a:5432/prod".to_owned()),
            "HORSES_E2E_DB_URL" => Some("postgresql://postgres:pw@db-b:5432/old".to_owned()),
            "PERENNIAL_TEST_DATABASE_URL_DIRECT" => {
                Some("postgresql://postgres:pw@db-c:15432/direct".to_owned())
            }
            "DB_PASSWORD" => Some("secret".to_owned()),
            _ => None,
        };
        let Err(missing) = resolve_server_url(only_legacy) else {
            panic!("legacy variables must not satisfy server_url");
        };
        assert!(
            missing.contains(SERVER_URL_VARIABLE),
            "missing message should name {SERVER_URL_VARIABLE}: {missing}"
        );

        let empty = |name: &str| match name {
            "PERENNIAL_TEST_DATABASE_URL" => Some("   ".to_owned()),
            "DATABASE_URL" => Some("postgresql://postgres:pw@db-a:5432/prod".to_owned()),
            _ => None,
        };
        let Err(blank) = resolve_server_url(empty) else {
            panic!("blank PERENNIAL_TEST_DATABASE_URL must fail closed");
        };
        assert!(
            blank.contains(SERVER_URL_VARIABLE),
            "blank message should name {SERVER_URL_VARIABLE}: {blank}"
        );

        let configured = |name: &str| match name {
            "PERENNIAL_TEST_DATABASE_URL" => {
                Some("postgresql://postgres:pw@disposable:5432/perennial".to_owned())
            }
            "DATABASE_URL" => Some("postgresql://postgres:pw@prod:5432/prod".to_owned()),
            _ => None,
        };
        assert_eq!(
            resolve_server_url(configured),
            Ok("postgresql://postgres:pw@disposable:5432/perennial".to_owned())
        );
    }

    #[test]
    fn the_prefix_rule_is_python_s() {
        for valid in ["perennial_test_", "pyexit_", "a_", "rs_run_2_"] {
            assert!(is_valid_prefix(valid), "{valid}");
        }
        for invalid in [
            "",
            "_",
            "Perennial_",
            "perennial",
            "9run_",
            "run-1_",
            "abcdefghijklmnopqrstuvwxy_",
        ] {
            assert!(!is_valid_prefix(invalid), "{invalid}");
        }
        assert!(is_valid_prefix("abcdefghijklmnopqrstuvw_"));
        assert_eq!(DEFAULT_DATABASE_PREFIX, "perennial_test_");
        assert_eq!(DATABASE_PREFIX_VARIABLE, "PERENNIAL_TEST_DATABASE_PREFIX");
    }

    #[test]
    fn only_generated_names_of_the_prefix_are_swept() {
        let hex = "0123456789abcdef0123456789abcdef";
        assert!(is_generated_name(
            &format!("perennial_test_rs_{hex}"),
            "perennial_test_"
        ));
        assert!(is_generated_name(
            &format!("perennial_test_rstpl_{hex}"),
            "perennial_test_"
        ));
        for other in [
            format!("perennial_test_{hex}"),
            format!("perennial_test_iso_{hex}"),
            format!("pyexit_rs_{hex}"),
            format!("perennial_test_rs_{}", &hex[..31]),
            format!("perennial_test_rs_{}", hex.to_uppercase()),
            "perennial-core".to_owned(),
        ] {
            assert!(!is_generated_name(&other, "perennial_test_"), "{other}");
        }
    }

    #[test]
    fn a_url_changes_only_its_database() {
        assert_eq!(
            with_database("postgresql://u:p@host:5432/base", "other"),
            "postgresql://u:p@host:5432/other"
        );
        assert_eq!(
            with_database("postgresql://u:p@host/base?sslmode=disable", "other"),
            "postgresql://u:p@host/other?sslmode=disable"
        );
        assert_eq!(
            with_database("postgresql://u:p@host", "other"),
            "postgresql://u:p@host/other"
        );
    }

    #[test]
    fn a_proxied_url_uses_the_proxy_address_and_disables_ssl() {
        let proxy: std::net::SocketAddr = "127.0.0.1:4321".parse().expect("a socket address");
        assert_eq!(
            proxied_url("postgresql://u:p@host:5432/base", proxy),
            "postgresql://u:p@127.0.0.1:4321/base?sslmode=disable"
        );
        assert_eq!(
            proxied_url(
                "postgresql://u@host/base?sslmode=require&application_name=x",
                proxy
            ),
            "postgresql://u@127.0.0.1:4321/base?application_name=x&sslmode=disable"
        );
        assert_eq!(
            proxied_url("postgresql://host/base", proxy),
            "postgresql://127.0.0.1:4321/base?sslmode=disable"
        );
    }

    /// A copied database holds the installed schema and the Rust family; the
    /// shutdown of its test runtime drops it.
    #[test]
    fn a_copied_database_is_installed_and_dropped_with_its_runtime() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        let name = runtime.block_on(async {
            let database = TestDatabase::create().await;
            let row = database
                .client()
                .query_one(
                    "SELECT (SELECT family FROM perennial.perennial_client_family), \
                            (SELECT max(version) FROM perennial.perennial_migrations)",
                    &[],
                )
                .await
                .expect("read the installed schema");
            let family: String = row.get(0);
            let version: i64 = row.get(1);
            assert_eq!(family, "RUST");
            assert_eq!(
                version,
                crate::broker::migrations::expected_schema_version()
            );
            assert!(database.name().starts_with(&database_name_prefix()));
            database.name().to_owned()
        });
        drop(runtime);

        let check = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("check runtime");
        let exists = check.block_on(async {
            let admin = connect(&with_database(&server_url(), "postgres")).await;
            let row = admin
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)",
                    &[&name],
                )
                .await
                .expect("look the database up");
            row.get::<_, bool>(0)
        });
        assert!(!exists, "{name} is left after its runtime shut down");
    }

    /// Every call in one test runtime gets the same database; another
    /// runtime gets another one.
    #[test]
    fn each_test_runtime_has_one_database() {
        let first_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("first runtime");
        let (first, again) = first_runtime.block_on(async {
            let first = database_of_this_test().await.url().to_owned();
            let again = tokio::spawn(async { database_of_this_test().await.url().to_owned() })
                .await
                .expect("spawned lookup");
            (first, again)
        });
        drop(first_runtime);
        assert_eq!(first, again);

        let second_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("second runtime");
        let second =
            second_runtime.block_on(async { database_of_this_test().await.url().to_owned() });
        drop(second_runtime);
        assert_ne!(first, second);
    }

    /// An empty database has no Perennial table; the explicit drop removes it
    /// while another session is still open on it.
    #[tokio::test]
    async fn an_empty_database_has_no_schema_and_drops_on_request() {
        let database = TestDatabase::create_empty().await;
        let row = database
            .client()
            .query_one(
                "SELECT to_regclass('perennial.perennial_migrations') IS NULL",
                &[],
            )
            .await
            .expect("read the catalog");
        assert!(row.get::<_, bool>(0));
        let name = database.name().to_owned();
        let other_session = database.connect().await;
        database.drop().await;
        drop(other_session);

        let admin = connect(&with_database(&server_url(), "postgres")).await;
        let row = admin
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)",
                &[&name],
            )
            .await
            .expect("look the database up");
        assert!(!row.get::<_, bool>(0));
    }
}
