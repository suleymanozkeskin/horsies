//! Test support of the library's tests: the test databases
//! ([`database`]), the statements of the tests ([`sql`]), the core handle on
//! one of them, the terminal writes of seeds ([`terminal_writes`]), the
//! drains of the owed notices ([`owed_notices`]), the
//! capture of the `tracing` events of a test ([`log_capture`]), and the
//! child spec source of the workflow tests ([`child_specs`]), and the
//! telemetry of a worker under test ([`telemetry`]). The test binary
//! allocates through [`allocator`], which counts the heap bytes of each
//! thread.

pub(crate) mod allocator;
pub(crate) mod child_specs;
pub(crate) mod commit_waits;
mod database;
pub(crate) mod history;
mod log_capture;
pub(crate) mod owed_notices;
pub(crate) mod sql;
pub(crate) mod start_stand_ins;
pub(crate) mod telemetry;
pub(crate) mod terminal_writes;

pub(crate) use database::{
    connect, database_name_prefix, database_of_this_test, is_generated_name, is_valid_prefix,
    new_test_database_name, resolve_server_url, server_url, with_database, TestDatabase,
    DATABASE_PREFIX_VARIABLE, DEFAULT_DATABASE_PREFIX, SERVER_URL_VARIABLE,
};
pub(crate) use log_capture::{CapturedEvent, LogCapture};

/// The shell of the scripted children. A script reads and writes the socket
/// descriptor that the spawner appends (`>&"$0"`), and that descriptor can
/// have two digits. dash, the `/bin/sh` of Debian and Ubuntu, takes one
/// digit only in a redirection ("Bad fd number"); bash takes any.
pub(crate) const SCRIPT_SHELL: &str = "/bin/bash";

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
use crate::broker::migrations::{install_schema_on, InstallLockPlan};
use crate::broker::pools::{core_pool_for_test_url, CoreHandle, PoolProfile};
use crate::core::history::maintenance::coverage::{
    ensure_partition_coverage_in_pool, CoverageOutcome,
};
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

/// The lock wait of a release line transition in a test, as the operator
/// command bounds it: the transition waits for no other session in these
/// tests, and a wait past it fails the test.
const TRANSITION_LOCK_WAIT_SQL: &str = "SET LOCAL lock_timeout = '10s'";

/// Requests the advance from this build's release line to the next on
/// `pool`, with no holder: an abandoned request until a session holds the
/// advance holder lock ([`hold_the_advance`]). Returns the next line.
///
/// # Panics
///
/// When the request fails or answers another outcome: the test cannot run.
pub(crate) async fn request_advance_past_this_build(
    pool: &sql::TestPool,
) -> crate::broker::release_line::ReleaseLine {
    let own = crate::broker::release_line::RELEASE_LINE.as_sql();
    let requested: String = sql::query_scalar(
        "SELECT outcome FROM horsies_request_line_advance($1, $1 + 1, 'release line test')",
    )
    .bind(own)
    .fetch_one(pool)
    .await
    .expect("request the advance past this build's line");
    assert_eq!(requested, "REQUESTED");
    crate::broker::release_line::ReleaseLine::from_stored(own + 1)
        .expect("the line after this build's line is a line")
}

/// A session of the database of `url` that holds the advance holder lock
/// (`horsies_release_line_advance_key()`), as a running advance does, until
/// the returned client is dropped.
///
/// # Panics
///
/// When the lock cannot be taken: the test cannot run.
pub(crate) async fn hold_the_advance(url: &str) -> tokio_postgres::Client {
    let holder = connect(url).await;
    let taken: bool = holder
        .query_one(
            "SELECT pg_try_advisory_lock(horsies_release_line_advance_key())",
            &[],
        )
        .await
        .expect("try the advance holder lock")
        .get(0);
    assert!(taken, "no other session holds the advance holder lock");
    holder
}

/// Moves the database of `pool` from this build's release line to the next
/// line, through `MIGRATING`: a request, then the start of the advance
/// migrations in a transaction with a bounded lock wait. From then on the
/// fence refuses every write of this build with `HR001`.
///
/// # Panics
///
/// When a statement fails or answers another outcome: the test cannot run.
pub(crate) async fn begin_advance_past_this_build(pool: &sql::TestPool) {
    let next = request_advance_past_this_build(pool).await;
    begin_requested_advance(pool, next).await;
}

/// Starts the advance migrations of the requested advance to `to` on
/// `pool` ([`request_advance_past_this_build`]): `MIGRATING`, in a
/// transaction with a bounded lock wait. From then on the fence refuses
/// every write of this build with `HR001`.
///
/// # Panics
///
/// When a statement fails or answers another outcome: the test cannot run.
pub(crate) async fn begin_requested_advance(
    pool: &sql::TestPool,
    to: crate::broker::release_line::ReleaseLine,
) {
    let next = to.as_sql();
    let mut transaction = pool.begin().await.expect("begin the transition");
    let _bounded = sql::query(TRANSITION_LOCK_WAIT_SQL)
        .execute(&mut transaction)
        .await
        .expect("bound the lock wait of the transition");
    let began: String = sql::query_scalar("SELECT horsies_begin_line_migration($1)")
        .bind(next)
        .fetch_one(&mut transaction)
        .await
        .expect("start the advance migrations");
    assert_eq!(began, "MIGRATING");
    transaction
        .commit()
        .await
        .expect("commit the start of the advance migrations");
}

/// The statements that leave the stored stage `MIGRATING` from the line
/// before this build's line to this line, and the fence naming that stage.
fn migrating_to_this_build_statements() -> String {
    let from = crate::broker::release_line::RELEASE_LINE.as_sql() - 1;
    assert!(from >= 1, "this build's line is 1; no older line exists");
    format!(
        "UPDATE horsies_release_line \
         SET state = 'MIGRATING', settled_line = {from}, target_line = {own}, \
             requested_at = now(), requested_by = 'release line test', migrating_at = now();
         SELECT horsies_release_line_fence_migrating({from}, {own});",
        own = crate::broker::release_line::RELEASE_LINE.as_sql(),
    )
}

/// The statement that records a refused migration of the advance to this
/// build's line: version 1024, SQLSTATE `23505`, the text `a test refusal`.
const RECORD_THE_REFUSED_MIGRATION_SQL: &str =
    "SELECT horsies_record_line_migration_failure($1, 1024, '23505', 'a test refusal')";

/// The database of `pool` as an advance from the line before this build's
/// line to this line that migrates: the stored stage is `MIGRATING`, and the
/// fence admits no line (this build's line answers `55H02`) and names that
/// stage (`horsies_release_line_fence_migrating`), as
/// `horsies_begin_line_migration` leaves it.
pub(crate) async fn migrating_to_this_build_behind_the_fence(pool: &sql::TestPool) {
    sql::raw_sql(&migrating_to_this_build_statements())
        .execute(pool)
        .await
        .expect("move the stored line to MIGRATING to this build's line");
}

/// Records a refused migration of the advance to this build's line on
/// `pool`: version 1024, SQLSTATE `23505`, the text `a test refusal`.
pub(crate) async fn record_the_refused_migration(pool: &sql::TestPool) {
    let recorded: String = sql::query_scalar(RECORD_THE_REFUSED_MIGRATION_SQL)
        .bind(crate::broker::release_line::RELEASE_LINE.as_sql())
        .fetch_one(pool)
        .await
        .expect("record a refused migration");
    assert_eq!(recorded, "RECORDED");
}

/// [`migrating_to_this_build_behind_the_fence`] and
/// [`record_the_refused_migration`] in one transaction: no reader sees the
/// advance migrating with no record.
pub(crate) async fn migrating_to_this_build_with_the_refused_migration_recorded(
    pool: &sql::TestPool,
) {
    let mut transaction = pool.begin().await.expect("begin the transition");
    sql::raw_sql(&migrating_to_this_build_statements())
        .execute(&mut transaction)
        .await
        .expect("move the stored line to MIGRATING to this build's line");
    let recorded: String = sql::query_scalar(RECORD_THE_REFUSED_MIGRATION_SQL)
        .bind(crate::broker::release_line::RELEASE_LINE.as_sql())
        .fetch_one(&mut transaction)
        .await
        .expect("record a refused migration");
    assert_eq!(recorded, "RECORDED");
    transaction
        .commit()
        .await
        .expect("commit the migrating line with its record");
}

/// The sessions of the pool that [`migrated_pool`] returns.
const MIGRATED_POOL_CONNECTIONS: u32 = 5;

/// The history horizon (days) and the heartbeat horizon (hours) of the
/// coverage pass of [`migrated_pool`].
pub(crate) const MIGRATED_HISTORY_DAYS: u32 = 2;
pub(crate) const MIGRATED_HEARTBEAT_HOURS: u32 = 2;

/// The database of the running test ([`database_of_this_test`]): a copy of
/// the test template, with one coverage pass at the first call in the test
/// (history leaves for two days, heartbeat leaves for two hours, on the core
/// pool, as a worker's pass). Every call in one test gets the same database;
/// it is dropped when the test's runtime shuts down.
pub(crate) async fn migrated_pool() -> sql::TestPool {
    let database = database_of_this_test().await;
    let pool = sql::TestPoolOptions::new()
        .max_connections(MIGRATED_POOL_CONNECTIONS)
        .connect(database.url())
        .await
        .expect("connect the database of this test");
    let _covered = database
        .setup()
        .get_or_init(|| cover_partitions(database.url()))
        .await;
    pool
}

/// The URL of the database of the running test ([`migrated_pool`]), after
/// its coverage pass.
pub(crate) async fn migrated_database_url() -> String {
    migrated_pool().await.close().await;
    database_of_this_test().await.url().to_owned()
}

/// One coverage pass on a core pool of `url`.
pub(crate) async fn cover_partitions(url: &str) {
    let core = core_pool_for_test_url(url);
    let coverage = ensure_partition_coverage_in_pool(
        &core,
        StatementLog::Off,
        MIGRATED_HISTORY_DAYS,
        MIGRATED_HEARTBEAT_HOURS,
        &[],
    )
    .await
    .expect("partition coverage of the test database");
    core.close();
    assert!(
        matches!(coverage, CoverageOutcome::Ensured(_)),
        "partition coverage of the test database: {coverage:?}"
    );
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
    let pool = migrated_pool().await;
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
    error
}

/// Installs the schema into the template of this process: the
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
        crate::broker::migrations::InstallLineRule::FirstOperation(
            crate::broker::release_line::LineRole::Other,
        ),
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .map(|_ran: crate::broker::migrations::InstallRan| ())
    .expect("install the schema into the test template");
    drop(open);
    let _closed = handle.close().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_url_requires_horsies_test_database_url_and_ignores_legacy_variables() {
        assert_eq!(SERVER_URL_VARIABLE, "HORSIES_TEST_DATABASE_URL");

        let only_legacy = |name: &str| match name {
            "DATABASE_URL" => Some("postgresql://postgres:pw@db-a:5432/prod".to_owned()),
            "HORSES_E2E_DB_URL" => Some("postgresql://postgres:pw@db-b:5432/old".to_owned()),
            "HORSIES_TEST_DATABASE_URL_DIRECT" => {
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
            "HORSIES_TEST_DATABASE_URL" => Some("   ".to_owned()),
            "DATABASE_URL" => Some("postgresql://postgres:pw@db-a:5432/prod".to_owned()),
            _ => None,
        };
        let Err(blank) = resolve_server_url(empty) else {
            panic!("blank HORSIES_TEST_DATABASE_URL must fail closed");
        };
        assert!(
            blank.contains(SERVER_URL_VARIABLE),
            "blank message should name {SERVER_URL_VARIABLE}: {blank}"
        );

        let configured = |name: &str| match name {
            "HORSIES_TEST_DATABASE_URL" => {
                Some("postgresql://postgres:pw@disposable:5432/horsies".to_owned())
            }
            "DATABASE_URL" => Some("postgresql://postgres:pw@prod:5432/prod".to_owned()),
            _ => None,
        };
        assert_eq!(
            resolve_server_url(configured),
            Ok("postgresql://postgres:pw@disposable:5432/horsies".to_owned())
        );
    }

    #[test]
    fn the_prefix_rule_is_python_s() {
        for valid in ["horsies_test_", "pyexit_", "a_", "rs_run_2_"] {
            assert!(is_valid_prefix(valid), "{valid}");
        }
        for invalid in [
            "",
            "_",
            "Horsies_",
            "horsies",
            "9run_",
            "run-1_",
            "abcdefghijklmnopqrstuvwxy_",
        ] {
            assert!(!is_valid_prefix(invalid), "{invalid}");
        }
        assert!(is_valid_prefix("abcdefghijklmnopqrstuvw_"));
        assert_eq!(DEFAULT_DATABASE_PREFIX, "horsies_test_");
        assert_eq!(DATABASE_PREFIX_VARIABLE, "HORSIES_TEST_DATABASE_PREFIX");
    }

    #[test]
    fn only_generated_names_of_the_prefix_are_swept() {
        let hex = "0123456789abcdef0123456789abcdef";
        assert!(is_generated_name(
            &format!("horsies_test_rs_{hex}"),
            "horsies_test_"
        ));
        assert!(is_generated_name(
            &format!("horsies_test_rstpl_{hex}"),
            "horsies_test_"
        ));
        for other in [
            format!("horsies_test_{hex}"),
            format!("horsies_test_iso_{hex}"),
            format!("pyexit_rs_{hex}"),
            format!("horsies_test_rs_{}", &hex[..31]),
            format!("horsies_test_rs_{}", hex.to_uppercase()),
            "horsies-core".to_owned(),
        ] {
            assert!(!is_generated_name(&other, "horsies_test_"), "{other}");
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
                    "SELECT (SELECT family FROM horsies_client_family), \
                            (SELECT max(version) FROM horsies_migrations)",
                    &[],
                )
                .await
                .expect("read the installed schema");
            let family: String = row.get(0);
            let version: i64 = row.get(1);
            assert_eq!(family, "RUST");
            assert_eq!(version, crate::broker::expected_schema_version());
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

    /// An empty database has no horsies table; the explicit drop removes it
    /// while another session is still open on it.
    #[tokio::test]
    async fn an_empty_database_has_no_schema_and_drops_on_request() {
        let database = TestDatabase::create_empty().await;
        let row = database
            .client()
            .query_one("SELECT to_regclass('horsies_migrations') IS NULL", &[])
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
