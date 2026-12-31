//! Statement layer against a live PostgreSQL.
//!
//! `PERENNIAL_TEST_DATABASE_URL` names the server; each test creates its own
//! empty database through the core's test support
//! (`src/test_support/database.rs`) and drops it at the end. The PgBouncer
//! tests are ignored unless the feature `pgbouncer-fixture-tests` is on; they
//! read their URLs from `PERENNIAL_TEST_DATABASE_URL_STATEMENT` (a pool in
//! statement mode) and `PERENNIAL_TEST_DATABASE_URL_TRANSACTION` (transaction
//! mode with `max_prepared_statements = 0`). The `rust-pgbouncer` job of
//! `.github/workflows/tests-full.yml` runs them on the fixture of
//! `clients/python/tests/fixtures/pgbouncer/`.
//!
//! The synchronous-standby tests are ignored unless the feature
//! `sync-standby-fixture-tests` is on; they read their URL from
//! `PERENNIAL_TEST_DATABASE_URL_SYNC_STANDBY`: a server whose
//! `synchronous_standby_names` names a standby that is not connected, so
//! every commit with `synchronous_commit = on` waits for it.

use crate::test_database;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;
use tokio::task::JoinHandle;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{IsNull, ToSql, Type};
use tokio_postgres::Client;
use uuid::Uuid;

use perennial_core::client::SqlStateOf;
use perennial_core::db::{
    open_connection, parse_connection_url, AbortedBy, ChannelName, CheckoutClass, CheckoutFailure,
    ConnectFailure, ConnectPlan, ConnectPurpose, ConnectionAge, ConnectionEnvironment, CorePool,
    DatabasePassword, DiscardReason, EnvironmentPassword, FailedTransactionOutcome, HomeDirectory,
    IdleClose, IdlePing, IsolationLevel, Listener, ListenerClose, NotSentCause, ParameterType,
    PayloadEvent, PayloadFilter, PoolPlan, PoolRole, PoolSizing, PooledConnection, QueueCapacity,
    RefusalCause, Reserve, RollbackOutcome, SizedValue, StatementFailure, StatementProtocol,
    Transience, TypedStatement, UnknownOutcomeCause, WakeEvent, WorkDeadline,
    DEFAULT_SOCKET_SETTINGS, WORKER_RESERVED_CONNECTIONS,
};

/// The time a test gives one unit of work on a healthy test database.
const TEST_WORK_BOUND: Duration = Duration::from_secs(60);

fn test_deadline() -> WorkDeadline {
    WorkDeadline::caller_work(TEST_WORK_BOUND)
}

static PID: TypedStatement =
    TypedStatement::new("stmt_test_pid", "SELECT pg_backend_pid() AS pid", &[]);

static SLEEP: TypedStatement = TypedStatement::new(
    "stmt_test_sleep",
    "SELECT pg_sleep($1)",
    &[ParameterType::Float8],
);

static ECHO: TypedStatement = TypedStatement::new(
    "stmt_test_echo",
    "SELECT $1::int8 AS number, $2::text AS label, $3::bool AS flag, $4::uuid AS id, \
     $5::jsonb AS document, $6::timestamptz AS at, $7::int4[] AS numbers, $8::bytea AS bytes",
    &[
        ParameterType::Int8,
        ParameterType::Text,
        ParameterType::Bool,
        ParameterType::Uuid,
        ParameterType::Jsonb,
        ParameterType::Timestamptz,
        ParameterType::Int4Array,
        ParameterType::Bytea,
    ],
);

static RAISE: TypedStatement = TypedStatement::new(
    "stmt_test_raise",
    "SELECT public.stmt_raise($1)",
    &[ParameterType::Text],
);

static INSERT_ITEM: TypedStatement = TypedStatement::new(
    "stmt_test_insert_item",
    "INSERT INTO public.stmt_items (id, label) VALUES ($1, $2)",
    &[ParameterType::Int4, ParameterType::Text],
);

static NOTIFY: TypedStatement = TypedStatement::new(
    "stmt_test_notify",
    "SELECT pg_notify($1, $2)",
    &[ParameterType::Text, ParameterType::Text],
);

static ADD: TypedStatement = TypedStatement::new(
    "stmt_test_add",
    "SELECT $1::int8 + $2::int8 AS total",
    &[ParameterType::Int8, ParameterType::Int8],
);

static COUNT_ITEMS: TypedStatement = TypedStatement::new(
    "stmt_test_count_items",
    "SELECT count(*) AS total FROM public.stmt_items WHERE id = $1",
    &[ParameterType::Int4],
);

static INSERT_DEFERRED: TypedStatement = TypedStatement::new(
    "stmt_test_insert_deferred",
    "INSERT INTO public.stmt_deferred (id) VALUES ($1)",
    &[ParameterType::Int4],
);

static INSERT_SLOW_COMMIT: TypedStatement = TypedStatement::new(
    "stmt_test_insert_slow_commit",
    "INSERT INTO public.stmt_slow_commit (id) VALUES ($1)",
    &[ParameterType::Int4],
);

static WARN: TypedStatement =
    TypedStatement::new("stmt_test_warn", "SELECT public.stmt_warn()", &[]);

const EVENT_BOUND: Duration = Duration::from_secs(15);

/// The query of a URL whose sessions run read-only transactions
/// (`default_transaction_read_only`, as on an old primary that a failover
/// fenced), with no `target_session_attrs`.
const READ_ONLY_SESSIONS: &str = "options=-c%20default_transaction_read_only%3Don";

/// [`READ_ONLY_SESSIONS`] with `target_session_attrs=any`: the URL asks for
/// any server, so the connection opens.
const READ_ONLY_SESSIONS_ANY_TARGET: &str =
    "target_session_attrs=any&options=-c%20default_transaction_read_only%3Don";

fn test_environment() -> ConnectionEnvironment {
    let password = match std::env::var("PGPASSWORD") {
        Ok(text) if !text.is_empty() => {
            EnvironmentPassword::Set(DatabasePassword::from_bytes(text.into_bytes()))
        }
        Ok(_) | Err(_) => EnvironmentPassword::NotSet,
    };
    let home = match std::env::var_os("HOME") {
        Some(path) => HomeDirectory::Known(path.into()),
        None => HomeDirectory::Unknown,
    };
    ConnectionEnvironment::new(password, Vec::new(), home)
}

fn server_url() -> String {
    test_database::server_url()
}

/// The same URL with another database and extra query parameters.
fn with_database(url: &str, database: &str, extra_query: &str) -> String {
    let (scheme, rest) = url.split_once("://").expect("URL has a scheme");
    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, remainder) = rest.split_at(authority_end);
    let query = remainder
        .split_once('?')
        .map(|(_, query)| query)
        .unwrap_or("");
    let joined = [query, extra_query]
        .iter()
        .filter(|part| !part.is_empty())
        .copied()
        .collect::<Vec<&str>>()
        .join("&");
    match joined.is_empty() {
        true => format!("{scheme}://{authority}/{database}"),
        false => format!("{scheme}://{authority}/{database}?{joined}"),
    }
}

fn load_plan(url: &str) -> Arc<ConnectPlan> {
    load_plan_for(url, ConnectPurpose::Writes)
}

fn load_plan_for(url: &str, purpose: ConnectPurpose) -> Arc<ConnectPlan> {
    let environment = test_environment();
    let settings = parse_connection_url(url, &environment).expect("test URL parses");
    Arc::new(
        ConnectPlan::load(&settings, &environment, &DEFAULT_SOCKET_SETTINGS, purpose)
            .expect("test plan loads"),
    )
}

async fn connect_direct(url: &str) -> (Client, JoinHandle<()>) {
    let plan = load_plan(url);
    let (client, connection) = open_connection(&plan).await.expect("direct connection");
    let driver = tokio::spawn(async move {
        let _ended = connection.await;
    });
    (client, driver)
}

/// A database of its own for one test.
struct TestDatabase {
    database: test_database::TestDatabase,
    admin: Client,
    admin_driver: JoinHandle<()>,
}

impl TestDatabase {
    async fn create() -> TestDatabase {
        let (admin, admin_driver) =
            connect_direct(&with_database(&server_url(), "postgres", "")).await;
        let database = TestDatabase {
            database: test_database::TestDatabase::create_empty().await,
            admin,
            admin_driver,
        };
        let (setup, setup_driver) = connect_direct(&database.url("")).await;
        setup
            .batch_execute(
                "CREATE TABLE stmt_items (id int4 PRIMARY KEY, label text NOT NULL); \
                 CREATE FUNCTION stmt_raise(code text) RETURNS int4 LANGUAGE plpgsql AS \
                 $$ BEGIN RAISE EXCEPTION 'raised %', code USING ERRCODE = code; END $$; \
                 CREATE FUNCTION stmt_warn() RETURNS int4 LANGUAGE plpgsql AS \
                 $$ BEGIN RAISE WARNING 'a warning of the statement'; RETURN 1; END $$; \
                 CREATE TABLE stmt_deferred (id int4 PRIMARY KEY DEFERRABLE INITIALLY DEFERRED); \
                 CREATE TABLE stmt_slow_commit (id int4 PRIMARY KEY); \
                 CREATE FUNCTION stmt_sleep_at_commit() RETURNS trigger LANGUAGE plpgsql AS \
                 $$ BEGIN PERFORM pg_sleep(10); RETURN NULL; END $$; \
                 CREATE CONSTRAINT TRIGGER stmt_slow_commit_trigger AFTER INSERT ON \
                 stmt_slow_commit DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION \
                 stmt_sleep_at_commit();",
            )
            .await
            .expect("create test schema");
        drop(setup);
        setup_driver.abort();
        database
    }

    fn url(&self, extra_query: &str) -> String {
        with_database(&server_url(), self.database.name(), extra_query)
    }

    fn pool(
        &self,
        role: PoolRole,
        size: u32,
        reserve: Reserve,
        protocol: StatementProtocol,
    ) -> CorePool {
        CorePool::new(
            PoolPlan {
                role,
                sizing: PoolSizing::new(size, reserve).expect("valid sizing"),
                checkout_wait: Duration::from_millis(500),
                idle_ping: IdlePing::AfterIdle(Duration::ZERO),
                max_age: ConnectionAge::Unlimited,
                idle_close: IdleClose::Never,
                protocol,
            },
            load_plan(&self.url("")),
        )
    }

    async fn terminate(&self, pid: i32) {
        let row = self
            .admin
            .query_one("SELECT pg_terminate_backend($1)", &[&pid])
            .await
            .expect("terminate backend");
        let terminated: bool = row.try_get(0).expect("bool result");
        assert!(terminated, "backend {pid} was not terminated");
    }

    async fn terminate_application(&self, application_name: &str) -> i64 {
        let row = self
            .admin
            .query_one(
                "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity \
                 WHERE application_name = $1",
                &[&application_name],
            )
            .await
            .expect("terminate application backends");
        row.try_get(0).expect("count result")
    }

    async fn remove(self) {
        self.database.drop().await;
        self.admin_driver.abort();
    }
}

async fn notify(pool: &CorePool, channel: &str, payload: &str) {
    let channel = channel.to_owned();
    let payload = payload.to_owned();
    let _rows = pool
        .query(
            CheckoutClass::Reserved,
            &NOTIFY.bind().value(&channel).value(&payload).finish(),
            test_deadline(),
        )
        .await
        .expect("notify");
}

async fn item_count(pool: &CorePool, id: i32) -> i64 {
    let rows = pool
        .query(
            CheckoutClass::Reserved,
            &COUNT_ITEMS.bind().value(&id).finish(),
            test_deadline(),
        )
        .await
        .expect("count query");
    let [row] = rows.as_slice() else {
        panic!("expected one row, got {}", rows.len());
    };
    row.try_get("total").expect("total column")
}

async fn insert_item(
    transaction: &mut perennial_core::db::Transaction<'_>,
    id: i32,
) -> Result<u64, StatementFailure> {
    let label = format!("item {id}");
    transaction
        .execute(
            &INSERT_ITEM.bind().value(&id).value(&label).finish(),
            test_deadline(),
        )
        .await
}

async fn backend_pid(connection: &mut PooledConnection) -> i32 {
    let rows = connection
        .query(&PID.bind().finish(), test_deadline())
        .await
        .expect("pid query");
    let [row] = rows.as_slice() else {
        panic!("expected one row, got {}", rows.len());
    };
    row.try_get("pid").expect("pid column")
}

/// JSON text as a `jsonb` parameter, the form in which the core sends one: the
/// version byte 1 and the text, so its size is known before it is written.
#[derive(Debug)]
struct JsonbText(String);

impl ToSql for JsonbText {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(&[1]);
        out.extend_from_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::JSONB
    }

    tokio_postgres::types::to_sql_checked!();
}

impl SizedValue for JsonbText {
    fn encoded_bytes(&self) -> usize {
        1 + self.0.len()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn both_protocols_return_the_same_typed_row() {
    let database = TestDatabase::create().await;
    let number: i64 = 1 << 40;
    let label = "queue-a".to_owned();
    let flag = true;
    let id = Uuid::new_v4();
    let document = serde_json::json!({"k": [1, 2, 3]});
    let document_text = JsonbText(document.to_string());
    let at = chrono::DateTime::parse_from_rfc3339("2026-11-16T10:00:00Z")
        .expect("timestamp")
        .with_timezone(&chrono::Utc);
    let numbers: Vec<i32> = vec![3, 1, 2];
    let bytes: Vec<u8> = vec![0, 255, 7];
    for protocol in [
        StatementProtocol::PreparedPerConnection,
        StatementProtocol::UnnamedOnly,
    ] {
        let pool = database.pool(PoolRole::Main, 2, Reserve::NoReserve, protocol);
        for _run in 0..3 {
            let statement = ECHO
                .bind()
                .value(&number)
                .value(&label)
                .value(&flag)
                .value(&id)
                .value(&document_text)
                .value(&at)
                .value(&numbers)
                .value(&bytes)
                .finish();
            let rows = pool
                .query(CheckoutClass::Reserved, &statement, test_deadline())
                .await
                .expect("echo runs");
            let [row] = rows.as_slice() else {
                panic!("expected one row, got {}", rows.len());
            };
            assert_eq!(row.try_get::<_, i64>("number").expect("number"), number);
            assert_eq!(row.try_get::<_, String>("label").expect("label"), label);
            assert_eq!(row.try_get::<_, bool>("flag").expect("flag"), flag);
            assert_eq!(row.try_get::<_, Uuid>("id").expect("id"), id);
            assert_eq!(
                row.try_get::<_, serde_json::Value>("document")
                    .expect("document"),
                document,
            );
            assert_eq!(
                row.try_get::<_, chrono::DateTime<chrono::Utc>>("at")
                    .expect("at"),
                at,
            );
            assert_eq!(
                row.try_get::<_, Vec<i32>>("numbers").expect("numbers"),
                numbers
            );
            assert_eq!(row.try_get::<_, Vec<u8>>("bytes").expect("bytes"), bytes);
        }
        pool.close();
    }
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn execute_returns_the_affected_row_count() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let id: i32 = 1;
    let label = "first".to_owned();
    let count = pool
        .execute(
            CheckoutClass::Reserved,
            &INSERT_ITEM.bind().value(&id).value(&label).finish(),
            test_deadline(),
        )
        .await
        .expect("insert runs");
    assert_eq!(count, 1);
    pool.close();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_error_is_refused_with_its_class_and_the_connection_stays() {
    let database = TestDatabase::create().await;
    for protocol in [
        StatementProtocol::PreparedPerConnection,
        StatementProtocol::UnnamedOnly,
    ] {
        let pool = database.pool(PoolRole::Main, 1, Reserve::NoReserve, protocol);
        let mut connection = pool
            .checkout(CheckoutClass::Reserved)
            .await
            .expect("checkout");
        let pid_before = backend_pid(&mut connection).await;
        for (code, expected) in [
            ("40001", Transience::Transient),
            ("55P03", Transience::Transient),
            ("58030", Transience::Transient),
            ("25P03", Transience::Transient),
            ("23505", Transience::Permanent),
            ("22012", Transience::Permanent),
        ] {
            let code_text = code.to_owned();
            let failure = connection
                .query(&RAISE.bind().value(&code_text).finish(), test_deadline())
                .await
                .expect_err("the function raises");
            match &failure {
                StatementFailure::StatementRefused {
                    cause: RefusalCause::Server(error),
                    ..
                } => assert_eq!(error.code().code(), code),
                other => panic!("expected StatementRefused for {code}, got {other}"),
            }
            assert_eq!(failure.transience(), expected, "{code}");
        }
        assert_eq!(backend_pid(&mut connection).await, pid_before);
        drop(connection);
        pool.close();
    }
    database.remove().await;
}

/// A write on a server that takes no writes is refused with
/// `read_only_sql_transaction` (25006), transient, and the pool discards the
/// connection: the next checkout opens a new one instead of handing the same
/// read-only session back. The URL asks for any server
/// (`target_session_attrs=any`), so the connection opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_only_refusal_discards_the_connection() {
    let database = TestDatabase::create().await;
    for protocol in [
        StatementProtocol::PreparedPerConnection,
        StatementProtocol::UnnamedOnly,
    ] {
        let pool = CorePool::new(
            one_connection_plan(protocol),
            load_plan(&database.url(READ_ONLY_SESSIONS_ANY_TARGET)),
        );
        let mut connection = pool
            .checkout(CheckoutClass::Reserved)
            .await
            .expect("checkout");
        let first = backend_pid(&mut connection).await;
        let id: i32 = 7;
        let label = "read only".to_owned();
        let failure = connection
            .execute(
                &INSERT_ITEM.bind().value(&id).value(&label).finish(),
                test_deadline(),
            )
            .await
            .expect_err("a read-only transaction refuses the insert");
        match &failure {
            StatementFailure::StatementRefused {
                cause: RefusalCause::Server(error),
                ..
            } => assert_eq!(error.code(), &SqlState::READ_ONLY_SQL_TRANSACTION),
            other => panic!("{protocol:?}: expected StatementRefused 25006, got {other}"),
        }
        assert_eq!(failure.transience(), Transience::Transient, "{protocol:?}");
        assert_discarded(&mut connection).await;
        drop(connection);
        let mut next = pool
            .checkout(CheckoutClass::Reserved)
            .await
            .expect("a new connection");
        assert_ne!(
            backend_pid(&mut next).await,
            first,
            "{protocol:?}: the read-only connection is not handed out again",
        );
        drop(next);
        pool.close();
    }
    database.remove().await;
}

/// A URL with no `target_session_attrs` connects only to a server that takes
/// writes: a server whose transactions are read-only is refused at connect,
/// with a transient failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_url_without_a_target_refuses_a_server_that_takes_no_writes() {
    let database = TestDatabase::create().await;
    let pool = CorePool::new(
        one_connection_plan(StatementProtocol::PreparedPerConnection),
        load_plan(&database.url(READ_ONLY_SESSIONS)),
    );
    let failure = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .err()
        .expect("a server that takes no writes is refused");
    match &failure {
        CheckoutFailure::ConnectFailed { cause, .. } => assert!(
            matches!(cause.cause, ConnectFailure::TransportFailed(_)),
            "{cause}"
        ),
        other => panic!("expected ConnectFailed, got {other}"),
    }
    assert_eq!(failure.transience(), Transience::Transient);
    pool.close();
    database.remove().await;
}

/// The pools of a monitoring command connect to the first host that
/// answers when the URL sets no `target_session_attrs`: a server whose
/// transactions are read-only (a read replica, or a primary that a
/// read-only role reaches) serves their reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_monitoring_plan_without_a_target_reads_from_a_server_that_takes_no_writes() {
    let database = TestDatabase::create().await;
    let pool = CorePool::new(
        one_connection_plan(StatementProtocol::PreparedPerConnection),
        load_plan_for(
            &database.url(READ_ONLY_SESSIONS),
            ConnectPurpose::MonitoringReads,
        ),
    );
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("a monitoring plan connects to a server that takes no writes");
    let _pid = backend_pid(&mut connection).await;
    drop(connection);
    pool.close();
    database.remove().await;
}

/// A warning that is not the replication-wait warning leaves the reply a
/// confirmed success and the connection usable: the driver reads the notice
/// and goes on driving the connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_warning_other_than_the_replication_wait_keeps_the_reply_and_the_connection() {
    let database = TestDatabase::create().await;
    for protocol in [
        StatementProtocol::PreparedPerConnection,
        StatementProtocol::UnnamedOnly,
    ] {
        let pool = database.pool(PoolRole::Main, 1, Reserve::NoReserve, protocol);
        let mut connection = pool
            .checkout(CheckoutClass::Reserved)
            .await
            .expect("checkout");
        let first = backend_pid(&mut connection).await;
        let rows = connection
            .query(&WARN.bind().finish(), test_deadline())
            .await
            .unwrap_or_else(|failure| panic!("{protocol:?}: the warning failed: {failure}"));
        assert_eq!(rows.len(), 1, "{protocol:?}");
        assert_eq!(
            backend_pid(&mut connection).await,
            first,
            "{protocol:?}: the same connection runs the next statement",
        );
        drop(connection);
        pool.close();
    }
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backend_killed_during_a_statement_leaves_the_outcome_unknown() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let pid = backend_pid(&mut connection).await;
    let seconds: f64 = 10.0;
    let sleep = SLEEP.bind().value(&seconds).finish();
    let killer = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        database.terminate(pid).await;
    };
    let (outcome, ()) = tokio::join!(connection.query(&sleep, test_deadline()), killer);
    match outcome {
        Err(StatementFailure::OutcomeUnknown {
            cause: UnknownOutcomeCause::SessionTerminated(error),
            ..
        }) => assert_eq!(error.code(), &SqlState::ADMIN_SHUTDOWN),
        Err(StatementFailure::OutcomeUnknown {
            cause: UnknownOutcomeCause::ConnectionLost(_),
            ..
        }) => {}
        Err(other) => panic!("expected OutcomeUnknown, got {other}"),
        Ok(_) => panic!("expected OutcomeUnknown, got rows"),
    }
    drop(connection);
    let mut replacement = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("a new connection replaces the discarded one");
    assert_ne!(backend_pid(&mut replacement).await, pid);
    drop(replacement);
    pool.close();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_past_its_bound_is_cancelled_and_refused() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::UnnamedOnly,
    );
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let pid = backend_pid(&mut connection).await;
    let seconds: f64 = 30.0;
    let failure = connection
        .read(
            &SLEEP.bind().value(&seconds).finish(),
            WorkDeadline::caller_work(Duration::from_millis(300)),
        )
        .await
        .expect_err("the sleep is cancelled");
    match &failure {
        StatementFailure::StatementRefused {
            cause: RefusalCause::CancelledAfterBound { error, .. },
            ..
        } => assert_eq!(error.code(), &SqlState::QUERY_CANCELED),
        other => panic!("expected CancelledAfterBound, got {other}"),
    }
    assert_eq!(failure.transience(), Transience::Transient);
    // A cancel names the backend, not the statement: the connection that
    // carried a cancel request runs nothing more, whatever the reply was.
    match connection
        .query(&PID.bind().finish(), test_deadline())
        .await
    {
        Err(StatementFailure::NotSent {
            cause: NotSentCause::ConnectionDiscarded,
            ..
        }) => {}
        other => panic!("expected NotSent ConnectionDiscarded, got {other:?}"),
    }
    drop(connection);
    let mut replacement = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("a new connection replaces the discarded one");
    assert_ne!(backend_pid(&mut replacement).await, pid);
    drop(replacement);
    pool.close();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_unit_whose_deadline_passed_sends_nothing_and_keeps_its_connection() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let pid = backend_pid(&mut connection).await;
    let passed = WorkDeadline::caller_work(Duration::ZERO);
    for outcome in [
        connection
            .query(&PID.bind().finish(), passed)
            .await
            .map(|_rows| ()),
        connection
            .execute(&PID.bind().finish(), passed)
            .await
            .map(|_count| ()),
    ] {
        match outcome {
            Err(StatementFailure::NotSent {
                cause: NotSentCause::Checkout(CheckoutFailure::TimedOut { role, .. }),
                ..
            }) => assert_eq!(role, PoolRole::Main),
            other => panic!("expected NotSent with a TimedOut checkout, got {other:?}"),
        }
    }
    match connection
        .begin(IsolationLevel::ServerDefault, passed)
        .await
    {
        Err(StatementFailure::NotSent { statement, .. }) => assert_eq!(statement, "begin"),
        Err(other) => panic!("expected NotSent, got {other:?}"),
        Ok(_) => panic!("BEGIN was sent after its deadline"),
    }
    match pool
        .query(CheckoutClass::Reserved, &PID.bind().finish(), passed)
        .await
    {
        Err(StatementFailure::NotSent {
            cause: NotSentCause::Checkout(CheckoutFailure::TimedOut { role, .. }),
            ..
        }) => assert_eq!(role, PoolRole::Main),
        other => panic!("expected NotSent with a TimedOut checkout, got {other:?}"),
    }
    assert_eq!(backend_pid(&mut connection).await, pid);
    drop(connection);
    pool.close();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_and_a_rollback_past_their_deadline_discard_the_connection() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let passed = WorkDeadline::caller_work(Duration::ZERO);
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let pid = backend_pid(&mut connection).await;
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .expect("begin");
    assert_eq!(insert_item(&mut transaction, 20).await.expect("insert"), 1);
    match transaction.commit(passed).await {
        Err(StatementFailure::NotSent { statement, .. }) => assert_eq!(statement, "commit"),
        other => panic!("expected NotSent for COMMIT, got {other:?}"),
    }
    drop(connection);
    assert_eq!(item_count(&pool, 20).await, 0, "the transaction committed");

    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("a new connection replaces the discarded one");
    assert_ne!(backend_pid(&mut connection).await, pid);
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .expect("begin");
    assert_eq!(insert_item(&mut transaction, 21).await.expect("insert"), 1);
    match transaction.rollback(passed).await {
        RollbackOutcome::ConnectionDiscarded(DiscardReason::RollbackFailed(
            StatementFailure::NotSent { statement, .. },
        )) => assert_eq!(statement, "rollback"),
        other => panic!("expected a discarded connection after a ROLLBACK not sent, got {other:?}"),
    }
    drop(connection);
    assert_eq!(item_count(&pool, 21).await, 0, "the transaction committed");
    pool.close();
    database.remove().await;
}

/// A `COMMIT` past its deadline gets no cancel request: its outcome is unknown, and
/// its row is there when the work inside the `COMMIT` has ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_still_running_at_its_deadline_is_not_cancelled_and_still_commits() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .expect("begin");
    let id: i32 = 1;
    let _inserted = transaction
        .execute(
            &INSERT_SLOW_COMMIT.bind().value(&id).finish(),
            test_deadline(),
        )
        .await
        .expect("insert a row whose deferred trigger sleeps at COMMIT");
    let failure = transaction
        .commit(WorkDeadline::caller_work(Duration::from_millis(300)))
        .await
        .expect_err("the COMMIT has no answer at its deadline");
    match &failure {
        StatementFailure::OutcomeUnknown {
            cause: UnknownOutcomeCause::CommitNotAnswered { bound },
            ..
        } => assert_eq!(*bound, Duration::from_millis(300)),
        other => panic!("expected CommitNotAnswered, got {other}"),
    }
    assert_eq!(
        FailedTransactionOutcome::of(&failure),
        FailedTransactionOutcome::Unknown
    );
    assert_discarded(&mut connection).await;
    drop(connection);
    pool.close();
    // The table shows it: the server committed the row after the deadline.
    let (reader, reader_driver) = connect_direct(&database.url("")).await;
    let committed = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let row = reader
                .query_one(
                    "SELECT count(*) FROM public.stmt_slow_commit WHERE id = $1",
                    &[&id],
                )
                .await
                .expect("count the rows of the late COMMIT");
            if row.get::<_, i64>(0) == 1 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(committed.is_ok(), "the COMMIT did not end by itself");
    drop(reader);
    reader_driver.abort();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_not_sent_in_a_transaction_discards_the_connection() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let pid = backend_pid(&mut connection).await;
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .expect("begin");
    assert_eq!(insert_item(&mut transaction, 40).await.expect("insert"), 1);
    let late: i32 = 41;
    let label = "late".to_owned();
    match transaction
        .execute(
            &INSERT_ITEM.bind().value(&late).value(&label).finish(),
            WorkDeadline::caller_work(Duration::ZERO),
        )
        .await
    {
        Err(StatementFailure::NotSent {
            cause: NotSentCause::Checkout(CheckoutFailure::TimedOut { .. }),
            ..
        }) => {}
        other => panic!("expected NotSent with a TimedOut checkout, got {other:?}"),
    }
    // The transaction is still open on the server: the connection runs
    // nothing more, COMMIT included.
    match transaction.commit(test_deadline()).await {
        Err(StatementFailure::NotSent {
            statement,
            cause: NotSentCause::ConnectionDiscarded,
        }) => assert_eq!(statement, "commit"),
        other => panic!("expected NotSent ConnectionDiscarded for COMMIT, got {other:?}"),
    }
    drop(connection);
    assert_eq!(item_count(&pool, 40).await, 0, "the transaction committed");
    let mut replacement = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("a new connection replaces the discarded one");
    assert_ne!(backend_pid(&mut replacement).await, pid);
    drop(replacement);
    pool.close();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_whose_future_is_dropped_discards_its_connection() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let pid = backend_pid(&mut connection).await;
    let seconds: f64 = 5.0;
    let caller_bound = Duration::from_millis(200);
    let dropped = tokio::time::timeout(
        caller_bound,
        connection.read(&SLEEP.bind().value(&seconds).finish(), test_deadline()),
    )
    .await;
    assert!(dropped.is_err(), "the caller's timeout drops the run");
    // The statement may still run on the server: the connection runs
    // nothing more and does not go back to the pool.
    match connection
        .query(&PID.bind().finish(), test_deadline())
        .await
    {
        Err(StatementFailure::NotSent {
            cause: NotSentCause::ConnectionDiscarded,
            ..
        }) => {}
        other => panic!("expected NotSent ConnectionDiscarded, got {other:?}"),
    }
    drop(connection);
    let mut replacement = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("a new connection replaces the discarded one");
    assert_ne!(backend_pid(&mut replacement).await, pid);
    drop(replacement);
    pool.close();
    database.remove().await;
}

/// A TCP proxy to the test server. A connection accepted while `silent` is
/// set is held and never forwarded: the server never answers its startup.
struct HoldingProxy {
    port: u16,
    silent: Arc<AtomicBool>,
    accepting: JoinHandle<()>,
}

impl HoldingProxy {
    /// The most connections that the proxy holds silent; more are closed.
    const MAX_HELD: usize = 16;

    async fn start(target: String) -> HoldingProxy {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the proxy");
        let port = listener.local_addr().expect("local address").port();
        let silent = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&silent);
        let accepting = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((mut inbound, _peer)) = listener.accept().await {
                match (flag.load(Ordering::SeqCst), held.len() < Self::MAX_HELD) {
                    (true, true) => held.push(inbound),
                    (true, false) => drop(inbound),
                    (false, _) => {
                        let target = target.clone();
                        let _forwarding = tokio::spawn(async move {
                            if let Ok(mut outbound) = tokio::net::TcpStream::connect(target).await {
                                let _copied =
                                    tokio::io::copy_bidirectional(&mut inbound, &mut outbound)
                                        .await;
                            }
                        });
                    }
                }
            }
        });
        HoldingProxy {
            port,
            silent,
            accepting,
        }
    }

    fn hold_new_connections(&self) {
        self.silent.store(true, Ordering::SeqCst);
    }
}

/// The `host:port` of `url` and the URL with that address replaced by
/// `127.0.0.1:<port>`.
fn through_proxy(url: &str, port: u16) -> (String, String) {
    let (scheme, rest) = url.split_once("://").expect("URL has a scheme");
    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, remainder) = rest.split_at(authority_end);
    let (user_info, address) = match authority.rsplit_once('@') {
        Some((user_info, address)) => (format!("{user_info}@"), address),
        None => (String::new(), authority),
    };
    let target = match address.rsplit_once(':') {
        Some(_) => address.to_owned(),
        None => format!("{address}:5432"),
    };
    (
        target,
        format!("{scheme}://{user_info}127.0.0.1:{port}{remainder}"),
    )
}

/// The checkout of a unit ends by its deadline also when the only slot is
/// given back just before it and the connection must then be replaced:
/// deadpool's slot wait, its recycle and its create run one after another,
/// and the checkout bounds them together.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checkout_that_waits_for_the_only_slot_ends_by_its_deadline() {
    let database = TestDatabase::create().await;
    let (target, _direct) = through_proxy(&database.url(""), 0);
    let proxy = HoldingProxy::start(target).await;
    let (_target, proxied_url) = through_proxy(&database.url(""), proxy.port);
    let pool = CorePool::new(
        PoolPlan {
            role: PoolRole::Main,
            sizing: PoolSizing::new(1, Reserve::NoReserve).expect("valid sizing"),
            checkout_wait: Duration::from_secs(60),
            idle_ping: IdlePing::Off,
            max_age: ConnectionAge::Unlimited,
            idle_close: IdleClose::Never,
            protocol: StatementProtocol::PreparedPerConnection,
        },
        load_plan(&proxied_url),
    );
    let mut holder = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("the only connection opens through the proxy");
    // A run whose future is dropped discards the connection: the slot that
    // the holder gives back holds a connection that must be replaced.
    let seconds: f64 = 5.0;
    let dropped = tokio::time::timeout(
        Duration::from_millis(100),
        holder.query(&SLEEP.bind().value(&seconds).finish(), test_deadline()),
    )
    .await;
    assert!(dropped.is_err(), "the caller's timeout drops the run");
    proxy.hold_new_connections();

    let deadline_bound = Duration::from_secs(2);
    let released_at = Duration::from_millis(1_800);
    let started = std::time::Instant::now();
    let release = async move {
        tokio::time::sleep(released_at).await;
        drop(holder);
    };
    let pid = PID.bind().finish();
    let (outcome, ()) = tokio::join!(
        pool.query(
            CheckoutClass::Reserved,
            &pid,
            WorkDeadline::caller_work(deadline_bound),
        ),
        release
    );
    let elapsed = started.elapsed();
    match outcome {
        Err(StatementFailure::NotSent {
            cause: NotSentCause::Checkout(CheckoutFailure::TimedOut { role, .. }),
            ..
        }) => assert_eq!(role, PoolRole::Main),
        other => panic!("expected NotSent with a TimedOut checkout, got {other:?}"),
    }
    assert!(
        elapsed < deadline_bound + Duration::from_millis(500),
        "the checkout outlived its deadline: {elapsed:?}"
    );
    pool.close();
    proxy.accepting.abort();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checkout_that_opens_a_connection_ends_by_its_deadline() {
    // A server that accepts the TCP connection and never answers the
    // startup: only the create timeout ends the checkout.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a silent server");
    let port = silent.local_addr().expect("local address").port();
    let _accepting = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _peer)) = silent.accept().await {
            held.push(socket);
        }
    });
    let url = format!("postgresql://perennial@127.0.0.1:{port}/perennial");
    let pool = CorePool::new(
        PoolPlan {
            role: PoolRole::Main,
            sizing: PoolSizing::new(1, Reserve::NoReserve).expect("valid sizing"),
            checkout_wait: Duration::from_secs(60),
            idle_ping: IdlePing::Off,
            max_age: ConnectionAge::Unlimited,
            idle_close: IdleClose::Never,
            protocol: StatementProtocol::PreparedPerConnection,
        },
        load_plan(&url),
    );
    let started = std::time::Instant::now();
    let deadline_bound = Duration::from_millis(400);
    let outcome = pool
        .query(
            CheckoutClass::Reserved,
            &PID.bind().finish(),
            WorkDeadline::caller_work(deadline_bound),
        )
        .await;
    match outcome {
        Err(StatementFailure::NotSent {
            cause: NotSentCause::Checkout(CheckoutFailure::TimedOut { role, .. }),
            ..
        }) => assert_eq!(role, PoolRole::Main),
        other => panic!("expected NotSent with a TimedOut checkout, got {other:?}"),
    }
    assert!(
        started.elapsed() < deadline_bound + Duration::from_millis(500),
        "the checkout outlived its deadline: {:?}",
        started.elapsed()
    );
    pool.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_reserve_keeps_connections_for_reserved_checkouts() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::WorkerProfile,
        3,
        Reserve::KeepFree(WORKER_RESERVED_CONNECTIONS),
        StatementProtocol::PreparedPerConnection,
    );
    let batch = pool
        .checkout(CheckoutClass::Batch)
        .await
        .expect("first batch checkout");
    match pool.checkout(CheckoutClass::Batch).await {
        Err(CheckoutFailure::TimedOut { role, .. }) => assert_eq!(role, PoolRole::WorkerProfile),
        Err(other) => panic!("expected TimedOut, got {other}"),
        Ok(_) => panic!("a second batch checkout passed the reserve gate"),
    }
    let reserved_one = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("first reserved checkout");
    let reserved_two = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("second reserved checkout");
    drop(batch);
    let batch_again = pool
        .checkout(CheckoutClass::Batch)
        .await
        .expect("the gate opens when the batch connection returns");
    drop((batch_again, reserved_one, reserved_two));
    pool.close();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_killed_while_idle_is_replaced_at_checkout() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let pid = {
        let mut connection = pool
            .checkout(CheckoutClass::Reserved)
            .await
            .expect("checkout");
        backend_pid(&mut connection).await
    };
    database.terminate(pid).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("the dead connection is replaced");
    assert_ne!(backend_pid(&mut connection).await, pid);
    drop(connection);
    pool.close();
    database.remove().await;
}

/// #1403: a pooled connection is opened and driven on the runtime of the
/// process, so it still serves after the runtime of the caller that opened
/// it ended: the second runtime gets the same backend.
#[test]
fn a_pooled_connection_outlives_the_runtime_that_opened_it() {
    let setup = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("the setup runtime starts");
    let database = setup.block_on(TestDatabase::create());
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let first = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the first caller runtime starts");
    let opened_by = first.block_on(async {
        let mut connection = pool
            .checkout(CheckoutClass::Reserved)
            .await
            .expect("checkout");
        backend_pid(&mut connection).await
    });
    drop(first);
    let second = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the second caller runtime starts");
    let served_by = second.block_on(async {
        let mut connection = pool
            .checkout(CheckoutClass::Reserved)
            .await
            .expect("the connection still serves");
        backend_pid(&mut connection).await
    });
    assert_eq!(served_by, opened_by);
    pool.close();
    setup.block_on(database.remove());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_pool_refuses_checkouts_permanently() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Session,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    pool.close();
    match pool.checkout(CheckoutClass::Reserved).await {
        Err(failure @ CheckoutFailure::PoolClosed { .. }) => {
            assert_eq!(failure.transience(), Transience::Permanent);
        }
        Err(other) => panic!("expected PoolClosed, got {other}"),
        Ok(_) => panic!("a closed pool handed out a connection"),
    }
    database.remove().await;
}

#[tokio::test]
async fn an_unreachable_server_is_not_sent_and_transient() {
    let pool = CorePool::new(
        PoolPlan {
            role: PoolRole::Main,
            sizing: PoolSizing::new(1, Reserve::NoReserve).expect("valid sizing"),
            checkout_wait: Duration::from_secs(5),
            idle_ping: IdlePing::Off,
            max_age: ConnectionAge::Unlimited,
            idle_close: IdleClose::Never,
            protocol: StatementProtocol::UnnamedOnly,
        },
        load_plan(
            "postgresql://stmt_user:pw@127.0.0.1:1/stmt_none?sslmode=disable&connect_timeout=2",
        ),
    );
    let failure = pool
        .query(
            CheckoutClass::Reserved,
            &PID.bind().finish(),
            test_deadline(),
        )
        .await
        .expect_err("nothing listens on port 1");
    match &failure {
        StatementFailure::NotSent {
            cause: NotSentCause::Checkout(CheckoutFailure::ConnectFailed { cause, .. }),
            ..
        } => assert!(matches!(
            cause.cause,
            ConnectFailure::TransportFailed(_) | ConnectFailure::TimedOut { .. }
        )),
        other => panic!("expected NotSent(ConnectFailed), got {other}"),
    }
    assert_eq!(failure.transience(), Transience::Transient);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_listener_delivers_payloads_and_a_gap_after_a_reconnect() {
    let database = TestDatabase::create().await;
    let application_name = format!(
        "stmt_listener_{}",
        &Uuid::new_v4().simple().to_string()[..8]
    );
    let listener = Listener::start(load_plan(
        &database.url(&format!("application_name={application_name}")),
    ));
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let channel_text = "stmt_channel".to_owned();
    let channel = ChannelName::parse(&channel_text).expect("valid channel");
    let subscription = listener
        .subscribe_payloads(channel, QueueCapacity::new(16).expect("valid capacity"))
        .await
        .expect("subscribe");
    notify(&pool, &channel_text, "first").await;
    assert_eq!(
        tokio::time::timeout(EVENT_BOUND, subscription.recv())
            .await
            .expect("first payload in time"),
        PayloadEvent::Payload("first".to_owned()),
    );
    assert!(database.terminate_application(&application_name).await >= 1);
    assert_eq!(
        tokio::time::timeout(EVENT_BOUND, subscription.recv())
            .await
            .expect("gap in time"),
        PayloadEvent::Gap,
    );
    notify(&pool, &channel_text, "second").await;
    assert_eq!(
        tokio::time::timeout(EVENT_BOUND, subscription.recv())
            .await
            .expect("second payload in time"),
        PayloadEvent::Payload("second".to_owned()),
    );
    assert_eq!(listener.close().await, ListenerClose::Closed);
    assert_eq!(subscription.recv().await, PayloadEvent::Stopped);
    pool.close();
    database.remove().await;
}

/// A listener whose server takes no writes (here: its session runs
/// read-only transactions, as on an old primary that a failover fenced)
/// gets no notification of the primary: the probe after the notification
/// activity finds it, and the listener connects again. Each subscriber
/// reads a gap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_listener_connects_again_when_its_server_takes_no_writes() {
    let database = TestDatabase::create().await;
    let listener = Listener::start(load_plan(&database.url(READ_ONLY_SESSIONS_ANY_TARGET)));
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let channel_text = "stmt_read_only_listener".to_owned();
    let subscription = listener
        .subscribe_payloads(
            ChannelName::parse(&channel_text).expect("valid channel"),
            QueueCapacity::new(16).expect("valid capacity"),
        )
        .await
        .expect("subscribe: a read-only transaction runs LISTEN");
    notify(&pool, &channel_text, "first").await;
    assert_eq!(
        tokio::time::timeout(EVENT_BOUND, subscription.recv())
            .await
            .expect("first payload in time"),
        PayloadEvent::Payload("first".to_owned()),
    );
    assert_eq!(
        tokio::time::timeout(EVENT_BOUND, subscription.recv())
            .await
            .expect("the probe after the activity connects again: a gap in time"),
        PayloadEvent::Gap,
    );
    assert_eq!(listener.close().await, ListenerClose::Closed);
    pool.close();
    database.remove().await;
}

/// The listener of a monitoring command follows its pools: on a session
/// whose transactions are read-only (a primary that a read-only role
/// reaches), `LISTEN` works, so the probe after the notification activity
/// keeps the connection. No gap follows; the next payload arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_monitoring_listener_keeps_its_connection_on_a_read_only_session() {
    let database = TestDatabase::create().await;
    let listener = Listener::start(load_plan_for(
        &database.url(READ_ONLY_SESSIONS),
        ConnectPurpose::MonitoringReads,
    ));
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let channel_text = "stmt_monitoring_listener".to_owned();
    let subscription = listener
        .subscribe_payloads(
            ChannelName::parse(&channel_text).expect("valid channel"),
            QueueCapacity::new(16).expect("valid capacity"),
        )
        .await
        .expect("subscribe: a read-only transaction runs LISTEN");
    notify(&pool, &channel_text, "first").await;
    assert_eq!(
        tokio::time::timeout(EVENT_BOUND, subscription.recv())
            .await
            .expect("first payload in time"),
        PayloadEvent::Payload("first".to_owned()),
    );
    // The probe runs at least one second after the activity; three seconds
    // pass more than one probe.
    assert!(
        tokio::time::timeout(Duration::from_secs(3), subscription.recv())
            .await
            .is_err(),
        "no gap: the probe keeps the connection",
    );
    notify(&pool, &channel_text, "second").await;
    assert_eq!(
        tokio::time::timeout(EVENT_BOUND, subscription.recv())
            .await
            .expect("second payload in time"),
        PayloadEvent::Payload("second".to_owned()),
    );
    assert_eq!(listener.close().await, ListenerClose::Closed);
    pool.close();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_subscription_follows_its_payload_filter() {
    let database = TestDatabase::create().await;
    let listener = Listener::start(load_plan(&database.url("")));
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::UnnamedOnly,
    );
    let channel_text = "stmt_wake".to_owned();
    let wake = listener
        .subscribe_wake(
            ChannelName::parse(&channel_text).expect("valid channel"),
            PayloadFilter::Payload("wanted".to_owned()),
        )
        .await
        .expect("subscribe");
    for payload in ["other", "wanted"] {
        notify(&pool, &channel_text, payload).await;
    }
    assert_eq!(
        tokio::time::timeout(EVENT_BOUND, wake.recv())
            .await
            .expect("wake in time"),
        WakeEvent::Notified,
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(500), wake.recv())
            .await
            .is_err(),
        "the filtered-out payload must not wake the subscription",
    );
    assert_eq!(listener.close().await, ListenerClose::Closed);
    assert_eq!(wake.recv().await, WakeEvent::Stopped);
    pool.close();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_committed_transaction_persists_and_a_rolled_back_one_does_not() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .expect("begin");
    assert_eq!(insert_item(&mut transaction, 10).await.expect("insert"), 1);
    let deadline = test_deadline();
    transaction.commit(deadline).await.expect("commit");
    let mut transaction = connection
        .begin(IsolationLevel::Serializable, test_deadline())
        .await
        .expect("begin");
    assert_eq!(insert_item(&mut transaction, 11).await.expect("insert"), 1);
    assert!(matches!(
        transaction.rollback(test_deadline()).await,
        RollbackOutcome::RolledBack
    ));
    drop(connection);
    assert_eq!(item_count(&pool, 10).await, 1);
    assert_eq!(item_count(&pool, 11).await, 0);
    pool.close();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_statement_aborts_the_transaction_and_commit_is_not_sent() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::UnnamedOnly,
    );
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let pid = backend_pid(&mut connection).await;
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .expect("begin");
    assert_eq!(insert_item(&mut transaction, 20).await.expect("insert"), 1);
    match insert_item(&mut transaction, 20).await {
        Err(StatementFailure::StatementRefused {
            cause: RefusalCause::Server(error),
            ..
        }) => assert_eq!(error.code(), &SqlState::UNIQUE_VIOLATION),
        other => panic!("expected a unique violation, got {other:?}"),
    }
    let refused_insert = AbortedBy::Statement {
        name: INSERT_ITEM.name(),
        state: SqlStateOf::of_database_error_code(Some("23505")),
    };
    match insert_item(&mut transaction, 21).await {
        Err(StatementFailure::NotSent {
            cause: NotSentCause::TransactionAborted { by },
            ..
        }) => assert_eq!(by, refused_insert),
        other => panic!("expected TransactionAborted, got {other:?}"),
    }
    let deadline = test_deadline();
    match transaction.commit(deadline).await {
        Err(StatementFailure::NotSent {
            cause: NotSentCause::TransactionAborted { by },
            statement,
        }) => {
            assert_eq!(by, refused_insert);
            assert_eq!(statement, "commit");
        }
        other => panic!("expected TransactionAborted at commit, got {other:?}"),
    }
    assert_eq!(backend_pid(&mut connection).await, pid);
    drop(connection);
    assert_eq!(item_count(&pool, 20).await, 0);
    pool.close();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deferred_constraint_refuses_the_commit() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let pid = backend_pid(&mut connection).await;
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .expect("begin");
    let id: i32 = 30;
    for _copy in 0..2 {
        let _inserted = transaction
            .execute(&INSERT_DEFERRED.bind().value(&id).finish(), test_deadline())
            .await
            .expect("a deferred constraint does not check the insert");
    }
    let deadline = test_deadline();
    match transaction.commit(deadline).await {
        Err(failure @ StatementFailure::StatementRefused { .. }) => {
            assert_eq!(failure.transience(), Transience::Permanent);
            match failure {
                StatementFailure::StatementRefused {
                    cause: RefusalCause::Server(error),
                    statement,
                } => {
                    assert_eq!(error.code(), &SqlState::UNIQUE_VIOLATION);
                    assert_eq!(statement, "commit");
                }
                other => panic!("expected a server refusal, got {other}"),
            }
        }
        other => panic!("expected StatementRefused at commit, got {other:?}"),
    }
    assert_eq!(backend_pid(&mut connection).await, pid);
    drop(connection);
    pool.close();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_commit_reply_leaves_the_outcome_unknown() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let pid = backend_pid(&mut connection).await;
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .expect("begin");
    let id: i32 = 1;
    let _inserted = transaction
        .execute(
            &INSERT_SLOW_COMMIT.bind().value(&id).finish(),
            test_deadline(),
        )
        .await
        .expect("insert");
    let killer = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        database.terminate(pid).await;
    };
    let deadline = test_deadline();
    let (outcome, ()) = tokio::join!(transaction.commit(deadline), killer);
    match outcome {
        Err(StatementFailure::OutcomeUnknown { statement, .. }) => assert_eq!(statement, "commit"),
        other => panic!("expected OutcomeUnknown at commit, got {other:?}"),
    }
    drop(connection);
    pool.close();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_open_transaction_discards_its_connection() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Main,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    {
        let mut transaction = connection
            .begin(IsolationLevel::ServerDefault, test_deadline())
            .await
            .expect("begin");
        assert_eq!(insert_item(&mut transaction, 40).await.expect("insert"), 1);
    }
    match connection
        .query(&PID.bind().finish(), test_deadline())
        .await
    {
        Err(StatementFailure::NotSent {
            cause: NotSentCause::ConnectionDiscarded,
            ..
        }) => {}
        other => panic!("expected ConnectionDiscarded, got {other:?}"),
    }
    drop(connection);
    assert_eq!(item_count(&pool, 40).await, 0);
    pool.close();
    database.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_pool_runs_the_statement_pooling_check() {
    let database = TestDatabase::create().await;
    let pool = database.pool(
        PoolRole::Session,
        1,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    );
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("a direct URL keeps transactions");
    let _pid = backend_pid(&mut connection).await;
    drop(connection);
    pool.close();
    database.remove().await;
}

const PGBOUNCER_STATEMENT_URL_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_URL_STATEMENT";
const PGBOUNCER_TRANSACTION_URL_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_URL_TRANSACTION";

fn resolve_pgbouncer_url(
    variable: &str,
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<String, String> {
    match lookup(variable) {
        Some(url) if !url.trim().is_empty() => Ok(url),
        Some(_) | None => Err(format!(
            "{variable} is not set: set {variable} to the PgBouncer fixture endpoint URL"
        )),
    }
}

fn required_pgbouncer_url(variable: &str) -> String {
    resolve_pgbouncer_url(variable, |name| std::env::var(name).ok())
        .unwrap_or_else(|message| panic!("{message}"))
}

#[test]
fn pgbouncer_statement_layer_urls_require_unified_variables_and_ignore_legacy_names() {
    let legacy_only = |name: &str| match name {
        "PERENNIAL_STMT_PGBOUNCER_STATEMENT_URL" => {
            Some("postgresql://postgres:pw@localhost:16434/perennial".to_owned())
        }
        "PERENNIAL_STMT_PGBOUNCER_TRANSACTION_URL" => {
            Some("postgresql://postgres:pw@localhost:16432/perennial".to_owned())
        }
        "DATABASE_URL" => Some("postgresql://postgres:pw@localhost:5432/perennial".to_owned()),
        _ => None,
    };

    for variable in [
        PGBOUNCER_STATEMENT_URL_VARIABLE,
        PGBOUNCER_TRANSACTION_URL_VARIABLE,
    ] {
        let Err(missing) = resolve_pgbouncer_url(variable, legacy_only) else {
            panic!("legacy variables must not satisfy {variable}");
        };
        assert!(
            missing.contains(variable),
            "error should name {variable}: {missing}"
        );

        let blank = |name: &str| {
            if name == variable {
                Some("   ".to_owned())
            } else {
                legacy_only(name)
            }
        };
        let Err(empty) = resolve_pgbouncer_url(variable, blank) else {
            panic!("blank {variable} must fail closed");
        };
        assert!(
            empty.contains(variable),
            "blank error should name {variable}: {empty}"
        );
    }

    let configured = |name: &str| match name {
        "PERENNIAL_TEST_DATABASE_URL_STATEMENT" => {
            Some("postgresql://postgres:pw@pg:16434/perennial".to_owned())
        }
        "PERENNIAL_TEST_DATABASE_URL_TRANSACTION" => {
            Some("postgresql://postgres:pw@pg:16432/perennial".to_owned())
        }
        _ => None,
    };
    assert_eq!(
        resolve_pgbouncer_url(PGBOUNCER_STATEMENT_URL_VARIABLE, configured),
        Ok("postgresql://postgres:pw@pg:16434/perennial".to_owned())
    );
    assert_eq!(
        resolve_pgbouncer_url(PGBOUNCER_TRANSACTION_URL_VARIABLE, configured),
        Ok("postgresql://postgres:pw@pg:16432/perennial".to_owned())
    );
}

#[tokio::test]
#[cfg_attr(
    not(feature = "pgbouncer-fixture-tests"),
    ignore = "needs PgBouncer in statement mode, PERENNIAL_TEST_DATABASE_URL_STATEMENT and the feature pgbouncer-fixture-tests"
)]
async fn a_statement_pooled_url_is_refused_at_every_first_checkout() {
    let url = required_pgbouncer_url(PGBOUNCER_STATEMENT_URL_VARIABLE);
    let pool = CorePool::new(
        PoolPlan {
            role: PoolRole::Main,
            sizing: PoolSizing::new(2, Reserve::NoReserve).expect("valid sizing"),
            checkout_wait: Duration::from_secs(5),
            idle_ping: IdlePing::Off,
            max_age: ConnectionAge::Unlimited,
            idle_close: IdleClose::Never,
            protocol: StatementProtocol::UnnamedOnly,
        },
        load_plan(&url),
    );
    for attempt in 0..2 {
        match pool.checkout(CheckoutClass::Reserved).await {
            Err(failure @ CheckoutFailure::StatementPooledUrl { .. }) => {
                assert_eq!(
                    failure.transience(),
                    Transience::Permanent,
                    "attempt {attempt}"
                );
            }
            Err(other) => panic!("attempt {attempt}: expected StatementPooledUrl, got {other}"),
            Ok(_) => panic!("attempt {attempt}: a statement-pooled URL passed the check"),
        }
    }
    let session_pool = CorePool::new(
        PoolPlan {
            role: PoolRole::Session,
            sizing: PoolSizing::new(1, Reserve::NoReserve).expect("valid sizing"),
            checkout_wait: Duration::from_secs(5),
            idle_ping: IdlePing::Off,
            max_age: ConnectionAge::Unlimited,
            idle_close: IdleClose::Never,
            protocol: StatementProtocol::PreparedPerConnection,
        },
        load_plan(&url),
    );
    assert!(matches!(
        session_pool.checkout(CheckoutClass::Reserved).await,
        Err(CheckoutFailure::StatementPooledUrl { .. })
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[cfg_attr(
    not(feature = "pgbouncer-fixture-tests"),
    ignore = "needs PgBouncer in transaction mode, PERENNIAL_TEST_DATABASE_URL_TRANSACTION and the feature pgbouncer-fixture-tests"
)]
async fn unnamed_statements_stay_correct_under_transaction_pooling() {
    const CLIENTS: i64 = 32;
    const QUERIES_PER_CLIENT: i64 = 500;
    let url = required_pgbouncer_url(PGBOUNCER_TRANSACTION_URL_VARIABLE);
    let pool = Arc::new(CorePool::new(
        PoolPlan {
            role: PoolRole::Main,
            sizing: PoolSizing::new(16, Reserve::NoReserve).expect("valid sizing"),
            checkout_wait: Duration::from_secs(30),
            idle_ping: IdlePing::AfterIdle(Duration::from_secs(1)),
            max_age: ConnectionAge::Unlimited,
            idle_close: IdleClose::Never,
            protocol: StatementProtocol::UnnamedOnly,
        },
        load_plan(&url),
    ));
    let mut clients = Vec::new();
    for client in 0..CLIENTS {
        let pool = Arc::clone(&pool);
        clients.push(tokio::spawn(async move {
            for query in 0..QUERIES_PER_CLIENT {
                let base = query * 1_000;
                let rows = pool
                    .query(
                        CheckoutClass::Reserved,
                        &ADD.bind().value(&base).value(&client).finish(),
                        test_deadline(),
                    )
                    .await
                    .expect("query through PgBouncer");
                let [row] = rows.as_slice() else {
                    panic!("expected one row, got {}", rows.len());
                };
                let total: i64 = row.try_get("total").expect("total column");
                assert_eq!(total, base + client, "client {client} query {query}");
            }
        }));
    }
    for client in clients {
        client.await.expect("client task");
    }
}

const SYNC_STANDBY_URL_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_URL_SYNC_STANDBY";

/// The table of the synchronous-standby tests. Each test writes rows with
/// its own ids, so runs do not meet. The tests start at the same time, and two
/// sessions that create one table at once can fail also with `IF NOT EXISTS`:
/// the lock, held to the end of these statements, lets one go after the other.
const SYNC_STANDBY_TABLE_SQL: &str = "SET synchronous_commit = local; \
     SELECT pg_catalog.pg_advisory_xact_lock(7302554); \
     CREATE TABLE IF NOT EXISTS public.stmt_sync_standby_items (id uuid PRIMARY KEY)";

static INSERT_SYNC_STANDBY_ITEM: TypedStatement = TypedStatement::new(
    "stmt_test_insert_sync_standby_item",
    "INSERT INTO public.stmt_sync_standby_items (id) VALUES ($1)",
    &[ParameterType::Uuid],
);

/// The deadline of a write whose commit waits for the absent standby: the
/// core cancels the wait at this deadline.
const SYNC_STANDBY_WRITE_BOUND: Duration = Duration::from_millis(300);

fn required_sync_standby_url() -> String {
    match std::env::var(SYNC_STANDBY_URL_VARIABLE) {
        Ok(url) if !url.trim().is_empty() => url,
        Ok(_) | Err(_) => panic!(
            "{SYNC_STANDBY_URL_VARIABLE} is not set: set it to a server whose \
             synchronous_standby_names names a standby that is not connected"
        ),
    }
}

/// A direct session that commits locally, for the setup and the reads of
/// the synchronous-standby tests.
async fn local_commit_session(url: &str) -> (Client, JoinHandle<()>) {
    let (client, driver) = connect_direct(url).await;
    client
        .batch_execute(SYNC_STANDBY_TABLE_SQL)
        .await
        .expect("create the synchronous-standby table");
    (client, driver)
}

async fn sync_standby_rows(client: &Client, id: Uuid) -> i64 {
    let row = client
        .query_one(
            "SELECT count(*) FROM public.stmt_sync_standby_items WHERE id = $1",
            &[&id],
        )
        .await
        .expect("count the rows of the write");
    row.try_get(0).expect("count column")
}

fn assert_commit_not_answered(failure: &StatementFailure, statement: &str) {
    match failure {
        StatementFailure::OutcomeUnknown {
            statement: failed,
            cause: UnknownOutcomeCause::CommitNotAnswered { .. },
        } => assert_eq!(*failed, statement),
        other => panic!("expected OutcomeUnknown CommitNotAnswered, got {other:?}"),
    }
    assert_eq!(failure.transience(), Transience::Transient);
}

async fn assert_discarded(connection: &mut PooledConnection) {
    match connection
        .query(&PID.bind().finish(), test_deadline())
        .await
    {
        Err(StatementFailure::NotSent {
            cause: NotSentCause::ConnectionDiscarded,
            ..
        }) => {}
        other => panic!("expected NotSent ConnectionDiscarded, got {other:?}"),
    }
}

/// The plan of a pool of one connection that pings no idle connection.
fn one_connection_plan(protocol: StatementProtocol) -> PoolPlan {
    PoolPlan {
        role: PoolRole::Main,
        sizing: PoolSizing::new(1, Reserve::NoReserve).expect("valid sizing"),
        checkout_wait: Duration::from_secs(5),
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        idle_close: IdleClose::Never,
        protocol,
    }
}

fn sync_standby_pool(url: &str, protocol: StatementProtocol) -> CorePool {
    CorePool::new(
        PoolPlan {
            role: PoolRole::Main,
            sizing: PoolSizing::new(1, Reserve::NoReserve).expect("valid sizing"),
            checkout_wait: Duration::from_secs(5),
            idle_ping: IdlePing::Off,
            max_age: ConnectionAge::Unlimited,
            idle_close: IdleClose::Never,
            protocol,
        },
        load_plan(url),
    )
}

/// An autocommit write whose commit waits for the absent standby: the core does
/// not cancel the wait. The outcome is unknown at the deadline, and no other
/// session reads the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(
    not(feature = "sync-standby-fixture-tests"),
    ignore = "needs a server with an absent synchronous standby, PERENNIAL_TEST_DATABASE_URL_SYNC_STANDBY and the feature sync-standby-fixture-tests"
)]
async fn an_autocommit_write_that_waits_for_a_standby_is_unknown_and_nobody_reads_it() {
    let url = required_sync_standby_url();
    let (reader, reader_driver) = local_commit_session(&url).await;
    for protocol in [
        StatementProtocol::PreparedPerConnection,
        StatementProtocol::UnnamedOnly,
    ] {
        let pool = sync_standby_pool(&url, protocol);
        let mut connection = pool
            .checkout(CheckoutClass::Reserved)
            .await
            .expect("checkout");
        let id = Uuid::new_v4();
        let failure = connection
            .execute(
                &INSERT_SYNC_STANDBY_ITEM.bind().value(&id).finish(),
                WorkDeadline::caller_work(SYNC_STANDBY_WRITE_BOUND),
            )
            .await
            .expect_err("the write is not a confirmed commit");
        assert_commit_not_answered(&failure, "stmt_test_insert_sync_standby_item");
        assert_discarded(&mut connection).await;
        assert_eq!(
            sync_standby_rows(&reader, id).await,
            0,
            "{protocol:?}: a write that no standby has was read",
        );
        drop(connection);
        pool.close();
    }
    drop(reader);
    reader_driver.abort();
}

/// A `COMMIT` that waits for the absent standby: the core does not cancel the
/// wait. The outcome is unknown at the deadline, no other session reads the row,
/// and the connection keeps its place in the pool.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(
    not(feature = "sync-standby-fixture-tests"),
    ignore = "needs a server with an absent synchronous standby, PERENNIAL_TEST_DATABASE_URL_SYNC_STANDBY and the feature sync-standby-fixture-tests"
)]
async fn a_commit_that_waits_for_a_standby_is_unknown_and_nobody_reads_it() {
    let url = required_sync_standby_url();
    let (reader, reader_driver) = local_commit_session(&url).await;
    let pool = sync_standby_pool(&url, StatementProtocol::PreparedPerConnection);
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .expect("begin");
    let id = Uuid::new_v4();
    let _inserted = transaction
        .execute(
            &INSERT_SYNC_STANDBY_ITEM.bind().value(&id).finish(),
            test_deadline(),
        )
        .await
        .expect("the insert runs inside the transaction");
    let failure = transaction
        .commit(WorkDeadline::caller_work(SYNC_STANDBY_WRITE_BOUND))
        .await
        .expect_err("the COMMIT is not confirmed");
    assert_commit_not_answered(&failure, perennial_core::db::COMMIT_STATEMENT_NAME);
    assert_eq!(
        FailedTransactionOutcome::of(&failure),
        FailedTransactionOutcome::Unknown
    );
    assert_discarded(&mut connection).await;
    assert_eq!(
        sync_standby_rows(&reader, id).await,
        0,
        "a commit that no standby has was read",
    );
    drop(connection);
    match pool
        .checkout_within(CheckoutClass::Reserved, Duration::from_millis(300))
        .await
    {
        Err(CheckoutFailure::TimedOut { .. }) => {}
        Err(other) => panic!("expected TimedOut, got {other}"),
        Ok(_connection) => panic!("the place of the waiting commit was free"),
    }
    pool.close();
    drop(reader);
    reader_driver.abort();
}
