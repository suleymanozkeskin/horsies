//! The bound of an idle transaction (`idle_in_transaction_session_timeout`) on
//! real pools: a kept session has it from its setup, and a pool for PgBouncer
//! transaction mode sets it with each `BEGIN`. The server then ends the
//! transaction of a client that stands still, and frees its locks.

use super::*;
use crate::db::{
    parse_connection_url, ConnectPurpose, ConnectionEnvironment, IsolationLevel, PermitReturns,
    SessionLocks, TypedStatement,
};
use crate::db_test_support::databases::TestDatabase;
use crate::db_test_support::errors::test_deadline;
use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;

/// The bound of each unit of work of the test pools.
const UNIT: Duration = Duration::from_secs(1);

/// The bound of an idle transaction of a test pool, as PostgreSQL shows it: [`UNIT`]
/// and [`WORST_END_AFTER_DEADLINE`].
const BOUND_OF_THE_POOL: &str = "11s";

/// How long a test waits for a lock that a standing client holds: the bound, and
/// room for a loaded host.
const LOCK_WAIT: Duration = Duration::from_secs(40);

static READ_BOUND: TypedStatement = TypedStatement::new(
    "test_idle_transaction_bound",
    "SELECT current_setting('idle_in_transaction_session_timeout') AS bound",
    &[],
);

static READ_SERVER_PROCESS: TypedStatement =
    TypedStatement::new("test_server_process", "SELECT pg_backend_pid() AS pid", &[]);

static COUNT_SEEN: TypedStatement =
    TypedStatement::new("test_count_seen", "SELECT count(*) AS seen FROM seen", &[]);

static TAKE_THE_LOCK: TypedStatement = TypedStatement::new(
    "test_take_the_lock",
    "SELECT pg_advisory_xact_lock(2915)::text AS taken",
    &[],
);

/// A pool of one connection on `database`, with units of [`UNIT`].
fn pool_on(database: &TestDatabase, protocol: StatementProtocol) -> CorePool {
    let environment = ConnectionEnvironment::isolated();
    let settings = parse_connection_url(database.url(), &environment)
        .expect("the statement layer accepts a test URL");
    let connect = ConnectPlan::load(
        &settings,
        &environment,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("the connection plan of a test URL loads");
    let plan = PoolPlan {
        role: PoolRole::Main,
        sizing: PoolSizing::new(1, Reserve::NoReserve)
            .expect("one connection with no reserve is a valid size"),
        checkout_wait: Duration::from_secs(30),
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        idle_close: perennial_core_model::core::config::idle_close::IdleClose::Never,
        protocol,
    };
    let deadlines = PoolDeadlines {
        caller_unit: UNIT,
        loop_work: LoopWork::NoLoops,
    };
    CorePool::with_deadlines(plan, Arc::new(connect), deadlines)
}

async fn checkout(pool: &CorePool) -> PooledConnection {
    pool.checkout(CheckoutClass::Batch)
        .await
        .expect("a checkout of a test pool")
}

fn bound_of(rows: &[Row]) -> String {
    rows.first()
        .expect("one row")
        .try_get("bound")
        .expect("the bound column")
}

/// The server process of `connection`: each session has one of its own.
async fn server_process(connection: &mut PooledConnection) -> i32 {
    connection
        .query(&READ_SERVER_PROCESS.bind().finish(), test_deadline())
        .await
        .expect("read the server process")
        .first()
        .expect("one row")
        .try_get("pid")
        .expect("the pid column")
}

/// The bound of the session outside a transaction, on a new pool of `database`.
async fn bound_of_a_session(database: &TestDatabase, protocol: StatementProtocol) -> String {
    let pool = pool_on(database, protocol);
    let mut connection = checkout(&pool).await;
    let rows = connection
        .query(&READ_BOUND.bind().finish(), test_deadline())
        .await
        .expect("read the bound");
    bound_of(&rows)
}

/// Gives each new session of `database` the value `value`.
async fn set_on_the_database(database: &TestDatabase, value: &str) {
    crate::db_test_support::databases::connect(database.url())
        .await
        .batch_execute(&format!(
            "DO $do$ BEGIN EXECUTE format( \
                 'ALTER DATABASE %I SET idle_in_transaction_session_timeout = %L', \
                 current_database(), '{value}'); END $do$"
        ))
        .await
        .expect("set the value of the database");
}

/// A server with no bound, or with a longer one, gets the bound of the pool. A
/// shorter one is the choice of its operator, and it stays.
#[tokio::test]
async fn a_kept_session_has_the_shorter_of_the_bound_of_the_pool_and_of_the_server() {
    let database = TestDatabase::create_empty().await;
    for (server, session) in [
        ("0", BOUND_OF_THE_POOL),
        ("1h", BOUND_OF_THE_POOL),
        ("5s", "5s"),
    ] {
        set_on_the_database(&database, server).await;
        assert_eq!(
            bound_of_a_session(&database, StatementProtocol::PreparedPerConnection).await,
            session,
            "the server has {server}"
        );
    }
    database.drop().await;
}

/// The longest unit of a worker parent is the longer of its beat and the bound of
/// a caller.
#[test]
fn the_bound_covers_the_longest_unit_of_the_pool() {
    let of = |caller: u64, loop_work: LoopWork| {
        PoolDeadlines {
            caller_unit: Duration::from_secs(caller),
            loop_work,
        }
        .idle_transaction_bound()
    };
    let beat = |seconds: u64| LoopWork::WorkerParent {
        beat_interval: Duration::from_secs(seconds),
    };
    assert_eq!(of(30, LoopWork::NoLoops), Duration::from_secs(40));
    assert_eq!(of(30, beat(5)), Duration::from_secs(40));
    assert_eq!(of(30, beat(120)), Duration::from_secs(130));
}

/// The bound inside a transaction whose unit has 20 s, and the one of the session
/// after its commit, on a pool for a transaction pooler.
async fn bounds_of_a_pooled_transaction(database: &TestDatabase) -> (String, String) {
    let pool = pool_on(database, StatementProtocol::UnnamedOnly);
    let mut connection = checkout(&pool).await;
    let read = READ_BOUND.bind().finish();
    let deadline = WorkDeadline::caller_work(Duration::from_secs(20));
    let mut transaction = connection
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .expect("begin");
    let inside = bound_of(
        &transaction
            .query(&read, deadline)
            .await
            .expect("read inside"),
    );
    transaction.commit(deadline).await.expect("commit");
    let after = bound_of(&connection.query(&read, deadline).await.expect("read after"));
    (inside, after)
}

/// The shorter value of the server also holds inside a transaction that a transaction
/// pooler serves.
#[tokio::test]
async fn a_begin_in_transaction_mode_leaves_a_shorter_value_of_the_server() {
    let database = TestDatabase::create_empty().await;
    set_on_the_database(&database, "5s").await;
    let bounds = bounds_of_a_pooled_transaction(&database).await;
    assert_eq!(bounds, ("5s".to_owned(), "5s".to_owned()));
    database.drop().await;
}

/// Behind a transaction pooler the session keeps the value of the server, and each
/// transaction has the bound: a session setting would reach other clients.
#[tokio::test]
async fn a_begin_in_transaction_mode_sets_the_bound_for_its_transaction_only() {
    let database = TestDatabase::create_empty().await;
    let (inside, after) = bounds_of_a_pooled_transaction(&database).await;
    let millis: u64 = inside
        .strip_suffix("ms")
        .and_then(|number| number.parse().ok())
        .or_else(|| {
            inside
                .strip_suffix('s')
                .and_then(|number| number.parse::<u64>().ok())
                .map(|seconds| seconds * 1_000)
        })
        .expect("a bound in milliseconds or seconds");
    assert!(
        (10_000..=30_000).contains(&millis),
        "the time left of 20 s, and 10 s: {inside}"
    );
    assert_eq!(after, "0", "the value of the server after the commit");
    database.drop().await;
}

/// `BEGIN` is one message in both modes. It carries one statement more only where the
/// session is not kept and the value of the server is no limit or a longer one, or
/// where the unit of work can be longer than the statement limit of the session.
#[tokio::test(start_paused = true)]
async fn only_a_begin_that_must_set_the_bound_carries_it() {
    let deadline = WorkDeadline::caller_work(Duration::from_secs(30));
    let begin = TransactionCommand::Begin(IsolationLevel::ReadCommitted, PermitReturns::AtOnce);
    let alone = "BEGIN ISOLATION LEVEL READ COMMITTED";
    let with_the_bound = "BEGIN ISOLATION LEVEL READ COMMITTED; \
                          SET LOCAL idle_in_transaction_session_timeout = '40000ms'";
    let with_the_value_of_the_server = "BEGIN ISOLATION LEVEL READ COMMITTED; \
                                        SET LOCAL statement_timeout TO DEFAULT";
    let held = |statement_limit: Duration| IdleBoundAtBegin::HeldBySession { statement_limit };
    let server =
        |millis: i64| IdleBoundAtBegin::SetForEachTransaction(ServerIdleLimit::of_millis(millis));
    for (idle, text) in [
        (held(Duration::from_secs(40)), alone),
        (
            held(Duration::from_millis(39_999)),
            with_the_value_of_the_server,
        ),
        (server(2_000), alone),
        (server(40_000), alone),
        (server(40_001), with_the_bound),
        (server(0), with_the_bound),
    ] {
        assert_eq!(begin.text(idle, deadline), text, "{idle:?}");
    }
    for command in [
        TransactionCommand::Commit(PermitReturns::AtOnce),
        TransactionCommand::Rollback(SessionLocks::Kept),
        TransactionCommand::Rollback(SessionLocks::Released),
    ] {
        assert_eq!(command.text(server(0), deadline), command.sql());
    }
    // A commit that owes its permit returns limits the statement of the returns to
    // the time left.
    let owing_commit = TransactionCommand::Commit(PermitReturns::OwedUntilCommit);
    assert_eq!(
        owing_commit.text(server(0), deadline),
        format!(
            "SET LOCAL statement_timeout = '30000ms'; {}",
            owing_commit.sql()
        ),
    );
    // A begin that owes its permit returns carries the bound after its own setting.
    let owing = TransactionCommand::Begin(
        IsolationLevel::ReadCommitted,
        PermitReturns::OwedUntilCommit,
    );
    assert_eq!(
        owing.text(server(0), deadline),
        format!(
            "{}; SET LOCAL idle_in_transaction_session_timeout = '40000ms'",
            owing.sql()
        ),
    );
    assert_eq!(
        owing.text(held(Duration::from_secs(40)), deadline),
        owing.sql()
    );
}

/// On a pool for a transaction pooler, the `SET LOCAL` of the `BEGIN` takes no snapshot:
/// a transaction at `REPEATABLE READ` sees what another client commits between its
/// `BEGIN` and its first statement.
#[tokio::test]
async fn the_bound_of_a_pooled_transaction_takes_no_snapshot() {
    let database = TestDatabase::create_empty().await;
    let other = crate::db_test_support::databases::connect(database.url()).await;
    other
        .batch_execute("CREATE TABLE seen (id int)")
        .await
        .expect("a table");
    let pool = pool_on(&database, StatementProtocol::UnnamedOnly);
    let mut connection = checkout(&pool).await;
    let deadline = test_deadline();
    let mut transaction = connection
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .expect("begin");
    other
        .batch_execute("INSERT INTO seen VALUES (1)")
        .await
        .expect("a row after the begin");
    let rows = transaction
        .query(&COUNT_SEEN.bind().finish(), deadline)
        .await
        .expect("the first statement");
    let seen: i64 = rows
        .first()
        .expect("one row")
        .try_get("seen")
        .expect("the count");
    assert_eq!(seen, 1);
    transaction.commit(deadline).await.expect("commit");
    drop(connection);
    database.drop().await;
}

/// A client takes a lock in a transaction on a pool of `protocol` and then stands
/// still with its socket open. Another client gets the lock when the server ends
/// that transaction. The client that goes on again finds nothing committed, and the
/// pool, which has one connection, gives the next call a new session.
async fn a_standing_client_loses_its_locks(protocol: StatementProtocol) {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, protocol);
    let mut connection = checkout(&pool).await;
    let ended_session = server_process(&mut connection).await;
    let unit = WorkDeadline::caller_work(UNIT);
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, unit)
        .await
        .expect("begin");
    transaction
        .query(&TAKE_THE_LOCK.bind().finish(), unit)
        .await
        .expect("take the lock");

    let other = crate::db_test_support::databases::connect(database.url()).await;
    let waited = tokio::time::timeout(
        LOCK_WAIT,
        other.batch_execute("SELECT pg_advisory_xact_lock(2915)"),
    )
    .await;
    assert!(
        matches!(waited, Ok(Ok(()))),
        "{protocol:?}: the lock of a client that stands still is free after its bound: {waited:?}"
    );

    let late = transaction.commit(test_deadline()).await;
    assert!(late.is_err(), "{protocol:?}: nothing committed");
    drop(connection);

    let mut next = checkout(&pool).await;
    assert_ne!(
        server_process(&mut next).await,
        ended_session,
        "{protocol:?}: the next call runs on a new session"
    );
    drop(next);
    database.drop().await;
}

#[tokio::test]
async fn the_server_ends_the_transaction_of_a_client_that_stands_still() {
    tokio::join!(
        a_standing_client_loses_its_locks(StatementProtocol::PreparedPerConnection),
        a_standing_client_loses_its_locks(StatementProtocol::UnnamedOnly),
    );
}
