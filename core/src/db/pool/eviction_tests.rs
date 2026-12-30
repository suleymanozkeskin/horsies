//! The payload limit of a pooled connection, on a real pool: a connection
//! that carried a payload above the limit leaves its pool when its guard
//! drops (a new backend serves the next checkout), and one within the limit
//! goes back to it (the same backend serves the next checkout). A discarded
//! connection, a run dropped before its end included, leaves its pool at the
//! drop of its guard, and so does a connection that another task cancelled.

use super::*;
use crate::core::config::socket::DEFAULT_SOCKET_SETTINGS;
use crate::db::{
    parse_connection_url, ConnectPurpose, ConnectionEnvironment, IsolationLevel, ParameterType,
    TypedStatement,
};
use crate::test_support::TestDatabase;

/// The checkout wait of the test pools, and the bound of each unit of work.
const CHECKOUT_WAIT: Duration = Duration::from_secs(30);

/// How long the server may take to end the backend of a connection that
/// left its pool: the backend ends when it reads the closed socket.
const BACKEND_EXIT_BOUND: Duration = Duration::from_secs(5);

const BACKEND_EXIT_POLL: Duration = Duration::from_millis(20);

/// How long a statement may take to reach the advisory lock that the test
/// holds.
const LOCK_WAIT_BOUND: Duration = Duration::from_secs(10);

/// The advisory lock that the test holds while a statement waits on it.
const HELD_LOCK_KEY: i64 = 731_866;

/// The 4-byte length that a row holds before the bytes of each column.
const COLUMN_LENGTH_BYTES: u64 = 4;

/// One megabyte of a row of many.
const SMALL_ROW_TEXT_BYTES: i32 = 1_048_576;

/// Rows of [`SMALL_ROW_TEXT_BYTES`] whose sum is above the limit.
const SMALL_ROWS: i32 = 9;

static BACKEND_PID: TypedStatement =
    TypedStatement::new("backend_pid", "SELECT pg_backend_pid()", &[]);

static SEND_TEXT: TypedStatement = TypedStatement::new(
    "send_text",
    "SELECT octet_length($1)",
    &[ParameterType::Text],
);

static READ_ROW: TypedStatement =
    TypedStatement::new("read_row", "SELECT repeat('x', $1)", &[ParameterType::Int4]);

static READ_ROWS: TypedStatement = TypedStatement::new(
    "read_rows",
    "SELECT repeat('x', $1) FROM generate_series(1, $2)",
    &[ParameterType::Int4, ParameterType::Int4],
);

/// Waits on the advisory lock `$2` (as long as the test holds it), then
/// reads the length of the text `$1`: the Bind of the text reaches the
/// server before the wait.
static SEND_TEXT_AFTER_LOCK: TypedStatement = TypedStatement::new(
    "send_text_after_lock",
    "SELECT octet_length($1) FROM pg_advisory_xact_lock($2)",
    &[ParameterType::Text, ParameterType::Int8],
);

/// The first row is a text of `$1` bytes; the second fails with
/// `division_by_zero` (22012), a refusal of statement scope.
static READ_ROW_THEN_FAIL: TypedStatement = TypedStatement::new(
    "read_row_then_fail",
    "SELECT CASE WHEN n = 1 THEN repeat('x', $1) ELSE (1 / (n - 2))::text END \
     FROM generate_series(1, 2) AS n",
    &[ParameterType::Int4],
);

static INSERT_BODY: TypedStatement = TypedStatement::new(
    "insert_body",
    "INSERT INTO public.payload_bodies (body) VALUES ($1)",
    &[ParameterType::Text],
);

static COUNT_BODIES: TypedStatement = TypedStatement::new(
    "count_bodies",
    "SELECT count(*) FROM public.payload_bodies",
    &[],
);

fn limit_bytes() -> u64 {
    PAYLOAD_LIMIT.size_bytes()
}

/// A pool of two connections on `database`, with no idle ping and no age
/// limit, that sends its statements with `protocol`.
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
    CorePool::new(
        PoolPlan {
            role: PoolRole::Main,
            sizing: PoolSizing::new(2, Reserve::NoReserve)
                .expect("two connections with no reserve is a valid size"),
            checkout_wait: CHECKOUT_WAIT,
            idle_ping: IdlePing::Off,
            max_age: ConnectionAge::Unlimited,
            idle_close: crate::core::config::idle_close::IdleClose::Never,
            protocol,
        },
        Arc::new(connect),
    )
}

async fn checkout(pool: &CorePool) -> PooledConnection {
    pool.checkout(CheckoutClass::Batch)
        .await
        .expect("a checkout of a test pool")
}

async fn backend_pid(connection: &mut PooledConnection, pool: &CorePool) -> i32 {
    let rows = connection
        .query(&BACKEND_PID.bind().finish(), pool.caller_work_deadline())
        .await
        .expect("read the backend pid");
    rows.first().expect("one row").get(0)
}

/// Sends a text parameter of `bytes` bytes: the driver encodes exactly
/// `bytes` bytes for it.
async fn send_text(connection: &mut PooledConnection, pool: &CorePool, bytes: u64) {
    let text = "x".repeat(usize::try_from(bytes).expect("a test size fits usize"));
    let rows = connection
        .query(
            &SEND_TEXT.bind().value(&text).finish(),
            pool.caller_work_deadline(),
        )
        .await
        .expect("the server reads the text");
    let length: i32 = rows.first().expect("one row").get(0);
    assert_eq!(u64::try_from(length).expect("a length"), bytes);
}

/// Reads one row of one text column of `row_bytes` bytes, its length
/// included.
async fn read_row(connection: &mut PooledConnection, pool: &CorePool, row_bytes: u64) {
    let repeat = i32::try_from(row_bytes - COLUMN_LENGTH_BYTES).expect("a test size fits int4");
    let rows = connection
        .query(
            &READ_ROW.bind().value(&repeat).finish(),
            pool.caller_work_deadline(),
        )
        .await
        .expect("the server sends the row");
    let row = rows.first().expect("one row");
    assert_eq!(
        u64::try_from(row.raw_size_bytes()).expect("a size"),
        row_bytes
    );
}

/// Waits until the server has no backend `pid`.
async fn wait_until_backend_ended(database: &TestDatabase, pid: i32) {
    let bound = Instant::now() + BACKEND_EXIT_BOUND;
    loop {
        let alive: i64 = database
            .client()
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE pid = $1",
                &[&pid],
            )
            .await
            .expect("read the backends")
            .get(0);
        if alive == 0 {
            return;
        }
        assert!(
            Instant::now() < bound,
            "backend {pid} still runs {BACKEND_EXIT_BOUND:?} after its connection left the pool",
        );
        tokio::time::sleep(BACKEND_EXIT_POLL).await;
    }
}

/// Waits until backend `pid` waits on a lock.
async fn wait_until_backend_waits_on_a_lock(database: &TestDatabase, pid: i32) {
    let bound = Instant::now() + LOCK_WAIT_BOUND;
    loop {
        let waiting: i64 = database
            .client()
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock'",
                &[&pid],
            )
            .await
            .expect("read the backends")
            .get(0);
        if waiting == 1 {
            return;
        }
        assert!(
            Instant::now() < bound,
            "backend {pid} did not wait on the held lock within {LOCK_WAIT_BOUND:?}",
        );
        tokio::time::sleep(BACKEND_EXIT_POLL).await;
    }
}

/// Drops `connection` and checks that its connection left `pool` at once
/// (the pool holds none), that its backend ends, and that the next checkout
/// gets a new backend.
async fn assert_evicted(
    database: &TestDatabase,
    pool: &CorePool,
    connection: PooledConnection,
    pid: i32,
    case: &str,
) {
    drop(connection);
    assert_eq!(
        pool.status().open,
        0,
        "{case}: the connection left the pool"
    );
    wait_until_backend_ended(database, pid).await;
    let mut next = checkout(pool).await;
    assert_ne!(backend_pid(&mut next, pool).await, pid, "{case}");
}

/// Drops `connection` and checks that its connection went back to `pool`,
/// and that the next checkout gets the same backend.
async fn assert_kept(pool: &CorePool, connection: PooledConnection, pid: i32, case: &str) {
    drop(connection);
    let status = pool.status();
    assert_eq!(
        (status.open, status.idle),
        (1, 1),
        "{case}: back in the pool"
    );
    let mut next = checkout(pool).await;
    assert_eq!(backend_pid(&mut next, pool).await, pid, "{case}");
}

/// A statement that sent one byte more than the limit, under each
/// statement protocol: the connection runs on until its guard drops, then
/// leaves the pool at once with its backend, and counts once.
#[tokio::test]
async fn an_oversized_write_closes_its_connection_on_return() {
    let database = TestDatabase::create_empty().await;
    for protocol in [
        StatementProtocol::PreparedPerConnection,
        StatementProtocol::UnnamedOnly,
    ] {
        let pool = pool_on(&database, protocol);
        let mut connection = checkout(&pool).await;
        let pid = backend_pid(&mut connection, &pool).await;
        send_text(&mut connection, &pool, limit_bytes() + 1).await;
        assert_eq!(
            backend_pid(&mut connection, &pool).await,
            pid,
            "{protocol:?}: the connection runs on until its guard drops",
        );
        assert_evicted(&database, &pool, connection, pid, &format!("{protocol:?}")).await;
        assert_eq!(pool.oversized_evictions(), 1, "{protocol:?}");
        pool.close();
    }
    database.drop().await;
}

/// A statement and a row well within the limit: the connection goes back
/// to the pool, the next checkout reuses its backend, nothing is counted.
#[tokio::test]
async fn a_connection_within_the_limit_goes_back_to_its_pool() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, StatementProtocol::PreparedPerConnection);
    let mut connection = checkout(&pool).await;
    let pid = backend_pid(&mut connection, &pool).await;
    send_text(&mut connection, &pool, 1_024).await;
    read_row(&mut connection, &pool, 1_024).await;
    assert_kept(&pool, connection, pid, "small payloads").await;
    assert_eq!(pool.oversized_evictions(), 0);
    pool.close();
    database.drop().await;
}

/// A statement that sent exactly the limit, and a row of exactly the limit
/// (its column length included): the connection goes back to the pool.
#[tokio::test]
async fn a_payload_of_exactly_the_limit_keeps_its_connection() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, StatementProtocol::PreparedPerConnection);
    let mut connection = checkout(&pool).await;
    let pid = backend_pid(&mut connection, &pool).await;
    send_text(&mut connection, &pool, limit_bytes()).await;
    read_row(&mut connection, &pool, limit_bytes()).await;
    assert_kept(&pool, connection, pid, "payloads of exactly the limit").await;
    assert_eq!(pool.oversized_evictions(), 0);
    pool.close();
    database.drop().await;
}

/// A row one byte above the limit: the connection leaves the pool on
/// return, as after an oversized write.
#[tokio::test]
async fn an_oversized_read_closes_its_connection_on_return() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, StatementProtocol::PreparedPerConnection);
    let mut connection = checkout(&pool).await;
    let pid = backend_pid(&mut connection, &pool).await;
    read_row(&mut connection, &pool, limit_bytes() + 1).await;
    assert_evicted(&database, &pool, connection, pid, "an oversized row").await;
    assert_eq!(pool.oversized_evictions(), 1);
    pool.close();
    database.drop().await;
}

/// A result whose rows sum above the limit, each row within it: the read
/// buffer grows to the largest row only, so the connection goes back to
/// the pool.
#[tokio::test]
async fn a_result_of_rows_within_the_limit_keeps_its_connection() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, StatementProtocol::PreparedPerConnection);
    let mut connection = checkout(&pool).await;
    let pid = backend_pid(&mut connection, &pool).await;
    let rows = connection
        .query(
            &READ_ROWS
                .bind()
                .value(&SMALL_ROW_TEXT_BYTES)
                .value(&SMALL_ROWS)
                .finish(),
            pool.caller_work_deadline(),
        )
        .await
        .expect("the server sends the rows");
    let total: usize = rows.iter().map(Row::raw_size_bytes).sum();
    assert!(
        u64::try_from(total).expect("a size") > limit_bytes(),
        "the rows sum above the limit: {total}",
    );
    drop(rows);
    assert_kept(&pool, connection, pid, "many rows within the limit").await;
    assert_eq!(pool.oversized_evictions(), 0);
    pool.close();
    database.drop().await;
}

/// An oversized statement inside a transaction: a later statement of the
/// transaction runs, the transaction commits, the connection runs on after
/// the commit, and it leaves the pool when its guard drops.
#[tokio::test]
async fn an_oversized_statement_in_a_transaction_commits_then_leaves_the_pool() {
    let database = TestDatabase::create_empty().await;
    database
        .client()
        .batch_execute("CREATE TABLE public.payload_bodies (body text NOT NULL)")
        .await
        .expect("create the table of the bodies");
    let pool = pool_on(&database, StatementProtocol::PreparedPerConnection);
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout(&pool).await;
    let pid = backend_pid(&mut connection, &pool).await;
    let body = "x".repeat(usize::try_from(limit_bytes() + 1).expect("fits usize"));

    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, deadline)
        .await
        .expect("begin");
    let inserted = transaction
        .execute(&INSERT_BODY.bind().value(&body).finish(), deadline)
        .await
        .expect("the oversized insert runs in the transaction");
    assert_eq!(inserted, 1);
    let rows = transaction
        .query(&COUNT_BODIES.bind().finish(), deadline)
        .await
        .expect("a later statement of the transaction runs");
    assert_eq!(rows.first().expect("one row").get::<_, i64>(0), 1);
    transaction
        .commit(deadline)
        .await
        .expect("the transaction commits");
    assert_eq!(backend_pid(&mut connection, &pool).await, pid);

    assert_evicted(&database, &pool, connection, pid, "after the commit").await;
    assert_eq!(pool.oversized_evictions(), 1);
    let committed: i64 = database
        .client()
        .query_one(
            "SELECT count(*) FROM public.payload_bodies WHERE octet_length(body) = $1",
            &[&i32::try_from(body.len()).expect("fits int4")],
        )
        .await
        .expect("read the committed bodies")
        .get(0);
    assert_eq!(committed, 1);
    pool.close();
    database.drop().await;
}

/// A discarded connection leaves the pool at once, within the limit or
/// after an oversized statement, and is not counted: the failure, not the
/// payload, ends it.
#[tokio::test]
async fn a_discarded_connection_leaves_its_pool_at_once_and_is_not_counted() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, StatementProtocol::PreparedPerConnection);

    let mut within = checkout(&pool).await;
    let within_pid = backend_pid(&mut within, &pool).await;
    within.discard();
    drop(within);
    assert_eq!(
        pool.status().open,
        0,
        "the discarded connection within the limit left the pool"
    );
    wait_until_backend_ended(&database, within_pid).await;

    let mut oversized = checkout(&pool).await;
    let pid = backend_pid(&mut oversized, &pool).await;
    send_text(&mut oversized, &pool, limit_bytes() + 1).await;
    oversized.discard();
    drop(oversized);
    assert_eq!(
        pool.status().open,
        0,
        "the oversized connection left the pool"
    );
    wait_until_backend_ended(&database, pid).await;
    assert_eq!(pool.oversized_evictions(), 0);
    pool.close();
    database.drop().await;
}

/// Another task cancels the statement of an open transaction through the
/// cancel target of the transaction. The transaction ends as after each other
/// refusal, and the connection leaves the pool when its guard drops: a cancel
/// request names the session, so one that comes late could end a statement of
/// the next checkout. Not counted: no payload ends it.
#[tokio::test]
async fn a_connection_that_another_task_cancelled_leaves_its_pool_after_its_transaction() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, StatementProtocol::PreparedPerConnection);
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout(&pool).await;
    let pid = backend_pid(&mut connection, &pool).await;
    database
        .client()
        .execute("SELECT pg_advisory_lock($1)", &[&HELD_LOCK_KEY])
        .await
        .expect("hold the advisory lock");
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, deadline)
        .await
        .expect("begin");
    let session = transaction.cancel_target();
    transaction.expect_late_cancel();

    let text = "x".to_owned();
    let statement = SEND_TEXT_AFTER_LOCK
        .bind()
        .value(&text)
        .value(&HELD_LOCK_KEY)
        .finish();
    let (waited, sent) = tokio::join!(transaction.query(&statement, deadline), async {
        wait_until_backend_waits_on_a_lock(&database, pid).await;
        session.send().await
    });
    assert!(matches!(sent, CancelRequestOutcome::Sent), "{sent:?}");
    match waited {
        Err(StatementFailure::StatementRefused {
            cause: RefusalCause::Server(error),
            ..
        }) => assert_eq!(error.code(), &SqlState::QUERY_CANCELED),
        other => panic!("expected the cancel of the statement, got {other:?}"),
    }
    assert!(
        matches!(
            transaction.rollback(deadline).await,
            crate::db::RollbackOutcome::RolledBack
        ),
        "the session runs its rollback"
    );

    assert_evicted(&database, &pool, connection, pid, "a cancelled session").await;
    assert_eq!(pool.oversized_evictions(), 0);
    pool.close();
    database.drop().await;
}

/// A read dropped after the driver sent its Bind of one byte more than the
/// limit (the server waits on a lock that the test holds): the connection
/// is discarded and leaves the pool when its guard drops, with the buffers
/// of that Bind. Nothing goes back to the idle queue; the next checkout
/// gets a new backend. Not counted: the drop, not the payload, ends it.
#[tokio::test]
async fn a_run_dropped_after_an_oversized_bind_leaves_its_pool_at_once() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, StatementProtocol::PreparedPerConnection);
    let mut connection = checkout(&pool).await;
    let pid = backend_pid(&mut connection, &pool).await;
    database
        .client()
        .execute("SELECT pg_advisory_lock($1)", &[&HELD_LOCK_KEY])
        .await
        .expect("hold the advisory lock");
    let text = "x".repeat(usize::try_from(limit_bytes() + 1).expect("fits usize"));
    let statement = SEND_TEXT_AFTER_LOCK
        .bind()
        .value(&text)
        .value(&HELD_LOCK_KEY)
        .finish();

    let mut run = Box::pin(connection.read(&statement, pool.caller_work_deadline()));
    tokio::select! {
        ended = &mut run => panic!("the run ended while the test held its lock: {ended:?}"),
        () = wait_until_backend_waits_on_a_lock(&database, pid) => {}
    }
    drop(run);
    drop(connection);
    assert_eq!(
        pool.status().open,
        0,
        "the connection of the dropped run left the pool"
    );

    database
        .client()
        .execute("SELECT pg_advisory_unlock($1)", &[&HELD_LOCK_KEY])
        .await
        .expect("release the advisory lock");
    wait_until_backend_ended(&database, pid).await;
    let mut next = checkout(&pool).await;
    assert_ne!(backend_pid(&mut next, &pool).await, pid);
    assert_eq!(pool.oversized_evictions(), 0);
    drop(next);
    pool.close();
    database.drop().await;
}

/// A row one byte above the limit, then a refusal of statement scope in the
/// same result: the refusal keeps the connection usable, the row read
/// before it counts, and the connection leaves the pool on return.
#[tokio::test]
async fn an_oversized_row_before_a_refusal_closes_its_connection_on_return() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, StatementProtocol::PreparedPerConnection);
    let mut connection = checkout(&pool).await;
    let pid = backend_pid(&mut connection, &pool).await;
    let repeat = i32::try_from(limit_bytes() + 1 - COLUMN_LENGTH_BYTES).expect("fits int4");

    let refused = connection
        .query(
            &READ_ROW_THEN_FAIL.bind().value(&repeat).finish(),
            pool.caller_work_deadline(),
        )
        .await;
    match refused {
        Err(StatementFailure::StatementRefused {
            cause: RefusalCause::Server(error),
            ..
        }) => assert_eq!(error.code(), &SqlState::DIVISION_BY_ZERO),
        other => panic!("expected the refusal of the second row, got {other:?}"),
    }
    assert_eq!(
        backend_pid(&mut connection, &pool).await,
        pid,
        "the refusal keeps the connection usable",
    );
    assert_evicted(
        &database,
        &pool,
        connection,
        pid,
        "an oversized row before a refusal",
    )
    .await;
    assert_eq!(pool.oversized_evictions(), 1);
    pool.close();
    database.drop().await;
}

/// Each connection that leaves for its payload counts once in the tally of
/// its core handle: two oversized statements on one checkout count once, a
/// connection within the limit counts nothing, and the pool of the database
/// steps of the handle counts in the same tally. A closed handle opens no
/// connection again and keeps its tally.
#[tokio::test]
async fn each_eviction_counts_once_in_the_tally_of_its_handle() {
    let database = TestDatabase::create_empty().await;
    let handle = crate::broker::pools::handle_for_test_url(database.url());
    let above = limit_bytes() + 1;

    let open = handle.pools().expect("the pools of a test handle");
    let pool = open.main();
    let mut twice = checkout(pool).await;
    send_text(&mut twice, pool, above).await;
    send_text(&mut twice, pool, above).await;
    drop(twice);
    assert_eq!(handle.oversized_evictions(), 1);

    let mut read = checkout(pool).await;
    read_row(&mut read, pool, above).await;
    drop(read);
    assert_eq!(handle.oversized_evictions(), 2);

    let mut small = checkout(pool).await;
    send_text(&mut small, pool, 1_024).await;
    drop(small);
    assert_eq!(handle.oversized_evictions(), 2);
    drop(open);

    let steps = handle
        .database_step_pool(NonZeroU32::MIN, false)
        .expect("the pool of the database steps");
    let mut step = checkout(&steps).await;
    send_text(&mut step, &steps, above).await;
    drop(step);
    assert_eq!(handle.oversized_evictions(), 3);
    steps.close();

    let _closed = handle.close().await;
    let closed = handle.pools().expect("the closed pools");
    assert!(matches!(
        closed.main().checkout(CheckoutClass::Batch).await,
        Err(CheckoutFailure::PoolClosed { .. })
    ));
    assert_eq!(handle.oversized_evictions(), 3);
    database.drop().await;
}

/// Named statements need a connection that keeps its session: a pool that can be behind
/// PgBouncer in transaction mode gives its driver client to nobody.
#[tokio::test]
#[should_panic(expected = "its connections may not keep their session")]
async fn a_pool_of_unnamed_statements_gives_no_client_for_named_ones() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, StatementProtocol::UnnamedOnly);
    let mut connection = checkout(&pool).await;

    let _client = connection.session_client_mut();
}

static SEND_BYTES_AND_NUMBERS: TypedStatement = TypedStatement::new(
    "send_bytes_and_numbers",
    "SELECT octet_length($1) + $2 + $3",
    &[
        ParameterType::Bytea,
        ParameterType::Int4,
        ParameterType::Int4,
    ],
);

/// Sends `value` and two numbers after it.
async fn send_bytes_and_numbers(connection: &mut PooledConnection, pool: &CorePool, value: &[u8]) {
    let statement = SEND_BYTES_AND_NUMBERS
        .bind()
        .value(&value)
        .value(&1_i32)
        .value(&2_i32)
        .finish();
    let rows = connection
        .query(&statement, pool.caller_work_deadline())
        .await
        .expect("send the bytes");
    assert_eq!(rows.len(), 1);
}

/// A connection that sent a large value with smaller ones after it keeps the size
/// of the statement, and not twice that: the buffer is made once, for all values.
/// The heap of this thread has the driver's task too (one thread).
#[tokio::test]
async fn a_kept_connection_holds_the_size_of_its_largest_statement_once() {
    use crate::test_support::allocator::held_bytes_of_this_thread;

    let database = TestDatabase::create_empty().await;
    let value = vec![b'x'; 4 * 1_048_576];
    let once = isize::try_from(value.len()).expect("the size of the value");
    for protocol in [
        StatementProtocol::PreparedPerConnection,
        StatementProtocol::UnnamedOnly,
    ] {
        let pool = pool_on(&database, protocol);
        let mut connection = checkout(&pool).await;
        send_bytes_and_numbers(&mut connection, &pool, b"").await;
        let before = held_bytes_of_this_thread();
        for _ in 0..3 {
            send_bytes_and_numbers(&mut connection, &pool, &value).await;
        }
        send_bytes_and_numbers(&mut connection, &pool, b"").await;
        let kept = held_bytes_of_this_thread() - before;
        assert!(
            kept < once + once / 2,
            "{protocol:?}: the connection keeps {kept} bytes after a value of {once}"
        );
    }
}
