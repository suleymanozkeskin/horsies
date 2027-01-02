//! A `COMMIT` that has no answer at its deadline, on real pools: it is not
//! cancelled, its connection keeps its place in the pool, and the place is free
//! again after the answer of the server.
//!
//! A deferred trigger holds the `COMMIT`: it waits for an advisory lock that the
//! test holds. So the test decides when the commit ends. A commit that waits for a
//! synchronous standby is held in the same way (`tests/db_statement_layer.rs`).

use super::*;
use crate::db::{
    parse_connection_url, ConnectPurpose, ConnectionEnvironment, IsolationLevel, TypedStatement,
};
use crate::db_test_support::databases::TestDatabase;
use crate::db_test_support::errors::test_deadline;
use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;

/// The deadline of a commit that the test holds.
const COMMIT_BOUND: Duration = Duration::from_millis(300);

/// How long a checkout waits for a place that a commit holds.
const SHORT_WAIT: Duration = Duration::from_millis(300);

/// How long a test waits for a place to be free again: far above the time of one
/// statement, for a loaded host.
const LONG_WAIT: Duration = Duration::from_secs(30);

const SETUP_SQL: &str = "CREATE TABLE late (id int PRIMARY KEY); \
     CREATE FUNCTION wait_at_commit() RETURNS trigger LANGUAGE plpgsql AS \
     $$ BEGIN PERFORM pg_advisory_xact_lock_shared(2916); RETURN NULL; END $$; \
     CREATE CONSTRAINT TRIGGER late_trigger AFTER INSERT ON late \
     DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION wait_at_commit(); \
     CREATE SCHEMA perennial; \
     CREATE FUNCTION perennial.perennial_return_owed_permits() RETURNS void LANGUAGE sql AS \
     $$ SELECT pg_advisory_xact_lock_shared(2916) $$";

static INSERT_LATE: TypedStatement = TypedStatement::new(
    "test_insert_late",
    "INSERT INTO public.late (id) VALUES ($1)",
    &[ParameterType::Int4],
);

static READ_SERVER_PROCESS: TypedStatement =
    TypedStatement::new("test_server_process", "SELECT pg_backend_pid() AS pid", &[]);

/// A database with the table of the late commits, and a session that holds the
/// lock which each commit of a row waits for.
struct HeldCommits {
    database: TestDatabase,
    holder: tokio_postgres::Client,
}

impl HeldCommits {
    async fn new() -> Self {
        let database = TestDatabase::create_empty().await;
        database
            .client()
            .batch_execute(SETUP_SQL)
            .await
            .expect("the table of the late commits");
        let holder = database.connect().await;
        holder
            .batch_execute("SELECT pg_advisory_lock(2916)")
            .await
            .expect("the test holds the commits");
        Self { database, holder }
    }

    async fn release(&self) {
        self.holder
            .batch_execute("SELECT pg_advisory_unlock(2916)")
            .await
            .expect("the test lets the commits end");
    }

    /// A pool of `size` connections that pings none.
    fn pool(&self, size: u32) -> CorePool {
        self.pool_of(PoolSizing::new(size, Reserve::NoReserve).expect("a valid size"))
    }

    fn pool_of(&self, sizing: PoolSizing) -> CorePool {
        let environment = ConnectionEnvironment::isolated();
        let settings = parse_connection_url(self.database.url(), &environment)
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
            sizing,
            checkout_wait: LONG_WAIT,
            idle_ping: IdlePing::Off,
            max_age: ConnectionAge::Unlimited,
            idle_close: perennial_core_model::core::config::idle_close::IdleClose::Never,
            protocol: StatementProtocol::PreparedPerConnection,
        };
        CorePool::new(plan, Arc::new(connect))
    }

    async fn rows(&self) -> i64 {
        self.database
            .client()
            .query_one("SELECT count(*) FROM public.late", &[])
            .await
            .expect("the rows that others can read")
            .get(0)
    }

    /// The sessions of this database whose commit waits for the lock.
    async fn held_sessions(&self) -> i64 {
        self.database
            .client()
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND query = 'COMMIT' AND state = 'active'",
                &[],
            )
            .await
            .expect("the sessions of the test")
            .get(0)
    }
}

/// Inserts row `id` on `connection` and commits it within [`COMMIT_BOUND`].
async fn insert_and_commit(
    connection: &mut PooledConnection,
    id: i32,
) -> Result<(), StatementFailure> {
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, test_deadline())
        .await?;
    let _inserted = transaction
        .execute(&INSERT_LATE.bind().value(&id).finish(), test_deadline())
        .await?;
    transaction
        .commit(WorkDeadline::caller_work(COMMIT_BOUND))
        .await
}

async fn server_process(connection: &mut PooledConnection) -> i32 {
    let rows = connection
        .query(&READ_SERVER_PROCESS.bind().finish(), test_deadline())
        .await
        .expect("the server process of the connection");
    rows[0].get("pid")
}

fn assert_commit_not_answered(outcome: Result<(), StatementFailure>) {
    match outcome {
        Err(StatementFailure::OutcomeUnknown {
            statement: COMMIT_STATEMENT_NAME,
            cause: UnknownOutcomeCause::CommitNotAnswered { bound },
        }) => assert_eq!(bound, COMMIT_BOUND),
        other => panic!("expected CommitNotAnswered, got {other:?}"),
    }
}

async fn assert_no_free_place(pool: &CorePool) {
    match pool
        .checkout_within(CheckoutClass::Reserved, SHORT_WAIT)
        .await
    {
        Err(CheckoutFailure::TimedOut { .. }) => {}
        Err(other) => panic!("expected TimedOut, got {other}"),
        Ok(_connection) => panic!("the place of a commit with no answer was free"),
    }
}

/// A pool that grows by need counts the place of a waiting commit as held: the next checkout waits
/// until the line has stayed for an interval, and only then a second connection opens. After the
/// answer the place is free again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_commit_holds_its_place_in_a_pool_that_grows_by_need() {
    let rule = NeedRule {
        interval: Duration::from_millis(400),
        grows_above: IntervalShare {
            parts: NonZeroU32::new(2).expect("above 0"),
        },
        shrinks_below: IntervalShare {
            parts: NonZeroU32::new(8).expect("above 0"),
        },
        intervals_before_shrink: NonZeroU32::MAX,
    };
    let held = HeldCommits::new().await;
    let sizing = PoolSizing::new(3, Reserve::NoReserve)
        .expect("a valid size")
        .growing(Growth::ByNeed {
            free_size: NonZeroU32::new(1).expect("one connection"),
            rule,
        });
    let pool = held.pool_of(sizing);
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    assert_commit_not_answered(insert_and_commit(&mut connection, 1).await);
    drop(connection);

    let asked = Instant::now();
    let second = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("the pool grows for the call that waits");
    assert!(asked.elapsed() >= rule.interval, "{:?}", asked.elapsed());
    assert_eq!(pool.status().open, 2);

    held.release().await;
    let third = pool
        .checkout_within(CheckoutClass::Reserved, LONG_WAIT)
        .await
        .expect("the place of the commit after its answer");
    assert_eq!(pool.status().open, 2, "no third connection opened");
    drop((second, third));
    pool.close();
    held.database.drop().await;
}

/// The commit goes on after its deadline, nobody reads its row before it ends, and
/// the same connection serves the next checkout after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_with_no_answer_keeps_its_connection_until_the_server_answers() {
    let held = HeldCommits::new().await;
    let pool = held.pool(1);
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let process = server_process(&mut connection).await;

    assert_commit_not_answered(insert_and_commit(&mut connection, 1).await);
    match connection
        .query(&READ_SERVER_PROCESS.bind().finish(), test_deadline())
        .await
    {
        Err(StatementFailure::NotSent {
            cause: NotSentCause::ConnectionDiscarded,
            ..
        }) => {}
        other => panic!("the checkout runs nothing after its commit, got {other:?}"),
    }
    drop(connection);
    assert_no_free_place(&pool).await;
    assert_eq!((held.rows().await, held.held_sessions().await), (0, 1));

    held.release().await;
    let mut next = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("the place is free after the answer");
    assert_eq!(server_process(&mut next).await, process);
    assert_eq!(held.rows().await, 1);
    drop(next);
    pool.close();
    held.database.drop().await;
}

/// A caller that stops waiting inside its commit leaves the same wait behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_whose_caller_was_dropped_keeps_its_place_and_ends() {
    let held = HeldCommits::new().await;
    let pool = held.pool(1);
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, test_deadline())
        .await
        .expect("begin");
    let id = 1_i32;
    let _inserted = transaction
        .execute(&INSERT_LATE.bind().value(&id).finish(), test_deadline())
        .await
        .expect("insert");
    let cut = tokio::time::timeout(COMMIT_BOUND, transaction.commit(test_deadline())).await;
    assert!(cut.is_err(), "the commit ended while the test held it");
    drop(connection);
    assert_no_free_place(&pool).await;

    held.release().await;
    let _next = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("the place is free after the answer");
    assert_eq!(held.rows().await, 1);
    drop(_next);
    pool.close();
    held.database.drop().await;
}

/// The size of the pool is the bound of the sessions that wait on the server. A
/// unit of work that finds no place is not sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commits_with_no_answer_hold_at_most_the_places_of_the_pool() {
    const PLACES: u32 = 2;
    let held = HeldCommits::new().await;
    let pool = held.pool(PLACES);
    let mut not_sent = 0;
    for id in 1..=6 {
        match pool
            .checkout_within(CheckoutClass::Reserved, SHORT_WAIT)
            .await
        {
            Ok(mut connection) => {
                assert_commit_not_answered(insert_and_commit(&mut connection, id).await);
            }
            Err(CheckoutFailure::TimedOut { .. }) => not_sent += 1,
            Err(other) => panic!("expected a place or TimedOut, got {other}"),
        }
    }
    assert_eq!(not_sent, 4);
    assert_eq!(held.held_sessions().await, i64::from(PLACES));
    assert_eq!(pool.status().open, 2);

    held.release().await;
    for _place in 0..PLACES {
        let connection = pool.checkout(CheckoutClass::Reserved).await;
        drop(connection.expect("a place is free after the answer"));
    }
    assert_eq!(held.rows().await, i64::from(PLACES));
    pool.close();
    held.database.drop().await;
}

/// A session that ends while its commit has no answer gives its place back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_session_frees_the_place_of_its_commit() {
    let held = HeldCommits::new().await;
    let pool = held.pool(1);
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let process = server_process(&mut connection).await;
    assert_commit_not_answered(insert_and_commit(&mut connection, 1).await);
    drop(connection);
    assert_no_free_place(&pool).await;

    let _ended = held
        .database
        .client()
        .execute("SELECT pg_terminate_backend($1)", &[&process])
        .await
        .expect("the server ends the session");
    let mut next = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("the place is free after the loss");
    assert_ne!(server_process(&mut next).await, process);
    drop(next);
    pool.close();
    held.database.drop().await;
}

/// The close of the pool ends the wait of its connections at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_close_of_the_pool_ends_the_wait_for_an_answer() {
    let held = HeldCommits::new().await;
    let pool = held.pool(1);
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    assert_commit_not_answered(insert_and_commit(&mut connection, 1).await);
    drop(connection);
    assert_eq!(pool.status().open, 1);

    pool.close();
    let closed = tokio::time::timeout(LONG_WAIT, async {
        while pool.status().open > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(closed.is_ok(), "a connection waits after the close");
    held.release().await;
    held.database.drop().await;
}

/// The return of owed permits can wait for a lock before the `COMMIT`. The server
/// ends it at the deadline, so the answer is sure: nothing committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_owed_return_that_waits_past_the_deadline_is_a_refused_commit() {
    let held = HeldCommits::new().await;
    let pool = held.pool(1);
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let transaction = connection
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, test_deadline())
        .await
        .expect("begin");
    match transaction
        .commit(WorkDeadline::caller_work(COMMIT_BOUND))
        .await
    {
        Err(StatementFailure::StatementRefused {
            statement: COMMIT_STATEMENT_NAME,
            cause: RefusalCause::CancelledAfterBound { bound, .. },
        }) => assert_eq!(bound, COMMIT_BOUND),
        other => panic!("expected CancelledAfterBound, got {other:?}"),
    }
    held.release().await;
    drop(connection);
    pool.close();
    held.database.drop().await;
}

/// One statement that writes with no transaction around it commits at its end, so
/// it has the same rule as a `COMMIT`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_alone_with_no_answer_keeps_its_connection_until_the_server_answers() {
    let held = HeldCommits::new().await;
    let pool = held.pool(1);
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let id = 1_i32;
    match connection
        .execute(
            &INSERT_LATE.bind().value(&id).finish(),
            WorkDeadline::caller_work(COMMIT_BOUND),
        )
        .await
    {
        Err(StatementFailure::OutcomeUnknown {
            cause: UnknownOutcomeCause::CommitNotAnswered { bound },
            ..
        }) => assert_eq!(bound, COMMIT_BOUND),
        other => panic!("expected CommitNotAnswered, got {other:?}"),
    }
    drop(connection);
    assert_no_free_place(&pool).await;
    assert_eq!(held.rows().await, 0);

    held.release().await;
    drop(
        pool.checkout(CheckoutClass::Reserved)
            .await
            .expect("the place is free after the answer"),
    );
    assert_eq!(held.rows().await, 1);
    pool.close();
    held.database.drop().await;
}

/// A write that a later pass repeats is cancelled at its deadline: nothing of it stays, and
/// its place in the pool is free at once, although what it waits for goes on.
#[tokio::test]
async fn a_repeated_write_with_no_answer_is_cancelled_and_frees_its_place() {
    let held = HeldCommits::new().await;
    let pool = held.pool(1);
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("the first checkout");
    let id = 1_i32;
    let refused = connection
        .execute_repeated(
            &INSERT_LATE.bind().value(&id).finish(),
            WorkDeadline::caller_work(COMMIT_BOUND),
        )
        .await
        .expect_err("the write waits past its deadline");
    assert!(refused.waited_in_the_server(), "{refused:?}");
    drop(connection);

    let next = pool
        .checkout_within(CheckoutClass::Reserved, LONG_WAIT)
        .await
        .expect("the place is free while the lock is still held");
    assert_eq!(held.rows().await, 0);
    drop(next);
    held.release().await;
    pool.close();
}

/// PostgreSQL refuses a statement that writes and runs as a read, in tests.
#[tokio::test]
async fn a_write_that_runs_as_a_read_is_refused_in_tests() {
    let held = HeldCommits::new().await;
    let pool = held.pool(1);
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    let id = 1_i32;
    match connection
        .read(&INSERT_LATE.bind().value(&id).finish(), test_deadline())
        .await
    {
        Err(StatementFailure::StatementRefused { cause, .. }) => {
            assert_eq!(cause.server_error().code().code(), "25006");
        }
        other => panic!("expected the refusal of a read-only transaction, got {other:?}"),
    }
    held.release().await;
    drop(connection);
    pool.close();
    held.database.drop().await;
}

static READ_STATEMENT_LIMIT: TypedStatement = TypedStatement::new(
    "test_read_statement_limit",
    "SELECT current_setting('statement_timeout') AS statement_limit",
    &[],
);

fn limit_of(rows: &[Row]) -> String {
    rows[0].get("statement_limit")
}

/// The server ends a statement alone at the limit of the session. A shorter value
/// of the server stays. A transaction whose unit is longer has the value of the
/// server, and the limit is back after it.
#[tokio::test]
async fn a_session_limits_the_statements_that_run_alone() {
    let held = HeldCommits::new().await;
    held.release().await;
    for (of_the_server, alone, in_a_long_unit) in [("0", "40s", "0"), ("7s", "7s", "7s")] {
        held.database
            .client()
            .batch_execute(&format!(
                "ALTER DATABASE \"{}\" SET statement_timeout = '{of_the_server}'",
                held.database.name()
            ))
            .await
            .expect("set the value of the server");
        let pool = held.pool(1);
        let mut connection = pool
            .checkout(CheckoutClass::Reserved)
            .await
            .expect("checkout");
        let read = READ_STATEMENT_LIMIT.bind().finish();
        let before = connection.read(&read, test_deadline()).await;
        assert_eq!(limit_of(&before.expect("read alone")), alone);
        let long = WorkDeadline::caller_work(Duration::from_secs(60));
        let mut transaction = connection
            .begin(IsolationLevel::ReadCommitted, long)
            .await
            .expect("begin");
        let inside = transaction.query(&read, long).await;
        assert_eq!(limit_of(&inside.expect("read inside")), in_a_long_unit);
        transaction.commit(long).await.expect("commit");
        let after = connection.read(&read, test_deadline()).await;
        assert_eq!(limit_of(&after.expect("read after")), alone);
        drop(connection);
        pool.close();
    }
    held.database.drop().await;
}

/// The time between two looks of these tests.
const SHORT_LOOK: Duration = Duration::from_millis(100);

/// A pool of one connection that looks at its server each [`SHORT_LOOK`], after a commit
/// with no answer on a connection to `server`.
async fn pool_with_a_waiting_commit(held: &HeldCommits, server: OpenedTo) -> CorePool {
    let mut pool = held.pool(1);
    pool.kept_commits =
        kept_commits::KeptCommits::with_look_interval(Arc::clone(&pool.connect), SHORT_LOOK);
    let mut connection = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("checkout");
    match server {
        OpenedTo::TheServerOfTheUrl => {}
        OpenedTo::AnotherServer => connection.pooled_mut().server = ServerSeen::of_read(Some(0)),
        OpenedTo::AStandby => connection.pooled_mut().server = ServerSeen::of_read(None),
    }
    assert_commit_not_answered(insert_and_commit(&mut connection, 1).await);
    drop(connection);
    pool
}

/// The server of the waiting connection. A test has one server, so the other one is a
/// connection that carries the start of another server.
enum OpenedTo {
    TheServerOfTheUrl,
    AnotherServer,
    /// The set-up read met a server in recovery.
    AStandby,
}

/// The URL leads to another server than the one of the waiting commit: the connection
/// closes, and the next checkout opens a new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_commit_gives_its_place_back_when_the_url_leads_to_another_server() {
    let held = HeldCommits::new().await;
    let pool = pool_with_a_waiting_commit(&held, OpenedTo::AnotherServer).await;
    let mut next = pool
        .checkout_within(CheckoutClass::Reserved, LONG_WAIT)
        .await
        .expect("the place is free after a look");
    assert!(server_process(&mut next).await > 0);
    drop(next);
    held.release().await;
    pool.close();
    held.database.drop().await;
}

/// The looks change nothing while the URL leads to the server of the waiting commit, and
/// for a connection that did not learn its primary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_commit_keeps_its_place_when_no_other_primary_is_seen() {
    for opened_to in [OpenedTo::TheServerOfTheUrl, OpenedTo::AStandby] {
        let held = HeldCommits::new().await;
        let pool = pool_with_a_waiting_commit(&held, opened_to).await;
        tokio::time::sleep(SHORT_LOOK * 5).await;
        assert_no_free_place(&pool).await;
        assert_eq!(held.held_sessions().await, 1);
        held.release().await;
        drop(
            pool.checkout(CheckoutClass::Reserved)
                .await
                .expect("the place is free after the answer"),
        );
        assert_eq!(held.rows().await, 1);
        pool.close();
        held.database.drop().await;
    }
}

/// Commits that wait at the same time share one look, and a look that began before a
/// commit waited does not count for it.
#[tokio::test]
async fn waiting_commits_share_one_look() {
    let held = HeldCommits::new().await;
    held.release().await;
    let pool = held.pool(1);
    let look = server_look::ServerLook::new(Arc::clone(&pool.connect));
    let looks = || look.looks.load(std::sync::atomic::Ordering::Relaxed);
    let since = Instant::now();
    let (first, second) = tokio::join!(look.reached_since(since), look.reached_since(since));
    assert!(matches!(first, server_look::Reached::Primary(_)));
    assert_eq!((first, looks()), (second, 1));
    assert_eq!(look.reached_since(Instant::now()).await, first);
    assert_eq!(looks(), 2);
    pool.close();
    held.database.drop().await;
}
