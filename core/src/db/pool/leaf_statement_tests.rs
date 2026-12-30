//! The prepared leaf statements of a pooled connection, on a real pool
//! ([`PooledConnection::query_leaf`]): a statement is prepared once for a
//! connection and then only run; a statement that leaves the held ones is
//! closed on the server; a statement of a relation that is gone is refused
//! and leaves the held ones; a pool for PgBouncer transaction mode prepares
//! nothing.

use super::*;
use crate::db::{parse_connection_url, ConnectPurpose, ConnectionEnvironment, ParameterType};
use crate::db_test_support::databases::TestDatabase;
use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;

/// The checkout wait of the test pools, and the bound of each unit of work.
const CHECKOUT_WAIT: Duration = Duration::from_secs(30);

/// The runs of one statement in a test that counts them.
const RUNS: u64 = 5;

/// A statement with one parameter and no relation: its text stands for a
/// text that names a leaf.
const ADD_ONE: &str = "SELECT $1::int8 + 1";

/// A statement that reads the table `gone_leaf`.
const COUNT_OF_THE_TABLE: &str = "SELECT count(*) + $1::int8 FROM gone_leaf";

/// A pool of two connections on `database`, with no idle ping and no age
/// limit, that sends its statements with `protocol`. A test holds one
/// checkout for all its statements, so they run on one connection.
pub(super) fn pool_on(database: &TestDatabase, protocol: StatementProtocol) -> CorePool {
    pool_on_url(database.url(), protocol)
}

/// The pool of [`pool_on`] on the database of `url`: the URL of a test
/// database, or the same URL through a relay.
pub(super) fn pool_on_url(url: &str, protocol: StatementProtocol) -> CorePool {
    let environment = ConnectionEnvironment::isolated();
    let settings =
        parse_connection_url(url, &environment).expect("the statement layer accepts a test URL");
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
            idle_close: perennial_core_model::core::config::idle_close::IdleClose::Never,
            protocol,
        },
        Arc::new(connect),
    )
}

pub(super) async fn checkout(pool: &CorePool) -> PooledConnection {
    pool.checkout(CheckoutClass::Batch)
        .await
        .expect("a checkout of a test pool")
}

/// Runs the leaf statement `sql` with `value` and gives its one answer.
async fn run_leaf(
    connection: &mut PooledConnection,
    pool: &CorePool,
    sql: &str,
    value: i64,
) -> Result<i64, StatementFailure> {
    let answer = connection
        .query_leaf(
            "test_leaf_statement",
            CommitOfRun::ShowsNothing,
            sql,
            &[ParameterType::Int8],
            &[&value],
            pool.caller_work_deadline(),
        )
        .await?;
    Ok(answer.rows.first().expect("one row").get(0))
}

/// The answer of the leaf statement `sql` with `value`, which runs.
async fn leaf_answer(
    connection: &mut PooledConnection,
    pool: &CorePool,
    sql: &str,
    value: i64,
) -> i64 {
    run_leaf(connection, pool, sql, value)
        .await
        .expect("the leaf statement runs")
}

/// What the server process of `connection` holds prepared for the text
/// `sql`: the count of its statements, and the count of the plans that
/// their runs used (each run of a prepared statement uses one plan). The
/// read itself is unnamed, so it adds no statement.
async fn held_on_the_server(
    connection: &mut PooledConnection,
    pool: &CorePool,
    sql: &str,
) -> (i64, i64) {
    let answer = connection
        .query_unnamed(
            "test_prepared_statements_of_the_session",
            CommitOfRun::ShowsNothing,
            "SELECT count(*), coalesce(sum(generic_plans + custom_plans), 0)::int8 \
             FROM pg_prepared_statements WHERE statement = $1",
            &[ParameterType::Text],
            &[&sql],
            pool.caller_work_deadline(),
        )
        .await
        .expect("read the prepared statements of the session");
    let row = answer.rows.first().expect("one row");
    (row.get(0), row.get(1))
}

/// Runs the command `sql`, which has no parameter and no row.
pub(super) async fn command(connection: &mut PooledConnection, pool: &CorePool, sql: &str) {
    let _rows = connection
        .execute_unnamed(
            "test_command",
            CommitOfRun::ShowsItsWrites,
            sql,
            &[],
            &[],
            pool.caller_work_deadline(),
        )
        .await
        .expect("run the command of the test");
}

/// Five runs of one text on one connection: one prepare, one server
/// statement, five plans used. A second text is prepared by itself.
#[tokio::test]
async fn a_leaf_statement_is_prepared_once_for_a_connection_and_then_only_run() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, StatementProtocol::PreparedPerConnection);
    let mut connection = checkout(&pool).await;

    let sent_before = pool.statements_sent();
    for _run in 0..RUNS {
        assert_eq!(leaf_answer(&mut connection, &pool, ADD_ONE, 7).await, 8);
    }

    assert_eq!(pool.statements_sent() - sent_before, RUNS);
    assert_eq!(pool.leaf_statements_prepared(), 1);
    let runs = i64::try_from(RUNS).expect("the runs fit i64");
    assert_eq!(
        held_on_the_server(&mut connection, &pool, ADD_ONE).await,
        (1, runs)
    );

    let other_text = "SELECT $1::int8 + 2";
    assert_eq!(leaf_answer(&mut connection, &pool, other_text, 7).await, 9);
    assert_eq!(pool.leaf_statements_prepared(), 2);
    assert_eq!(
        held_on_the_server(&mut connection, &pool, other_text).await,
        (1, 1)
    );

    drop(connection);
    pool.close();
    database.drop().await;
}

/// One text more than a connection holds: the text that was used longest
/// ago leaves the held ones, the server closes its statement, and its next
/// use prepares it again.
#[tokio::test]
async fn a_statement_that_leaves_the_held_ones_is_closed_on_the_server() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, StatementProtocol::PreparedPerConnection);
    let mut connection = checkout(&pool).await;
    let bound = LEAF_STATEMENTS_OF_A_CONNECTION.statements();
    let text_of = |term: usize| format!("SELECT $1::int8 + {term} + 1000");

    for term in 0..=bound {
        let answer = leaf_answer(&mut connection, &pool, &text_of(term), 0).await;
        let expected = i64::try_from(term).expect("the term fits i64") + 1000;
        assert_eq!(answer, expected);
    }

    let prepared = u64::try_from(bound).expect("the bound fits u64") + 1;
    assert_eq!(pool.leaf_statements_prepared(), prepared);
    assert_eq!(
        held_on_the_server(&mut connection, &pool, &text_of(0)).await,
        (0, 0),
        "the first text left the held ones and is closed"
    );
    assert_eq!(
        held_on_the_server(&mut connection, &pool, &text_of(bound)).await,
        (1, 1)
    );
    let held: i64 = connection
        .query_unnamed(
            "test_count_of_the_prepared_statements",
            CommitOfRun::ShowsNothing,
            "SELECT count(*) FROM pg_prepared_statements WHERE statement LIKE $1",
            &[ParameterType::Text],
            &[&"SELECT $1::int8 + % + 1000"],
            pool.caller_work_deadline(),
        )
        .await
        .expect("count the prepared statements of the session")
        .rows
        .first()
        .expect("one row")
        .get(0);
    assert_eq!(held, i64::try_from(bound).expect("the bound fits i64"));

    assert_eq!(
        leaf_answer(&mut connection, &pool, &text_of(0), 0).await,
        1000
    );
    assert_eq!(pool.leaf_statements_prepared(), prepared + 1);

    drop(connection);
    pool.close();
    database.drop().await;
}

/// A held statement whose table is dropped: the next run is refused with
/// `42P01`, the statement leaves the held ones and is closed on the server,
/// and the connection runs on. When the table exists again, the next run
/// prepares the statement again.
#[tokio::test]
async fn a_statement_of_a_relation_that_is_gone_is_refused_and_leaves_the_held_ones() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, StatementProtocol::PreparedPerConnection);
    let mut connection = checkout(&pool).await;
    command(
        &mut connection,
        &pool,
        "CREATE TABLE gone_leaf (id int8 NOT NULL)",
    )
    .await;
    assert_eq!(
        leaf_answer(&mut connection, &pool, COUNT_OF_THE_TABLE, 3).await,
        3
    );
    assert_eq!(pool.leaf_statements_prepared(), 1);

    command(&mut connection, &pool, "DROP TABLE gone_leaf").await;
    let refused = run_leaf(&mut connection, &pool, COUNT_OF_THE_TABLE, 3)
        .await
        .expect_err("the table of the statement is gone");

    assert!(names_a_missing_relation(&refused), "{refused}");
    assert_eq!(
        held_on_the_server(&mut connection, &pool, COUNT_OF_THE_TABLE).await,
        (0, 0),
        "the statement left the held ones and is closed"
    );

    command(
        &mut connection,
        &pool,
        "CREATE TABLE gone_leaf (id int8 NOT NULL)",
    )
    .await;
    assert_eq!(
        leaf_answer(&mut connection, &pool, COUNT_OF_THE_TABLE, 3).await,
        3
    );
    assert_eq!(pool.leaf_statements_prepared(), 2);

    drop(connection);
    pool.close();
    database.drop().await;
}

/// A pool for PgBouncer transaction mode runs a leaf statement with the
/// unnamed statement: no prepare, and no statement on the server.
#[tokio::test]
async fn a_pool_for_pgbouncer_transaction_mode_prepares_no_leaf_statement() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, StatementProtocol::UnnamedOnly);
    let mut connection = checkout(&pool).await;

    for _run in 0..RUNS {
        assert_eq!(leaf_answer(&mut connection, &pool, ADD_ONE, 7).await, 8);
    }

    assert_eq!(pool.leaf_statements_prepared(), 0);
    assert_eq!(
        held_on_the_server(&mut connection, &pool, ADD_ONE).await,
        (0, 0)
    );

    drop(connection);
    pool.close();
    database.drop().await;
}
