//! A caller transaction borrows the transaction of the driver until its last call, and not until the end of its scope.
//! So a program commits, and uses its driver connection again, while the caller transaction is still in scope. Each
//! test is such a program: a caller transaction that holds the borrow for longer does not compile here.
//!
//! Each test with a database makes its own on the server of `PERENNIAL_TEST_DATABASE_URL`
//! (`perennial_test_support::database::TestDatabase`, named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`) and drops
//! it at the end.
#![cfg(all(feature = "sqlx", feature = "tokio-postgres"))]

use std::time::Duration;

use perennial::{
    AppDatabase, Attempt, AttemptStop, CallerStatementError, Client, Config, Database, Definitions,
    DriverFailureCause, DurableFunctionCall, Execution, NoError, OutboxInstallOutcome, RelayWake,
    Retention, Retry, SqlState, Task, TaskSpec, TestRuntime, TestSettings, blocking,
    sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use sqlx::Connection;

const RUNS: &str = "SELECT count(*)::int8 FROM perennial.perennial_task_runs";
const HELD_CALLS: &str = "SELECT count(*)::int8 FROM public.perennial_app_outbox";
const ORDERS: &str = "orders";
/// Two databases of a server that does not exist.
const NO_SERVER: &str = "postgres://postgres@127.0.0.1:1/none";
const NO_ORDERS_SERVER: &str = "postgres://postgres@127.0.0.1:1/orders";

struct Echo;

#[perennial::task]
impl Task for Echo {
    const NAME: &'static str = "caller_borrow_echo";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .cancel_grace(Duration::from_secs(1))
            .retry(Retry::none())
            .retention(Retention::days(1))
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

fn definitions() -> Definitions {
    Definitions::new().task::<Echo>()
}

/// Runs `body` with the app of a test runtime and the URL of its database, whose schema the runtime installed.
async fn with_app<F>(body: F)
where
    F: AsyncFnOnce(&Client, &str),
{
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            body(runtime.app(), database.url()).await;
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime opens and closes");
}

/// Runs `body` with a client that has the app database [`ORDERS`], and the URL of that database, which holds an
/// outbox. No worker relays the outbox, so a held call stays in it.
async fn with_orders<F>(body: F)
where
    F: AsyncFnOnce(&Client, &str),
{
    let orders = TestDatabase::create().await;
    with_app(async |_app: &Client, url: &str| {
        let config = Config::new(Database::new(url)).app_database(AppDatabase::new(
            ORDERS,
            orders.url(),
            RelayWake::Poll(Duration::from_secs(1)),
        ));
        let client = Client::create(definitions(), config).expect("the client");
        let installed = client.ops().install_outbox(ORDERS).await;
        assert!(
            matches!(installed, OutboxInstallOutcome::OutboxInstalled),
            "{installed:?}"
        );
        body(&client, orders.url()).await;
        client.close().await;
    })
    .await;
}

/// A `tokio-postgres` connection to `url`, with its driver task.
async fn tokio_postgres_client(url: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
        .await
        .expect("connect");
    let _driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tokio_postgres_client_is_free_after_the_commit_of_a_caller_transaction() {
    with_app(async |app: &Client, url: &str| {
        let mut client = tokio_postgres_client(url).await;
        for sends in 1..=2_i64 {
            let mut transaction = client.transaction().await.expect("begin");
            let mut caller = app.transaction(&mut transaction);
            let sent = caller.now().send(Echo::call("x".to_owned())).await;
            assert!(sent.is_ok(), "{sent:?}");
            transaction.commit().await.expect("commit");
            let runs = client.query_one(RUNS, &[]).await.expect("count the runs");
            assert_eq!(runs.get::<_, i64>(0), sends);
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tokio_postgres_client_is_free_after_the_commit_of_an_outbox_transaction() {
    with_orders(async |app: &Client, orders_url: &str| {
        let mut client = tokio_postgres_client(orders_url).await;
        for sends in 1..=2_i64 {
            let mut transaction = client.transaction().await.expect("begin");
            let mut caller = app.transaction_in(&mut transaction, ORDERS);
            let held = caller.after_commit().send(Echo::call("x".to_owned())).await;
            assert!(held.is_ok(), "{held:?}");
            transaction.commit().await.expect("commit");
            let calls = client
                .query_one(HELD_CALLS, &[])
                .await
                .expect("count the held calls");
            assert_eq!(calls.get::<_, i64>(0), sends);
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_sqlx_connection_is_free_after_the_commit_of_a_caller_transaction() {
    with_app(async |app: &Client, url: &str| {
        let mut connection = sqlx::PgConnection::connect(url).await.expect("connect");
        for sends in 1..=2_i64 {
            let mut transaction = connection.begin().await.expect("begin");
            let mut caller = app.transaction(&mut transaction);
            let sent = caller.now().send(Echo::call("x".to_owned())).await;
            assert!(sent.is_ok(), "{sent:?}");
            transaction.commit().await.expect("commit");
            let runs = sqlx::query_scalar::<_, i64>(RUNS)
                .fetch_one(&mut connection)
                .await
                .expect("count the runs");
            assert_eq!(runs, sends);
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_sqlx_connection_is_free_after_the_commit_of_an_outbox_transaction() {
    with_orders(async |app: &Client, orders_url: &str| {
        let mut connection = sqlx::PgConnection::connect(orders_url)
            .await
            .expect("connect");
        for sends in 1..=2_i64 {
            let mut transaction = connection.begin().await.expect("begin");
            let mut caller = app.transaction_in(&mut transaction, ORDERS);
            let held = caller.after_commit().send(Echo::call("x".to_owned())).await;
            assert!(held.is_ok(), "{held:?}");
            transaction.commit().await.expect("commit");
            let calls = sqlx::query_scalar::<_, i64>(HELD_CALLS)
                .fetch_one(&mut connection)
                .await
                .expect("count the held calls");
            assert_eq!(calls, sends);
        }
    })
    .await;
}

/// The transaction of a blocking driver: it borrows its driver, which keeps the statements, and its destructor rolls
/// back. Each statement of a call fails, so it needs no server.
struct RefusingTransaction<'d> {
    statements: &'d mut Vec<String>,
}

impl RefusingTransaction<'_> {
    fn refused(&mut self, statement: &str) -> CallerStatementError {
        self.statements.push(statement.to_owned());
        CallerStatementError {
            cause: DriverFailureCause::RefusedByDatabase {
                sqlstate: SqlState::parse("22012").expect("a SQLSTATE"),
            },
            message: "division by zero".to_owned(),
        }
    }
}

impl Drop for RefusingTransaction<'_> {
    fn drop(&mut self) {
        self.statements.push("ROLLBACK".to_owned());
    }
}

impl blocking::CallerConnection for RefusingTransaction<'_> {
    fn execute(&mut self, statement: &str, _params: &[&str]) -> Result<u64, CallerStatementError> {
        Err(self.refused(statement))
    }
    fn query(
        &mut self,
        statement: &str,
        _params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        Err(self.refused(statement))
    }
}

#[test]
fn a_blocking_driver_is_free_after_the_last_call_of_its_caller_transactions() {
    let config = Config::new(Database::new(NO_SERVER)).app_database(AppDatabase::new(
        ORDERS,
        NO_ORDERS_SERVER,
        RelayWake::Poll(Duration::from_secs(1)),
    ));
    let client = blocking::Client::create(definitions(), config).expect("the client");
    let mut statements = Vec::new();

    let mut transaction = RefusingTransaction {
        statements: &mut statements,
    };
    let mut caller = client.transaction(&mut transaction);
    let refused = caller
        .now()
        .start_batch(Vec::<DurableFunctionCall<String, String, NoError>>::new());
    assert!(refused.is_err(), "an empty batch is refused");
    drop(transaction);
    assert_eq!(statements.last().map(String::as_str), Some("ROLLBACK"));

    let mut transaction = RefusingTransaction {
        statements: &mut statements,
    };
    let mut outbox = client.transaction_in(&mut transaction, ORDERS);
    let refused = outbox
        .after_commit()
        .start_batch(Vec::<DurableFunctionCall<String, String, NoError>>::new());
    assert!(refused.is_err(), "an empty batch is refused");
    drop(transaction);
    let rollbacks = statements.iter().filter(|text| *text == "ROLLBACK").count();
    assert_eq!(rollbacks, 2, "{statements:?}");
}
