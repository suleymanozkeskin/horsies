//! A caller transaction that PostgreSQL already aborted gives `TransactionAlreadyAborted`, and a send on a healthy
//! caller transaction commits with the caller. Both go through `Link::run_caller`, which runs the core's
//! `run_caller_request`.
//!
//! The test needs the `tokio-postgres` feature and `PERENNIAL_TEST_DATABASE_URL`. Its database prefix is `PERENNIAL_TEST_DATABASE_PREFIX` (default `perennial_l3m_`).
#![cfg(feature = "tokio-postgres")]

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::task::Poll;
use std::time::Duration;

use perennial::sets::{TxBatchSendReason, TxSendReason};
use perennial::{
    AppDatabase, BatchItemRefused, BatchSendOutcome, CallerConnection, CallerStatementCause,
    CallerStatementError, CallerTransactionFailed, Client, Config, Database, Definitions,
    DriverFailureCause, Execution, InvalidCallCode, NoError, OutboxInstallOutcome, Queue,
    RelayWake, Retention, Retry, SqlState, Task, TaskSpec, TestRuntime, TestSettings, WaitAnswer,
    sets::{
        BatchSendReason, OutboxInstallDeploy, OutboxInstallInvalid, OutboxInstallReason,
        TestRuntimeReason,
    },
};

use crate::psql;

const Q: Queue = Queue::new("caller_q", 1);

/// A scratch database of one test; dropped when it goes out of scope.
struct ScratchDatabase {
    admin_url: String,
    name: String,
    url: String,
}

impl ScratchDatabase {
    fn create(suffix: &str) -> ScratchDatabase {
        let admin_url = std::env::var("PERENNIAL_TEST_DATABASE_URL")
            .expect("PERENNIAL_TEST_DATABASE_URL must be set");
        let prefix = std::env::var("PERENNIAL_TEST_DATABASE_PREFIX")
            .unwrap_or_else(|_| "perennial_l3m_".to_owned());
        let name = format!("{prefix}{suffix}");
        let (server, _) = admin_url
            .rsplit_once('/')
            .expect("the URL ends with a database name");
        let scratch = ScratchDatabase {
            url: format!("{server}/{name}"),
            admin_url,
            name,
        };
        scratch.statement(&format!("DROP DATABASE IF EXISTS {}", scratch.name));
        scratch.statement(&format!("CREATE DATABASE {}", scratch.name));
        scratch
    }

    fn statement(&self, sql: &str) {
        let status = psql::psql()
            .args([self.admin_url.as_str(), "-v", "ON_ERROR_STOP=1", "-qc", sql])
            .status()
            .expect("psql starts");
        assert!(status.success(), "{sql} failed");
    }
}

impl Drop for ScratchDatabase {
    fn drop(&mut self) {
        self.statement(&format!("DROP DATABASE IF EXISTS {}", self.name));
    }
}

struct EchoTask;

#[perennial::task]
impl Task for EchoTask {
    const NAME: &'static str = "caller_echo";
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }

    async fn run(
        _attempt: perennial::Attempt,
        input: String,
    ) -> Result<String, perennial::AttemptStop<NoError>> {
        Ok(format!("echo:{input}"))
    }
}

fn defs() -> Definitions {
    Definitions::new().task::<EchoTask>()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_on_an_aborted_caller_transaction_is_refused_with_its_own_cause() {
    let database = ScratchDatabase::create("caller_aborted");
    let url = database.url.clone();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |runtime| {
            let (mut pg_client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
                .await
                .expect("tokio-postgres connect");
            let connection_task = tokio::spawn(async move {
                let _ = connection.await;
            });
            let mut pg_tx = pg_client
                .transaction()
                .await
                .expect("begin the transaction");
            // A failed statement aborts the transaction: every later statement gets SQLSTATE 25P02.
            let aborted = pg_tx.execute("SELECT 1 / 0", &[]).await;
            assert!(aborted.is_err(), "the division by zero must fail");
            let refused = {
                let mut caller = runtime.app().transaction(&mut pg_tx);
                caller.now().send(EchoTask::call("late".to_owned())).await
            };
            match refused {
                Err(TxSendReason::CallerTransactionFailed(CallerTransactionFailed {
                    cause,
                    ..
                })) => {
                    assert_eq!(
                        CallerStatementCause::from(cause),
                        CallerStatementCause::TransactionAlreadyAborted
                    );
                }
                other => {
                    panic!("an aborted caller transaction is refused with its cause, got {other:?}")
                }
            }
            drop(pg_tx);
            connection_task.abort();
            Ok(())
        })
        .await;
    scope.expect("scope");
}

/// What the driver of [`FailsOnce`] does with the first statement of a call.
#[derive(Debug, Clone, Copy)]
enum FirstAnswer {
    /// It fails with this cause.
    Fails(DriverFailureCause),
    /// It gives one row with a cell that is no value of any type of the core.
    UnreadableCell,
}

/// A connection that gives `first` for the first statement, and runs every later one.
struct FailsOnce<'t, 'c> {
    transaction: &'t mut tokio_postgres::Transaction<'c>,
    first: Option<FirstAnswer>,
}

impl CallerConnection for FailsOnce<'_, '_> {
    async fn execute(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        CallerConnection::execute(&mut *self.transaction, statement, params).await
    }
    async fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        match self.first.take() {
            Some(FirstAnswer::Fails(cause)) => Err(CallerStatementError {
                cause,
                message: "the text of the driver".to_owned(),
            }),
            Some(FirstAnswer::UnreadableCell) => Ok(vec![vec![Some("no value".to_owned())]]),
            None => CallerConnection::query(&mut *self.transaction, statement, params).await,
        }
    }
}

/// A driver that gives the row of the clock statement of a call twice: a statement of one row that every call in the
/// caller's transaction runs.
struct ClockRowTwice<'t, 'c> {
    transaction: &'t mut tokio_postgres::Transaction<'c>,
}

impl CallerConnection for ClockRowTwice<'_, '_> {
    async fn execute(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        CallerConnection::execute(&mut *self.transaction, statement, params).await
    }
    async fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        let mut rows = CallerConnection::query(&mut *self.transaction, statement, params).await?;
        if statement.contains("perennial_clock_timestamp") {
            let again = rows
                .first()
                .cloned()
                .expect("the clock statement gives its row");
            rows.push(again);
        }
        Ok(rows)
    }
}

/// The answer of `call`, or the payload of the panic that it raised.
async fn caught<F: Future>(call: F) -> Result<F::Output, Box<dyn Any + Send>> {
    let mut call = std::pin::pin!(call);
    std::future::poll_fn(move |context| {
        match std::panic::catch_unwind(AssertUnwindSafe(|| call.as_mut().poll(context))) {
            Ok(Poll::Ready(answer)) => Poll::Ready(Ok(answer)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    })
    .await
}

/// A defect in a batch send: the row of its clock statement comes twice (a send of one item runs one statement of
/// another shape). The core makes the transaction able only to roll back before it raises the defect, so a commit of
/// the caller stores nothing, also not the row that the caller wrote before the send.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_defect_in_a_send_leaves_the_caller_transaction_able_only_to_roll_back() {
    let database = ScratchDatabase::create("caller_defect_rolls_back");
    let url = database.url.clone();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |runtime| {
            let (mut session, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
                .await
                .expect("tokio-postgres connect");
            let connection_task = tokio::spawn(async move {
                let _ = connection.await;
            });
            session
                .batch_execute("CREATE TABLE app_orders (id text PRIMARY KEY)")
                .await
                .expect("create the table of the caller");
            let mut transaction = session.transaction().await.expect("begin");
            transaction
                .execute("INSERT INTO app_orders (id) VALUES ('row')", &[])
                .await
                .expect("the row of the caller");
            let sent = {
                let mut connection = ClockRowTwice {
                    transaction: &mut transaction,
                };
                let mut caller = runtime.app().transaction(&mut connection);
                let items = vec![
                    EchoTask::call("first".to_owned()),
                    EchoTask::call("second".to_owned()),
                ];
                caught(caller.now().send_batch(items)).await
            };
            assert!(
                sent.is_err(),
                "the second row of a one-row statement is a defect"
            );
            let after = transaction.execute("SELECT 1", &[]).await;
            let aborted = after.expect_err("the transaction can only roll back");
            assert_eq!(aborted.code().map(|code| code.code()), Some("25P02"));
            // A commit of an aborted transaction rolls it back.
            let _committed = transaction.commit().await;
            let stored = session
                .query_one(
                    "SELECT (SELECT count(*) FROM app_orders), \
                            (SELECT count(*) FROM perennial.perennial_task_runs)",
                    &[],
                )
                .await
                .expect("count the rows");
            let stored: (i64, i64) = (stored.get(0), stored.get(1));
            assert_eq!(stored, (0, 0), "nothing of the transaction is stored");
            drop(session);
            connection_task.abort();
            Ok(())
        })
        .await;
    scope.expect("scope");
}

/// A server or a driver can fail a statement with a code that the catalogs do not have, or with none. The send answers
/// a refusal that names it, and the transaction can only roll back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_whose_statement_fails_with_no_listed_code_is_refused_and_the_transaction_can_only_roll_back()
 {
    let database = ScratchDatabase::create("caller_driver_failed");
    let url = database.url.clone();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |runtime| {
            let (mut session, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
                .await
                .expect("tokio-postgres connect");
            let connection_task = tokio::spawn(async move {
                let _ = connection.await;
            });
            for (first, expected, in_the_detail) in [
                (
                    FirstAnswer::Fails(DriverFailureCause::RefusedByDatabase {
                        sqlstate: SqlState::parse("26000").expect("a SQLSTATE"),
                    }),
                    CallerStatementCause::SqlstateNotClassified,
                    "SQLSTATE 26000: ",
                ),
                (
                    FirstAnswer::Fails(DriverFailureCause::ConnectionLost),
                    CallerStatementCause::DatabaseConnectionLost,
                    "the text of the driver",
                ),
                (
                    FirstAnswer::Fails(DriverFailureCause::DriverFailed),
                    CallerStatementCause::CallerDriverFailed,
                    "the text of the driver",
                ),
                (
                    FirstAnswer::UnreadableCell,
                    CallerStatementCause::CallerDriverFailed,
                    "",
                ),
            ] {
                let mut transaction = session.transaction().await.expect("begin");
                let refused = {
                    let mut connection = FailsOnce {
                        transaction: &mut transaction,
                        first: Some(first),
                    };
                    let mut caller = runtime.app().transaction(&mut connection);
                    caller.now().send(EchoTask::call("late".to_owned())).await
                };
                let Err(TxSendReason::CallerTransactionFailed(failed)) = refused else {
                    panic!("{first:?}: expected a failed caller transaction, got {refused:?}");
                };
                assert_eq!(
                    CallerStatementCause::from(failed.cause),
                    expected,
                    "{first:?}"
                );
                assert!(failed.detail.contains(in_the_detail), "{failed:?}");
                let after = transaction.execute("SELECT 1", &[]).await;
                let aborted = after.expect_err("the transaction can only roll back");
                assert_eq!(
                    aborted.code().map(|code| code.code()),
                    Some("25P02"),
                    "{first:?}"
                );
            }
            drop(session);
            connection_task.abort();
            Ok(())
        })
        .await;
    scope.expect("scope");
}

/// The server ends the session of the transaction. The send meets the closed connection with its own statement and with
/// the one that makes the transaction able only to roll back, and it answers a refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_on_a_connection_that_the_server_ended_is_refused_as_a_lost_connection() {
    let database = ScratchDatabase::create("caller_connection_ended");
    let url = database.url.clone();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |runtime| {
            let (mut session, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
                .await
                .expect("tokio-postgres connect");
            let connection_task = tokio::spawn(async move {
                let _ = connection.await;
            });
            let mut transaction = session.transaction().await.expect("begin");
            transaction
                .execute("SELECT pg_terminate_backend(pg_backend_pid())", &[])
                .await
                .expect_err("the session ends");
            let refused = {
                let mut caller = runtime.app().transaction(&mut transaction);
                caller.now().send(EchoTask::call("late".to_owned())).await
            };
            let Err(TxSendReason::CallerTransactionFailed(failed)) = refused else {
                panic!("expected a failed caller transaction, got {refused:?}");
            };
            assert_eq!(
                CallerStatementCause::from(failed.cause),
                CallerStatementCause::DatabaseConnectionLost
            );
            drop(transaction);
            connection_task.abort();
            Ok(())
        })
        .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_outbox_creates_the_table_on_a_fresh_app_database_then_answers_already_current() {
    let main = ScratchDatabase::create("outbox_install_main");
    let app = ScratchDatabase::create("outbox_install_app");
    let main_url = main.url.clone();
    let app_url = app.url.clone();
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(main_url.clone()),
        async |_runtime| {
            let config =
                Config::new(Database::new(main_url.clone())).app_database(AppDatabase::new(
                    "orders",
                    app_url.clone(),
                    RelayWake::Poll(Duration::from_millis(100)),
                ));
            let client = Client::create(defs(), config).expect("the client config is valid");
            let first = client.ops().install_outbox("orders").await;
            assert!(
                matches!(first, OutboxInstallOutcome::OutboxInstalled),
                "{first:?}"
            );
            let second = client.ops().install_outbox("orders").await;
            assert!(
                matches!(second, OutboxInstallOutcome::OutboxAlreadyCurrent),
                "{second:?}"
            );
            let unknown = client.ops().install_outbox("not_declared").await;
            match unknown {
                OutboxInstallOutcome::OutboxNotInstalled(OutboxInstallReason::InvalidCall(
                    reason,
                )) => {
                    assert_eq!(reason.code, OutboxInstallInvalid::AppDatabaseNotInConfig);
                }
                other => panic!("an undeclared app database is an invalid call, got {other:?}"),
            }
            let (pg, connection) = tokio_postgres::connect(&app_url, tokio_postgres::NoTls)
                .await
                .expect("tokio-postgres connect to the app database");
            let connection_task = tokio::spawn(async move {
                let _ = connection.await;
            });
            pg.batch_execute(
                "DROP TABLE public.perennial_app_outbox; \
                 CREATE TABLE public.perennial_app_outbox \
                 (command_id uuid PRIMARY KEY, kind smallint NOT NULL)",
            )
            .await
            .expect("replace the outbox table with an old one");
            drop(pg);
            connection_task.abort();
            let old = client.ops().install_outbox("orders").await;
            match old {
                OutboxInstallOutcome::OutboxNotInstalled(OutboxInstallReason::DeployError(
                    reason,
                )) => {
                    assert_eq!(reason.code, OutboxInstallDeploy::AppDatabaseOutboxSchemaOld);
                    assert!(reason.detail.contains("pre-1.0"), "{}", reason.detail);
                    assert!(
                        reason.detail.contains("drop the old table"),
                        "{}",
                        reason.detail
                    );
                }
                other => panic!("an old outbox table is a deploy refusal, got {other:?}"),
            }
            client.close().await;
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

/// Checks that `reason` names the second item of a batch and its priority.
fn assert_second_item_refused(reason: &BatchItemRefused) {
    assert_eq!(reason.item, 1, "{reason:?}");
    assert_eq!(
        reason.cause.code,
        InvalidCallCode::CountOutOfRange,
        "{reason:?}"
    );
    assert_eq!(reason.cause.field, "priority", "{reason:?}");
}

/// The two calls of the test: one send and one batch, each with a priority that the client refuses before the core
/// sees the call.
#[derive(Debug, Clone, Copy)]
enum RefusedByTheClient {
    Send,
    SendBatch,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_that_the_client_refuses_leaves_the_caller_transaction_able_only_to_roll_back() {
    let database = ScratchDatabase::create("caller_client_refusal");
    let url = database.url.clone();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |runtime| {
            let (mut pg_client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
                .await
                .expect("tokio-postgres connect");
            let connection_task = tokio::spawn(async move {
                let _ = connection.await;
            });
            pg_client
                .batch_execute("CREATE TABLE app_orders (id text NOT NULL)")
                .await
                .expect("the table of the app");
            for refused in [RefusedByTheClient::Send, RefusedByTheClient::SendBatch] {
                let mut pg_tx = pg_client
                    .transaction()
                    .await
                    .expect("begin the transaction");
                pg_tx
                    .execute("INSERT INTO app_orders (id) VALUES ('row')", &[])
                    .await
                    .expect("the row of the caller");
                let good = EchoTask::call("good".to_owned());
                let bad = EchoTask::call("bad".to_owned()).priority(0);
                {
                    let mut caller = runtime.app().transaction(&mut pg_tx);
                    match refused {
                        RefusedByTheClient::Send => match caller.now().send(bad).await {
                            Err(TxSendReason::InvalidCall(reason)) => {
                                assert_eq!(reason.field, "priority");
                            }
                            other => panic!("the client refuses the priority, got {other:?}"),
                        },
                        RefusedByTheClient::SendBatch => {
                            match caller.now().send_batch(vec![good, bad]).await {
                                Err(TxBatchSendReason::BatchItemRefused(reason)) => {
                                    assert_second_item_refused(&reason);
                                }
                                other => {
                                    panic!("the client refuses the second item, got {other:?}")
                                }
                            }
                        }
                    }
                }
                let later = pg_tx
                    .execute("SELECT 1", &[])
                    .await
                    .expect_err("a later statement fails in the aborted transaction");
                assert_eq!(later.code().map(|code| code.code()), Some("25P02"));
                // The caller forgets the refusal: PostgreSQL turns the commit into a rollback.
                pg_tx.commit().await.expect("the commit answers");
                let rows = pg_client
                    .query("SELECT id FROM app_orders", &[])
                    .await
                    .expect("read the rows");
                assert!(rows.is_empty(), "{refused:?}: {rows:?}");
            }
            connection_task.abort();
            Ok(())
        })
        .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_of_the_app_names_the_item_that_the_client_refuses() {
    let database = ScratchDatabase::create("caller_batch_item");
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url.clone()),
        async |runtime| {
            let good = EchoTask::call("good".to_owned());
            let bad = EchoTask::call("bad".to_owned()).priority(0);
            match runtime.app().send_batch(vec![good, bad]).await {
                BatchSendOutcome::NotSent(BatchSendReason::BatchItemRefused(reason)) => {
                    assert_second_item_refused(&reason);
                }
                other => panic!("the client refuses the second item, got {other:?}"),
            }
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_on_a_healthy_caller_transaction_commits_with_the_caller() {
    let database = ScratchDatabase::create("caller_commit");
    let url = database.url.clone();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |runtime| {
            let (mut pg_client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
                .await
                .expect("tokio-postgres connect");
            let connection_task = tokio::spawn(async move {
                let _ = connection.await;
            });
            let mut pg_tx = pg_client
                .transaction()
                .await
                .expect("begin the transaction");
            let sent = {
                let mut caller = runtime.app().transaction(&mut pg_tx);
                caller
                    .now()
                    .send(EchoTask::call("on-commit".to_owned()))
                    .await
                    .expect("the send on a healthy transaction")
            };
            pg_tx.commit().await.expect("commit the caller transaction");
            runtime
                .run_until_idle(100)
                .await
                .expect("idle after the commit");
            match runtime
                .app()
                .wait(&sent.run, Duration::from_secs(5))
                .await
                .expect("the run completes")
            {
                WaitAnswer::Completed(output) => assert_eq!(output, "echo:on-commit"),
                other => panic!("the run must complete, got {other:?}"),
            }
            connection_task.abort();
            Ok(())
        })
        .await;
    scope.expect("scope");
}
