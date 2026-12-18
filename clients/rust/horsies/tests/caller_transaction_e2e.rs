//! A caller transaction that PostgreSQL already aborted gives `TransactionAlreadyAborted`, and a send on a healthy
//! caller transaction commits with the caller. Both go through `Link::run_caller`, which runs the core's
//! `run_caller_request`.
//!
//! The test needs the `tokio-postgres` feature and `HORSIES_TEST_DATABASE_URL`. Its database prefix is `HORSIES_TEST_DATABASE_PREFIX` (default `horsies_l3m_`).
#![cfg(feature = "tokio-postgres")]

use std::time::Duration;

use horsies::{
    CallerStatementCause, CallerTransactionFailed, Definitions, Execution, NoError, Queue,
    Retention, Retry, Task, TaskSpec, TestRuntime, TestRuntimeReason, TestSettings,
    TransactionSendReason, WaitAnswer,
};

const PSQL: &str = "/Applications/Postgres.app/Contents/Versions/18/bin/psql";
const Q: Queue = Queue::new("caller_q", 1);

/// A scratch database of one test; dropped when it goes out of scope.
struct ScratchDatabase {
    admin_url: String,
    name: String,
    url: String,
}

impl ScratchDatabase {
    fn create(suffix: &str) -> ScratchDatabase {
        let admin_url = std::env::var("HORSIES_TEST_DATABASE_URL")
            .expect("HORSIES_TEST_DATABASE_URL must be set");
        let prefix = std::env::var("HORSIES_TEST_DATABASE_PREFIX")
            .unwrap_or_else(|_| "horsies_l3m_".to_owned());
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
        let status = std::process::Command::new(PSQL)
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
        _attempt: horsies::Attempt,
        input: String,
    ) -> Result<String, horsies::AttemptStop<NoError>> {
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
                caller.send(EchoTask::call("late".to_owned())).await
            };
            match refused {
                Err(TransactionSendReason::CallerTransactionFailed(CallerTransactionFailed {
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
