//! A caller transaction that PostgreSQL already aborted gives `TransactionAlreadyAborted`, and a send on a healthy
//! caller transaction commits with the caller. Both go through `Link::run_caller`, which runs the core's
//! `run_caller_request`.
//!
//! The test needs the `tokio-postgres` feature and `HORSIES_TEST_DATABASE_URL`. Its database prefix is `HORSIES_TEST_DATABASE_PREFIX` (default `horsies_l3m_`).
#![cfg(feature = "tokio-postgres")]

use std::time::Duration;

use horsies::{
    AppDatabase, CallerStatementCause, CallerTransactionFailed, Client, Config, Database,
    Definitions, Execution, NoError, OutboxInstallDeploy, OutboxInstallInvalid,
    OutboxInstallOutcome, OutboxInstallReason, Queue, RelayWake, Retention, Retry, Task, TaskSpec,
    TestRuntime, TestRuntimeReason, TestSettings, TransactionSendReason, WaitAnswer,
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

#[horsies::task]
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
                "DROP TABLE public.horsies_app_outbox; \
                 CREATE TABLE public.horsies_app_outbox \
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
