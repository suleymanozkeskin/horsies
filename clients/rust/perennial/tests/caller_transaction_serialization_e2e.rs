//! A send inside a serializable caller transaction that meets SQLSTATE 40001 is refused with
//! `CallerTransactionFailed(DatabaseTransactionConflict)` and the retry condition `AFTER_CALLER_TRANSACTION_RESTART`;
//! the restarted transaction sends and commits. The scenario runs through both caller transaction adapters
//! (`sqlx` and `tokio-postgres`), and the detail of each refusal names the server message.
#![cfg(all(feature = "sqlx", feature = "tokio-postgres"))]

use std::time::Duration;

use perennial::sets::{TxSendCallerCause, TxSendReason};
use perennial::{
    Attempt, AttemptStop, CallerStatementCause, Definitions, Execution, NoError, Reason, Retention,
    Retry, RetryCondition, Task, TaskSpec, TestRuntime, TestSettings, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use sqlx::Connection;

struct DoubleTask;

#[perennial::task]
impl Task for DoubleTask {
    const NAME: &'static str = "caller_serialization_double";
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .cancel_grace(Duration::from_secs(1))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }

    async fn run(_attempt: Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input * 2)
    }
}

fn definitions() -> Definitions {
    Definitions::new().task::<DoubleTask>()
}

fn assert_serialization_refusal(outcome: Result<impl std::fmt::Debug, TxSendReason>) {
    match outcome {
        Err(TxSendReason::CallerTransactionFailed(failed)) => {
            assert_eq!(
                failed.retry(),
                RetryCondition::AfterCallerTransactionRestart
            );
            assert_eq!(failed.cause, TxSendCallerCause::DatabaseTransactionConflict);
            assert_eq!(
                CallerStatementCause::from(failed.cause),
                CallerStatementCause::DatabaseTransactionConflict
            );
            assert!(
                failed.detail.contains("could not serialize access"),
                "{}",
                failed.detail
            );
        }
        other => {
            panic!("the loser send must be refused with CallerTransactionFailed, got {other:?}")
        }
    }
}

async fn check_through_sqlx(url: &str) {
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(url.to_owned()),
        async |runtime| {
            let mut winner_connection = sqlx::PgConnection::connect(url)
                .await
                .expect("connect the winner transaction");
            let mut loser_connection = sqlx::PgConnection::connect(url)
                .await
                .expect("connect the loser transaction");

            let mut winner = winner_connection.begin().await.expect("begin the winner");
            let mut loser = loser_connection.begin().await.expect("begin the loser");
            sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
                .execute(&mut *winner)
                .await
                .expect("set the winner serializable");
            sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
                .execute(&mut *loser)
                .await
                .expect("set the loser serializable");
            sqlx::query("SELECT count(*) FROM perennial.perennial_task_runs")
                .fetch_one(&mut *winner)
                .await
                .expect("take the winner snapshot");
            sqlx::query("SELECT count(*) FROM perennial.perennial_task_runs")
                .fetch_one(&mut *loser)
                .await
                .expect("take the loser snapshot");

            {
                let mut transaction = runtime.app().transaction(&mut winner);
                transaction
                    .now()
                    .send(DoubleTask::call(1))
                    .await
                    .expect("the winner send");
            }
            winner.commit().await.expect("commit the winner");

            let refused = {
                let mut transaction = runtime.app().transaction(&mut loser);
                transaction.now().send(DoubleTask::call(2)).await
            };
            assert_serialization_refusal(refused);

            let aborted = sqlx::query("SELECT 1").execute(&mut *loser).await;
            let aborted_code = match aborted {
                Err(sqlx::Error::Database(error)) => error.code().map(|code| code.into_owned()),
                Err(other) => panic!("the aborted statement failed differently: {other:?}"),
                Ok(_) => None,
            };
            assert_eq!(
                aborted_code.as_deref(),
                Some("25P02"),
                "the failed send must leave the loser transaction aborted"
            );
            loser.rollback().await.expect("roll back the loser");
            assert_eq!(
                sqlx_run_count(&mut winner_connection).await,
                1,
                "the refused send wrote nothing"
            );

            let mut retry = loser_connection
                .begin()
                .await
                .expect("begin the retry transaction");
            sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
                .execute(&mut *retry)
                .await
                .expect("set the retry serializable");
            sqlx::query("SELECT count(*) FROM perennial.perennial_task_runs")
                .fetch_one(&mut *retry)
                .await
                .expect("take the retry snapshot");
            {
                let mut transaction = runtime.app().transaction(&mut retry);
                transaction
                    .now()
                    .send(DoubleTask::call(2))
                    .await
                    .expect("the retry send");
            }
            retry.commit().await.expect("commit the retry");
            assert_eq!(
                sqlx_run_count(&mut winner_connection).await,
                2,
                "the restarted transaction sends"
            );

            winner_connection.close().await.expect("close the winner");
            loser_connection.close().await.expect("close the loser");
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

async fn sqlx_run_count(connection: &mut sqlx::PgConnection) -> i64 {
    sqlx::query_scalar::<_, i64>("SELECT count(*)::int8 FROM perennial.perennial_task_runs")
        .fetch_one(connection)
        .await
        .expect("read the task run count")
}

async fn check_through_tokio_postgres(url: &str) {
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(url.to_owned()),
        async |runtime| {
            let (mut winner_client, winner_connection) =
                tokio_postgres::connect(url, tokio_postgres::NoTls)
                    .await
                    .expect("connect the winner transaction");
            let winner_task = tokio::spawn(async move {
                let _ = winner_connection.await;
            });
            let (mut loser_client, loser_connection) =
                tokio_postgres::connect(url, tokio_postgres::NoTls)
                    .await
                    .expect("connect the loser transaction");
            let loser_task = tokio::spawn(async move {
                let _ = loser_connection.await;
            });

            let mut winner = winner_client.transaction().await.expect("begin the winner");
            let mut loser = loser_client.transaction().await.expect("begin the loser");
            winner
                .execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", &[])
                .await
                .expect("set the winner serializable");
            loser
                .execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", &[])
                .await
                .expect("set the loser serializable");
            winner
                .query("SELECT count(*) FROM perennial.perennial_task_runs", &[])
                .await
                .expect("take the winner snapshot");
            loser
                .query("SELECT count(*) FROM perennial.perennial_task_runs", &[])
                .await
                .expect("take the loser snapshot");

            {
                let mut transaction = runtime.app().transaction(&mut winner);
                transaction
                    .now()
                    .send(DoubleTask::call(1))
                    .await
                    .expect("the winner send");
            }
            winner.commit().await.expect("commit the winner");

            let refused = {
                let mut transaction = runtime.app().transaction(&mut loser);
                transaction.now().send(DoubleTask::call(2)).await
            };
            assert_serialization_refusal(refused);

            let aborted = loser.execute("SELECT 1", &[]).await;
            assert_eq!(
                aborted
                    .as_ref()
                    .err()
                    .and_then(|error| error.code())
                    .map(|code| code.code()),
                Some("25P02"),
                "the failed send must leave the loser transaction aborted"
            );
            loser.rollback().await.expect("roll back the loser");
            assert_eq!(
                tokio_run_count(&winner_client).await,
                1,
                "the refused send wrote nothing"
            );

            let mut retry = loser_client
                .transaction()
                .await
                .expect("begin the retry transaction");
            retry
                .execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", &[])
                .await
                .expect("set the retry serializable");
            retry
                .query("SELECT count(*) FROM perennial.perennial_task_runs", &[])
                .await
                .expect("take the retry snapshot");
            {
                let mut transaction = runtime.app().transaction(&mut retry);
                transaction
                    .now()
                    .send(DoubleTask::call(2))
                    .await
                    .expect("the retry send");
            }
            retry.commit().await.expect("commit the retry");
            assert_eq!(
                tokio_run_count(&winner_client).await,
                2,
                "the restarted transaction sends"
            );

            winner_task.abort();
            loser_task.abort();
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

async fn tokio_run_count(client: &tokio_postgres::Client) -> i64 {
    client
        .query_one(
            "SELECT count(*)::int8 FROM perennial.perennial_task_runs",
            &[],
        )
        .await
        .expect("read the task run count")
        .get(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_serialization_failure_in_a_caller_transaction_send_is_refused_for_a_restart_and_the_restart_sends()
 {
    let sqlx_database = TestDatabase::create().await;
    check_through_sqlx(sqlx_database.url()).await;
    let tokio_database = TestDatabase::create().await;
    check_through_tokio_postgres(tokio_database.url()).await;
}
