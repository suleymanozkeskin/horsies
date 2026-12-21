//! A send inside a serializable caller transaction that meets SQLSTATE 40001 is refused with
//! `CallerTransactionFailed(DatabaseTransactionConflict)` and the retry condition `AFTER_CALLER_TRANSACTION_RESTART`;
//! the restarted transaction sends and commits. The transport is the `sqlx` caller transaction adapter.
#![cfg(feature = "sqlx")]

use std::time::Duration;

use horsies::{
    Attempt, AttemptStop, CallerStatementCause, Definitions, Execution, NoError, Reason, Retention,
    Retry, RetryCondition, Task, TaskSpec, TestRuntime, TestRuntimeReason, TestSettings,
    TransactionSendReason, TxSendCallerCause,
};
use horsies_test_support::database::TestDatabase;
use sqlx::Connection;

struct DoubleTask;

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

async fn run_count(connection: &mut sqlx::PgConnection) -> i64 {
    sqlx::query_scalar::<_, i64>("SELECT count(*)::int8 FROM horsies.horsies_task_runs")
        .fetch_one(connection)
        .await
        .expect("read the task run count")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_serialization_failure_in_a_caller_transaction_send_is_refused_for_a_restart_and_the_restart_sends()
 {
    let database = TestDatabase::create().await;
    let url = database.url().to_owned();
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new().task::<DoubleTask>(),
        TestSettings::new(url.clone()),
        async |runtime| {
            let mut winner_connection = sqlx::PgConnection::connect(&url)
                .await
                .expect("connect the winner transaction");
            let mut loser_connection = sqlx::PgConnection::connect(&url)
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

            sqlx::query("SELECT count(*) FROM horsies.horsies_task_runs")
                .fetch_one(&mut *winner)
                .await
                .expect("take the winner snapshot");
            sqlx::query("SELECT count(*) FROM horsies.horsies_task_runs")
                .fetch_one(&mut *loser)
                .await
                .expect("take the loser snapshot");

            {
                let mut transaction = runtime.app().transaction(&mut winner);
                transaction
                    .send(DoubleTask::call(1))
                    .await
                    .expect("the winner send");
            }
            winner.commit().await.expect("commit the winner");

            let refused = {
                let mut transaction = runtime.app().transaction(&mut loser);
                transaction.send(DoubleTask::call(2)).await
            };
            match refused {
                Err(TransactionSendReason::CallerTransactionFailed(failed)) => {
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
                other => panic!(
                    "the loser send must be refused with CallerTransactionFailed, got {other:?}"
                ),
            }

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
                run_count(&mut winner_connection).await,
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
            sqlx::query("SELECT count(*) FROM horsies.horsies_task_runs")
                .fetch_one(&mut *retry)
                .await
                .expect("take the retry snapshot");
            {
                let mut transaction = runtime.app().transaction(&mut retry);
                transaction
                    .send(DoubleTask::call(2))
                    .await
                    .expect("the retry send");
            }
            retry.commit().await.expect("commit the retry");
            assert_eq!(
                run_count(&mut winner_connection).await,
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
