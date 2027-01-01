//! End-to-end tests of a caller transaction of the blocking client: the caller's blocking driver drives a tokio
//! runtime of its own, as the `postgres` crate does, and answers every cell in the text form of the server.
//!
//! The test makes its own database on the server of `PERENNIAL_TEST_DATABASE_URL`
//! (`perennial_test_support::database::TestDatabase`, named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`) and drops
//! it at the end.
#![cfg(feature = "tokio-postgres")]

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, CallerStatementError, Config, Database, Definitions, DriverFailureCause,
    Execution, HeldAnswer, KeyedSendOutcome, NoError, Once, Retry, SendHeld, SentOnCommit,
    SqlState, Task, TaskRunRef, TaskSpec, TestRuntime, TestSettings, WaitAnswer, blocking,
    sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use tokio_postgres::SimpleQueryMessage;

struct Echo;

#[perennial::task]
impl Task for Echo {
    const NAME: &'static str = "blocking_transaction_echo";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

fn definitions() -> Definitions {
    Definitions::new().task::<Echo>()
}

/// The rows of a statement: each cell is its text, or `None` for a null.
type TextRows = Vec<Vec<Option<String>>>;

/// A blocking driver with a runtime of its own: each call blocks on that runtime, as the `postgres` crate does.
struct OwnRuntimeDriver {
    runtime: tokio::runtime::Runtime,
    client: tokio_postgres::Client,
}

impl OwnRuntimeDriver {
    fn connect(url: &str) -> OwnRuntimeDriver {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the runtime of the driver");
        let client = runtime.block_on(async {
            let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
                .await
                .expect("the driver connects");
            let _driver = tokio::spawn(connection);
            client
        });
        OwnRuntimeDriver { runtime, client }
    }

    fn batch(&self, sql: &str) {
        self.runtime
            .block_on(self.client.batch_execute(sql))
            .expect("the statement of the driver");
    }

    /// Runs `statement` with each `$n` written as a quoted literal, and gives its rows and the count of its last
    /// command.
    fn simple(
        &self,
        statement: &str,
        params: &[&str],
    ) -> Result<(TextRows, u64), CallerStatementError> {
        let mut sql = statement.to_owned();
        for (index, param) in params.iter().enumerate().rev() {
            let literal = format!("'{}'", param.replace('\'', "''"));
            sql = sql.replace(&format!("${}", index + 1), &literal);
        }
        let messages = self
            .runtime
            .block_on(self.client.simple_query(&sql))
            .map_err(|error| CallerStatementError {
                cause: match error.code() {
                    Some(code) => DriverFailureCause::RefusedByDatabase {
                        sqlstate: SqlState::parse(code.code()).expect("a SQLSTATE"),
                    },
                    None if error.is_closed() => DriverFailureCause::ConnectionLost,
                    None => DriverFailureCause::DriverFailed,
                },
                message: format!("{error:?}"),
            })?;
        let mut rows = Vec::new();
        let mut count = 0;
        for message in messages {
            match message {
                SimpleQueryMessage::Row(row) => rows.push(
                    (0..row.len())
                        .map(|index| row.get(index).map(str::to_owned))
                        .collect(),
                ),
                SimpleQueryMessage::CommandComplete(affected) => count = affected,
                _ => {}
            }
        }
        Ok((rows, count))
    }
}

impl blocking::CallerConnection for OwnRuntimeDriver {
    fn execute(&mut self, statement: &str, params: &[&str]) -> Result<u64, CallerStatementError> {
        self.simple(statement, params).map(|(_rows, count)| count)
    }
    fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<TextRows, CallerStatementError> {
        self.simple(statement, params).map(|(rows, _count)| rows)
    }
}

type EchoRun = TaskRunRef<String, String, NoError>;

/// An unkeyed send and a keyed send in one transaction of a blocking driver with its own runtime.
fn send_in_a_blocking_transaction(
    url: &str,
) -> (
    SentOnCommit<EchoRun>,
    SendHeld<EchoRun, perennial::HeldKeyedSend<EchoRun>>,
) {
    let client = blocking::Client::create(definitions(), Config::new(Database::new(url)))
        .expect("the client");
    let mut driver = OwnRuntimeDriver::connect(url);
    driver.batch("BEGIN");
    let (written, held) = {
        let mut transaction = client.transaction(&mut driver);
        let written = transaction
            .now()
            .send(Echo::call("written".to_owned()))
            .expect("the send is written in the transaction");
        let held = transaction
            .after_commit()
            .send_keyed(
                Echo::call("held".to_owned()),
                Once::keep("blocking-key", Duration::from_secs(60)),
            )
            .expect("the keyed send is held in the transaction");
        (written, held)
    };
    driver.batch("COMMIT");
    client.close();
    (written, held)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocking_driver_with_a_runtime_of_its_own_carries_the_calls_of_a_transaction() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let url = database.url().to_owned();
            let (written, held) =
                tokio::task::spawn_blocking(move || send_in_a_blocking_transaction(&url))
                    .await
                    .expect("the calls of the blocking transaction answer");
            let _steps = runtime
                .run_until_idle(50)
                .await
                .expect("the engine is idle");
            match runtime.app().wait(&written.run, Duration::ZERO).await {
                Ok(WaitAnswer::Completed(text)) => assert_eq!(text, "written"),
                other => panic!("the written send ran: {other:?}"),
            }
            match runtime.app().held_answer(&held.call).await {
                Ok(HeldAnswer::Resolved(KeyedSendOutcome::Sent(_))) => {}
                other => panic!("the held send was applied: {other:?}"),
            }
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime opens and closes");
}
