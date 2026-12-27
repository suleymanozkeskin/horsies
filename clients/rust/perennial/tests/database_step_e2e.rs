//! End-to-end tests of the database step connection on real PostgreSQL (`TestRuntime`): the statements of a step
//! body, a send inside the step's transaction, the refusal of transaction control, the blocking form, and the
//! stand-in.
//!
//! Each test makes its own database named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX` (default `perennial_l3m_`) and drops it at the end.

use std::time::Duration;

use perennial::sets::TxSendReason;
use perennial::{
    BlockingDatabaseStepSpec, BlockingDatabaseStepTask, CallerStatementCause, CallerTransaction,
    DatabaseStepSpec, DatabaseStepStop, DatabaseStepTask, Definitions, DurableFunction,
    DurableFunctionSpec, Execution, NoError, PerennialError, Retry, RunStop, StepError, Task,
    TaskSpec, TestRuntime, TestSettings, WaitAnswer, WorkflowContext, blocking,
    sets::{StepEndReason, TestRuntimeReason},
};
use serde::{Deserialize, Serialize};

/// The start that committed; any other outcome fails the test with its facts.
fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: perennial::StartOutcome<R, N, M>,
    what: &str,
) -> perennial::Started<R> {
    match outcome {
        perennial::StartOutcome::Started(started) => started,
        other => panic!("{what}: {other:?}"),
    }
}

use crate::psql;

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

struct Echo;

#[perennial::task]
impl Task for Echo {
    const NAME: &'static str = "step_echo";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }
    async fn run(
        _attempt: perennial::Attempt,
        input: String,
    ) -> Result<String, perennial::AttemptStop<NoError>> {
        Ok(input)
    }
}

/// A step that writes and reads an app table and sends a task, all in the step's transaction.
struct Ledger;

impl DatabaseStepTask for Ledger {
    const NAME: &'static str = "step_ledger";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(10)).retry(Retry::none())
    }
    async fn run(
        tx: &mut CallerTransaction<'_>,
        input: String,
    ) -> Result<String, DatabaseStepStop<NoError>> {
        let connection = tx.connection();
        connection
            .execute("DROP TABLE IF EXISTS step_notes", &[])
            .await
            .expect("drop table");
        connection
            .execute(
                "CREATE TABLE step_notes (id int PRIMARY KEY, note text)",
                &[],
            )
            .await
            .expect("create table");
        let inserted = connection
            .execute(
                "INSERT INTO step_notes VALUES ($1::int, $2::text)",
                &[7.into(), input.as_str().into()],
            )
            .await
            .expect("insert");
        let rows = connection
            .execute("SELECT id, note FROM step_notes", &[])
            .await
            .expect("select");
        let refused = connection.execute("COMMIT", &[]).await;
        assert!(refused.is_err(), "transaction control is refused");
        let sent = tx
            .now()
            .send(Echo::call(format!("from-step:{input}")))
            .await;
        assert!(sent.is_ok(), "send in the step transaction: {sent:?}");
        let batch = tx
            .now()
            .send_batch(vec![
                Echo::call("b1".to_owned()),
                Echo::call("b2".to_owned()),
            ])
            .await
            .expect("unkeyed batch is written at once");
        assert_eq!(batch.runs.len(), 2);
        let keyed = tx
            .after_commit()
            .send_batch_keyed(vec![(
                Echo::call("k1".to_owned()),
                perennial::Once::keep("step-batch-key", Duration::from_secs(60)),
            )])
            .await;
        assert!(keyed.is_ok(), "keyed batch is deferred: {keyed:?}");
        Ok(format!("{:?}|{:?}", inserted.row_count, rows.rows))
    }
}

struct Flow;

#[perennial::workflow]
impl DurableFunction for Flow {
    const NAME: &'static str = "step_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        Ok(ctx.run_database_step(Ledger::call(input)).await?)
    }
}

/// The blocking form of a step: statements and a send on the blocking caller transaction.
struct BlockingLedger;

impl BlockingDatabaseStepTask for BlockingLedger {
    const NAME: &'static str = "step_blocking_ledger";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingDatabaseStepSpec<Self> {
        BlockingDatabaseStepSpec::new(Duration::from_secs(10)).retry(Retry::none())
    }
    fn run(
        tx: &mut blocking::CallerTransaction<'_>,
        input: String,
    ) -> Result<String, DatabaseStepStop<NoError>> {
        let connection = tx.connection();
        let answer = connection
            .execute("SELECT $1 + 1", &[41.into()])
            .expect("select");
        let sent = tx.now().send(Echo::call(format!("blocking:{input}")));
        assert!(sent.is_ok(), "send in the step transaction: {sent:?}");
        Ok(format!("{:?}", answer.rows))
    }
}

struct BlockingFlow;

#[perennial::workflow]
impl DurableFunction for BlockingFlow {
    const NAME: &'static str = "step_blocking_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        Ok(ctx.run_database_step(BlockingLedger::call(input)).await?)
    }
}

/// What the step saw after its refused call.
#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
enum GoesOnErr {
    #[perennial(code = "STEP_GAVE_UP")]
    GaveUp { seen: Vec<String> },
}

/// A step whose call the client refuses (a priority of 0) and that goes on: it tries one more statement and one more
/// call, and then declares an error.
struct GoesOn;

impl DatabaseStepTask for GoesOn {
    const NAME: &'static str = "step_goes_on";
    type Input = String;
    type Output = String;
    type Error = GoesOnErr;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(10)).retry(Retry::none())
    }
    async fn run(
        tx: &mut CallerTransaction<'_>,
        input: String,
    ) -> Result<String, DatabaseStepStop<GoesOnErr>> {
        let refused = tx.now().send(Echo::call(input).priority(0)).await;
        assert!(
            matches!(refused, Err(TxSendReason::InvalidCall(_))),
            "{refused:?}"
        );
        let statement = match tx.connection().execute("SELECT 1", &[]).await {
            Ok(answer) => format!("ran:{answer:?}"),
            Err(error) => format!("{:?}", error.cause),
        };
        let call = match tx.now().send(Echo::call("later".to_owned())).await {
            Err(TxSendReason::CallerTransactionFailed(failed)) => {
                match CallerStatementCause::from(failed.cause) {
                    CallerStatementCause::TransactionAlreadyAborted => "already aborted".to_owned(),
                    other => format!("{other:?}"),
                }
            }
            other => format!("{other:?}"),
        };
        Err(GoesOnErr::GaveUp {
            seen: vec![statement, call],
        }
        .into())
    }
}

/// A step that gives back the refusal of its send with `?`, after a write of its own.
struct ReturnsTheRefusal;

impl DatabaseStepTask for ReturnsTheRefusal {
    const NAME: &'static str = "step_returns_the_refusal";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(10)).retry(Retry::none())
    }
    async fn run(
        tx: &mut CallerTransaction<'_>,
        input: String,
    ) -> Result<String, DatabaseStepStop<NoError>> {
        tx.now().send(Echo::call(input).priority(0)).await?;
        Ok("sent".to_owned())
    }
}

struct RefusalFlow;

#[perennial::workflow]
impl DurableFunction for RefusalFlow {
    const NAME: &'static str = "step_refusal_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let ended = ctx.run_database_step(ReturnsTheRefusal::call(input)).await;
        let Err(StepError::NotCompleted(not_completed)) = ended else {
            return Ok(format!("{ended:?}"));
        };
        Ok(match not_completed.reason {
            StepEndReason::FailedOutcomeReturned(returned) => {
                format!("{:?}|{}", returned.cause, returned.detail)
            }
            other => format!("{other:?}"),
        })
    }
}

struct GoesOnFlow;

#[perennial::workflow]
impl DurableFunction for GoesOnFlow {
    const NAME: &'static str = "step_goes_on_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = Vec<String>;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<Vec<String>, RunStop<NoError>> {
        match ctx.run_database_step(GoesOn::call(input)).await {
            Err(StepError::Failed(GoesOnErr::GaveUp { seen })) => Ok(seen),
            other => Ok(vec![format!("{other:?}")]),
        }
    }
}

fn defs() -> Definitions {
    Definitions::new()
        .task::<Echo>()
        .database_step_task::<Ledger>()
        .durable_function::<Flow>()
        .blocking_database_step_task::<BlockingLedger>()
        .durable_function::<BlockingFlow>()
        .database_step_task::<ReturnsTheRefusal>()
        .durable_function::<RefusalFlow>()
        .database_step_task::<GoesOn>()
        .durable_function::<GoesOnFlow>()
}

/// Starts `call`, runs the engine until idle and answers the output of the run.
async fn output_of_flow(
    runtime: &TestRuntime,
    run: &perennial::DurableRunRef<String, String, NoError>,
) -> String {
    runtime.run_until_idle(200).await.expect("run");
    match runtime
        .app()
        .wait(run, Duration::from_secs(5))
        .await
        .expect("flow completes")
    {
        WaitAnswer::Completed(output) => output,
        WaitAnswer::StillOpen(open) => panic!("the flow is still open: {open:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_body_runs_statements_and_sends_in_its_transaction() {
    let database = ScratchDatabase::create("step_runs");
    let output: Result<String, TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url.clone()),
        async |runtime| {
            let started = started(
                runtime.app().start(Flow::call("hi".to_owned())).await,
                "start",
            );
            Ok(output_of_flow(runtime, &started.run).await)
        },
    )
    .await;
    assert_eq!(output.expect("scope"), "Some(1)|[[Int64(7), Text(\"hi\")]]");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stand_in_runs_in_place_of_a_step_body() {
    let database = ScratchDatabase::create("step_stand_in");
    let output: Result<String, TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url.clone()),
        async |runtime| {
            runtime.with_database_step_body::<Ledger, _>(|_tx, input| {
                Box::pin(async move { Ok(format!("stand-in:{input}")) })
            });
            let started = started(
                runtime.app().start(Flow::call("x".to_owned())).await,
                "start",
            );
            Ok(output_of_flow(runtime, &started.run).await)
        },
    )
    .await;
    assert_eq!(output.expect("scope"), "stand-in:x");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocking_step_body_runs_statements_and_sends_in_its_transaction() {
    let database = ScratchDatabase::create("step_blocking");
    let output: Result<String, TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url.clone()),
        async |runtime| {
            let started = started(
                runtime
                    .app()
                    .start(BlockingFlow::call("hi".to_owned()))
                    .await,
                "start",
            );
            Ok(output_of_flow(runtime, &started.run).await)
        },
    )
    .await;
    assert_eq!(output.expect("scope"), "[[Int64(42)]]");
}

/// `tx.now().send(..).await?` ends the step with the code of a returned failed outcome, as in Python and TypeScript.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_that_returns_the_refusal_of_its_call_ends_failed_outcome_returned() {
    let database = ScratchDatabase::create("step_refusal");
    let output: Result<String, TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url.clone()),
        async |runtime| {
            let started = started(
                runtime.app().start(RefusalFlow::call("x".to_owned())).await,
                "start",
            );
            Ok(output_of_flow(runtime, &started.run).await)
        },
    )
    .await;
    let output = output.expect("scope");
    assert!(output.starts_with("FailedOutcome("), "{output}");
    assert!(output.contains("NotSent"), "{output}");
}

/// The body knows why its transaction can only roll back, so the error that it declares stays the end of the step: a
/// statement that the core did not send any more does not replace it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_that_goes_on_after_a_call_that_the_client_refused_ends_with_its_declared_error() {
    let database = ScratchDatabase::create("step_goes_on");
    let seen: Result<Vec<String>, TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url.clone()),
        async |runtime| {
            let started = started(
                runtime.app().start(GoesOnFlow::call("x".to_owned())).await,
                "start",
            );
            runtime.run_until_idle(200).await.expect("run");
            match runtime
                .app()
                .wait(&started.run, Duration::from_secs(5))
                .await
                .expect("flow completes")
            {
                WaitAnswer::Completed(seen) => Ok(seen),
                WaitAnswer::StillOpen(open) => panic!("the flow is still open: {open:?}"),
            }
        },
    )
    .await;
    assert_eq!(
        seen.expect("scope"),
        [
            "RefusedByEngine { code: TransactionAborted }",
            "already aborted"
        ]
    );
}
