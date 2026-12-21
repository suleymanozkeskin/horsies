//! End-to-end tests of the database step connection on real PostgreSQL (`TestRuntime`): the statements of a step
//! body, a send inside the step's transaction, the refusal of transaction control, the blocking form, and the
//! stand-in.
//!
//! Each test makes its own database named with the prefix of `HORSIES_TEST_DATABASE_PREFIX` (default `horsies_l3m_`) and drops it at the end.

use std::time::Duration;

use horsies::{
    BlockingDatabaseStepSpec, BlockingDatabaseStepTask, CallerConnection, CallerTransaction,
    DatabaseStepSpec, DatabaseStepTask, Definitions, DurableFunction, DurableFunctionSpec,
    Execution, NoError, Retry, RunStop, Task, TaskSpec, TestRuntime, TestRuntimeReason,
    TestSettings, WaitAnswer, WorkflowContext, blocking,
};

/// The start that committed; any other outcome fails the test with its facts.
fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: horsies::StartOutcome<R, N, M>,
    what: &str,
) -> horsies::Started<R> {
    match outcome {
        horsies::StartOutcome::Started(started) => started,
        other => panic!("{what}: {other:?}"),
    }
}

const PSQL: &str = "/Applications/Postgres.app/Contents/Versions/18/bin/psql";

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

struct Echo;

#[horsies::task]
impl Task for Echo {
    const NAME: &'static str = "step_echo";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }
    async fn run(
        _attempt: horsies::Attempt,
        input: String,
    ) -> Result<String, horsies::AttemptStop<NoError>> {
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
    async fn run(tx: &mut CallerTransaction<'_>, input: String) -> Result<String, NoError> {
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
                &["7", &input],
            )
            .await
            .expect("insert");
        let rows = connection
            .query("SELECT id, note FROM step_notes", &[])
            .await
            .expect("select");
        let refused = connection.execute("COMMIT", &[]).await;
        assert!(refused.is_err(), "transaction control is refused");
        let sent = tx.send(Echo::call(format!("from-step:{input}"))).await;
        assert!(sent.is_ok(), "send in the step transaction: {sent:?}");
        let batch = tx
            .send_batch(vec![
                Echo::call("b1".to_owned()),
                Echo::call("b2".to_owned()),
            ])
            .await
            .expect("unkeyed batch is written at once");
        assert_eq!(batch.runs.len(), 2);
        let keyed = tx
            .send_batch_keyed(vec![(
                Echo::call("k1".to_owned()),
                horsies::Once::keep("step-batch-key", Duration::from_secs(60)),
            )])
            .await;
        assert!(keyed.is_ok(), "keyed batch is deferred: {keyed:?}");
        Ok(format!("{inserted}|{rows:?}"))
    }
}

struct Flow;

#[horsies::workflow]
impl DurableFunction for Flow {
    const NAME: &'static str = "step_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, horsies::RunDeadline::NoDeadline)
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
    fn run(tx: &mut blocking::CallerTransaction<'_>, input: String) -> Result<String, NoError> {
        let connection = tx.connection();
        let rows = blocking::CallerConnection::query(connection, "SELECT $1::int + 1", &["41"])
            .expect("select");
        let sent = tx.send(Echo::call(format!("blocking:{input}")));
        assert!(sent.is_ok(), "send in the step transaction: {sent:?}");
        Ok(format!("{rows:?}"))
    }
}

struct BlockingFlow;

#[horsies::workflow]
impl DurableFunction for BlockingFlow {
    const NAME: &'static str = "step_blocking_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, horsies::RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        Ok(ctx.run_database_step(BlockingLedger::call(input)).await?)
    }
}

fn defs() -> Definitions {
    Definitions::new()
        .task::<Echo>()
        .database_step_task::<Ledger>()
        .durable_function::<Flow>()
        .blocking_database_step_task::<BlockingLedger>()
        .durable_function::<BlockingFlow>()
}

/// Starts `call`, runs the engine until idle and answers the output of the run.
async fn output_of_flow(
    runtime: &TestRuntime,
    run: &horsies::DurableRunRef<String, String, NoError>,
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
    assert_eq!(output.expect("scope"), "1|[[Some(\"7\"), Some(\"hi\")]]");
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
    assert_eq!(output.expect("scope"), "[[Some(\"42\")]]");
}
