//! End-to-end tests of the database step connection on real PostgreSQL (`TestRuntime`): the statements of a step
//! body, a send inside the step's transaction, the refusal of transaction control, the blocking form, and the
//! stand-in.

use std::time::Duration;

use horsies::{
    blocking, BlockingDatabaseStepTask, CallerConnection, CallerTransaction, DatabaseStepTask,
    DatabaseStepTaskDefinitionSpec, Definitions, DurableFunction, DurableFunctionDefinitionSpec,
    Execution, NoError, Queue, Retention, Retry, Task, TaskDefinitionSpec, TestRuntime,
    WorkflowContext, WorkflowExecution, WorkflowResult,
};

const Q: Queue = Queue::new("step_q", 1);

fn database_url() -> String {
    std::env::var("HORSIES_TEST_DATABASE_URL").expect("HORSIES_TEST_DATABASE_URL must be set")
}

struct Echo;

impl Task for Echo {
    const NAME: &'static str = "step_echo";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            Execution::shared_async(Q, Duration::from_secs(2)),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: horsies::Attempt, input: String) -> Result<String, NoError> {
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
    fn spec() -> DatabaseStepTaskDefinitionSpec<Self> {
        DatabaseStepTaskDefinitionSpec::new(Duration::from_secs(10)).retry(Retry::none())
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
        assert_eq!(batch.answers.len(), 2);
        let keyed = tx
            .send_batch_keyed(vec![(
                Echo::call("k1".to_owned()),
                horsies::Once::new("step-batch-key", Duration::from_secs(60)),
            )])
            .await;
        assert!(keyed.is_ok(), "keyed batch is deferred: {keyed:?}");
        Ok(format!("{inserted}|{rows:?}"))
    }
}

struct Flow;

impl DurableFunction for Flow {
    const NAME: &'static str = "step_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionDefinitionSpec<Self> {
        DurableFunctionDefinitionSpec::new(
            WorkflowExecution::shared_async(Q),
            None,
            Retention::days(7),
        )
    }
    async fn run(ctx: WorkflowContext, input: String) -> WorkflowResult<String, NoError> {
        match ctx.run_database_step(Ledger::call(input)).await {
            Ok(output) => WorkflowResult::Completed(output),
            Err(error) => panic!("database step failed: {error:?}"),
        }
    }
}

/// The blocking form of a step: statements and a send on the blocking caller transaction.
struct BlockingLedger;

impl BlockingDatabaseStepTask for BlockingLedger {
    const NAME: &'static str = "step_blocking_ledger";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DatabaseStepTaskDefinitionSpec<Self, horsies::BlockingBody> {
        DatabaseStepTaskDefinitionSpec::new_blocking(Duration::from_secs(10)).retry(Retry::none())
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

impl DurableFunction for BlockingFlow {
    const NAME: &'static str = "step_blocking_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionDefinitionSpec<Self> {
        DurableFunctionDefinitionSpec::new(
            WorkflowExecution::shared_async(Q),
            None,
            Retention::days(7),
        )
    }
    async fn run(ctx: WorkflowContext, input: String) -> WorkflowResult<String, NoError> {
        match ctx.run_database_step(BlockingLedger::call(input)).await {
            Ok(output) => WorkflowResult::Completed(output),
            Err(error) => panic!("database step failed: {error:?}"),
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
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_body_runs_statements_and_sends_in_its_transaction() {
    let runtime = TestRuntime::create(defs(), &database_url())
        .await
        .expect("create");
    let app = runtime.app();
    let started = app.start(Flow::call("hi".to_owned())).await.expect("start");
    runtime.run_until_idle(200).await.expect("run");
    let output = app
        .wait(&started.run, Duration::from_secs(5))
        .await
        .expect("flow completes");
    assert_eq!(output, "1|[[Some(\"7\"), Some(\"hi\")]]");
    runtime.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stand_in_runs_in_place_of_a_step_body() {
    let runtime = TestRuntime::create(defs(), &database_url())
        .await
        .expect("create");
    runtime.with_database_step_body::<Ledger, _>(|_tx, input| {
        Box::pin(async move { Ok(format!("stand-in:{input}")) })
    });
    let app = runtime.app();
    let started = app.start(Flow::call("x".to_owned())).await.expect("start");
    runtime.run_until_idle(200).await.expect("run");
    let output = app
        .wait(&started.run, Duration::from_secs(5))
        .await
        .expect("flow completes");
    assert_eq!(output, "stand-in:x");
    runtime.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocking_step_body_runs_statements_and_sends_in_its_transaction() {
    let runtime = TestRuntime::create(defs(), &database_url())
        .await
        .expect("create");
    let app = runtime.app();
    let started = app
        .start(BlockingFlow::call("hi".to_owned()))
        .await
        .expect("start");
    runtime.run_until_idle(200).await.expect("run");
    let output = app
        .wait(&started.run, Duration::from_secs(5))
        .await
        .expect("flow completes");
    assert_eq!(output, "[[Some(\"42\")]]");
    runtime.close().await;
}
