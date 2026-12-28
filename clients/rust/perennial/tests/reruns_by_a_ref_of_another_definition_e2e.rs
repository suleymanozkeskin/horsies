//! A rerun takes a run of the definition that its ref names. The run can be a run of another definition: another task,
//! another workflow, or the other workflow form for a ref that was made from an id. Then the call answers
//! `RunOfAnotherDefinition` with the definition of the run, and it starts nothing.
//!
//! The tests need the `tokio-postgres` feature and `PERENNIAL_TEST_DATABASE_URL`.
#![cfg(feature = "tokio-postgres")]

use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionSpec, DurableRunRef,
    Execution, Graph, GraphBuilder, GraphEnd, GraphRunRef, GraphSpec, NoError, Once, RerunOutcome,
    Retention, Retry, RunStop, SendOutcome, Signal, StartOutcome, Task, TaskRunId, TaskRunRef,
    TaskSpec, TestRuntime, TestSettings, WorkflowContext, WorkflowRunId, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;

const DAY: Duration = Duration::from_secs(86_400);
const TASK: &str = "rerun_ref_task";
const FLOW: &str = "rerun_ref_flow";
const GRAPH: &str = "rerun_ref_graph";

fn task_spec<D: Task>() -> TaskSpec<D> {
    TaskSpec::new(Execution::Shared, Duration::from_secs(10))
        .cancel_grace(Duration::from_secs(1))
        .retry(Retry::none())
        .retention(Retention::days(1))
}

/// A task whose body always panics, so each run of it fails and can be rerun.
struct Fails;

#[perennial::task]
impl Task for Fails {
    const NAME: &'static str = TASK;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        task_spec()
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        panic!("the body of {input} panics")
    }
}

/// Another task with the same types.
struct OtherTask;

#[perennial::task]
impl Task for OtherTask {
    const NAME: &'static str = "rerun_ref_other_task";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        task_spec()
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// A durable function whose one step always fails, so each run of it fails.
struct FlowFails;

#[perennial::workflow]
impl DurableFunction for FlowFails {
    const NAME: &'static str = FLOW;
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).retention(Retention::days(1))
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        Ok(ctx.run_step(Fails::step_call(input)).await?)
    }
}

/// Another durable function with the same types.
struct OtherFlow;

#[perennial::workflow]
impl DurableFunction for OtherFlow {
    const NAME: &'static str = "rerun_ref_other_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).retention(Retention::days(1))
    }
    async fn run(_ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        Ok(input)
    }
}

/// A graph whose one node always fails, so each run of it fails.
struct GraphFails;

#[perennial::workflow]
impl Graph for GraphFails {
    const NAME: &'static str = GRAPH;
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, DAY, "check".to_owned()).retention(Retention::days(1))
    }
    fn build(g: &mut GraphBuilder, input: String) -> GraphEnd<String> {
        let node = g.task("node", Fails::node_call(input));
        g.end(&node, AllOf::new().completed(&node))
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Fails>()
        .task::<OtherTask>()
        .durable_function::<FlowFails>()
        .durable_function::<OtherFlow>()
        .graph::<GraphFails>()
}

/// Runs `body` on a test runtime over its own database.
async fn with_runtime<F>(body: F)
where
    F: AsyncFnOnce(&TestRuntime, &TestDatabase),
{
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            body(rt, &database).await;
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime ends");
}

async fn idle(rt: &TestRuntime) {
    rt.run_until_idle(500).await.expect("the runtime is idle");
}

/// The id of a run of [`Fails`] that failed.
async fn failed_task(rt: &TestRuntime) -> TaskRunId {
    let run = match rt.app().send(Fails::call("x".to_owned())).await {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the send: {other:?}"),
    };
    idle(rt).await;
    run.id().clone()
}

/// The id of a run of [`FlowFails`] that failed.
async fn failed_flow(rt: &TestRuntime) -> WorkflowRunId {
    let run = match rt.app().start(FlowFails::call("x".to_owned())).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of the function: {other:?}"),
    };
    idle(rt).await;
    run.id().clone()
}

/// The id of a run of [`GraphFails`] that failed.
async fn failed_graph(rt: &TestRuntime) -> WorkflowRunId {
    let run = match rt.app().start(GraphFails::call("x".to_owned())).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of the graph: {other:?}"),
    };
    idle(rt).await;
    run.id().clone()
}

/// Fails unless `answer` refuses the call `call` because the run is a run of `definition`.
#[track_caller]
fn names_the_definition(call: &str, answer: impl std::fmt::Debug, definition: &str) {
    let text = format!("{answer:?}");
    assert!(
        text.contains("RunOfAnotherDefinition") && text.contains(&format!("\"{definition}\"")),
        "{call}: {text}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rerun_of_a_task_run_by_a_ref_of_another_task_names_the_task_of_the_run() {
    with_runtime(async |rt: &TestRuntime, _database: &TestDatabase| {
        let id = failed_task(rt).await;
        let other = OtherTask::ref_of(id.clone());
        names_the_definition("rerun", rt.app().rerun(&other, "again").await, TASK);
        let key = Once::keep("again", DAY);
        names_the_definition(
            "rerun_keyed",
            rt.app().rerun_keyed(&other, key, "again").await,
            TASK,
        );
        for (call, answer) in [
            (
                "a typed ref",
                format!(
                    "{:?}",
                    rt.app().rerun(&Fails::ref_of(id.clone()), "again").await
                ),
            ),
            (
                "a ref of an id",
                format!(
                    "{:?}",
                    rt.app().rerun(&TaskRunRef::of_id(id), "again").await
                ),
            ),
        ] {
            assert!(answer.starts_with("Rerun("), "{call}: {answer}");
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rerun_of_a_workflow_run_by_a_ref_of_another_workflow_names_the_workflow_of_the_run() {
    with_runtime(async |rt: &TestRuntime, _database: &TestDatabase| {
        let flow = failed_flow(rt).await;
        let other = OtherFlow::ref_of(flow.clone());
        names_the_definition("rerun", rt.app().rerun(&other, "again").await, FLOW);
        let key = Once::keep("again", DAY);
        names_the_definition(
            "rerun_keyed",
            rt.app().rerun_keyed(&other, key, "again").await,
            FLOW,
        );
        let graph = failed_graph(rt).await;
        let durable = rt.app().rerun(&DurableRunRef::of_id(flow), "again").await;
        assert!(matches!(durable, RerunOutcome::Rerun(_)), "{durable:?}");
        let graph = rt.app().rerun(&GraphRunRef::of_id(graph), "again").await;
        assert!(matches!(graph, RerunOutcome::Rerun(_)), "{graph:?}");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rerun_in_a_caller_transaction_by_a_ref_of_another_definition_names_the_definition() {
    with_runtime(async |rt: &TestRuntime, database: &TestDatabase| {
        let task = OtherTask::ref_of(failed_task(rt).await);
        let flow = OtherFlow::ref_of(failed_flow(rt).await);
        let (mut client, connection) =
            tokio_postgres::connect(database.url(), tokio_postgres::NoTls)
                .await
                .expect("connect");
        let _driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let mut transaction = client.transaction().await.expect("begin");
        let mut caller = rt.app().transaction(&mut transaction);
        names_the_definition("a task", caller.now().rerun(&task, "again").await, TASK);
        names_the_definition("a workflow", caller.now().rerun(&flow, "again").await, FLOW);
        let key = Once::keep("again", DAY);
        names_the_definition(
            "a task with a key",
            caller
                .after_commit()
                .rerun_keyed(&task, key.clone(), "again")
                .await,
            TASK,
        );
        names_the_definition(
            "a workflow with a key",
            caller.after_commit().rerun_keyed(&flow, key, "again").await,
            FLOW,
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rerun_by_a_ref_of_the_other_workflow_form_names_the_workflow_of_the_run() {
    with_runtime(async |rt: &TestRuntime, _database: &TestDatabase| {
        let as_graph = GraphRunRef::of_id(failed_flow(rt).await);
        names_the_definition(
            "a graph ref of a durable run",
            rt.app().rerun(&as_graph, "again").await,
            FLOW,
        );
        let as_durable = DurableRunRef::of_id(failed_graph(rt).await);
        names_the_definition(
            "a durable ref of a graph run",
            rt.app().rerun(&as_durable, "again").await,
            GRAPH,
        );
    })
    .await;
}

/// A signal checks the form that its ref names, also for a ref that was made from an id alone. The definition comes
/// before the state of the run and before the declared signals of the workflow.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signal_by_a_ref_of_the_other_form_names_the_workflow_of_the_run() {
    const GO: Signal<String, std::convert::Infallible> = Signal::new("rerun_ref_go", 1);
    with_runtime(async |rt: &TestRuntime, _database: &TestDatabase| {
        let flow = failed_flow(rt).await;
        let graph = failed_graph(rt).await;
        let as_graph = GraphRunRef::of_id(flow.clone());
        let as_function = DurableRunRef::of_id(graph.clone());
        let to_flow = rt.app().signal(&as_graph, GO.with("x".to_owned())).await;
        names_the_definition("a graph ref", to_flow, FLOW);
        let to_graph = rt.app().signal(&as_function, GO.with("x".to_owned())).await;
        names_the_definition("a durable-function ref", to_graph, GRAPH);
        let own = DurableRunRef::of_id(flow);
        let own_form = format!("{:?}", rt.app().signal(&own, GO.with("x".to_owned())).await);
        assert!(!own_form.contains("RunOfAnotherDefinition"), "{own_form}");
    })
    .await;
}
