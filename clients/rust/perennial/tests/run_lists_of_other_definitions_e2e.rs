//! A run list shows the runs of the database, not only the runs of the workflows that the client defines: an operator
//! tool, or a build that no longer has a workflow, lists its runs too. The core gives the form of each run.

use std::collections::HashMap;
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Client, Config, Database, Definitions, DurableFunction,
    DurableFunctionSpec, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, LimitKey, NoError,
    PageRequest, Retention, Retry, RunFilter, RunLimit, RunStop, RunSummary, Task, TaskSpec,
    TestRuntime, TestSettings, WhenFull, WorkflowContext, WorkflowForm, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;

const LIMIT: RunLimit = RunLimit::new("list_other_limit", 10, WhenFull::Refuse);

struct OtherTask;

#[perennial::task]
impl Task for OtherTask {
    const NAME: &'static str = "list_other_task";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .cancel_grace(Duration::from_secs(1))
            .retry(Retry::none())
            .retention(Retention::days(1))
    }
    async fn run(_attempt: Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input)
    }
}

struct OtherDurable;

#[perennial::workflow]
impl DurableFunction for OtherDurable {
    const NAME: &'static str = "list_other_durable";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(3_600))
            .retention(Retention::days(1))
            .run_limit(LIMIT)
    }
    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        ctx.sleep(Duration::from_secs(1_800)).await;
        Ok(input)
    }
}

struct OtherGraph;

#[perennial::workflow]
impl Graph for OtherGraph {
    const NAME: &'static str = "list_other_graph";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, Duration::from_secs(3_600), 1)
            .retention(Retention::days(1))
            .run_limit(LIMIT)
    }
    fn build(g: &mut GraphBuilder, input: i64) -> GraphEnd<i64> {
        let node = g.task("node", OtherTask::node_call(input));
        g.end(&node, AllOf::new().completed(&node))
    }
}

/// The form of each listed workflow run, by the text of its id.
fn forms_of(items: &[RunSummary]) -> HashMap<String, WorkflowForm> {
    items
        .iter()
        .filter_map(|item| match item {
            RunSummary::Workflow(summary) => Some((summary.run_id.to_string(), summary.form)),
            RunSummary::Task(_) => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_run_lists_show_a_workflow_run_that_the_client_does_not_define() {
    let database = TestDatabase::create().await;
    let definitions = Definitions::new()
        .task::<OtherTask>()
        .durable_function::<OtherDurable>()
        .graph::<OtherGraph>();
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            let durable = match rt.app().start(OtherDurable::call(1)).await {
                perennial::StartOutcome::Started(started) => started.run.id().to_string(),
                other => panic!("start of the durable function: {other:?}"),
            };
            let graph = match rt.app().start(OtherGraph::call(2)).await {
                perennial::StartOutcome::Started(started) => started.run.id().to_string(),
                other => panic!("start of the graph: {other:?}"),
            };
            rt.run_until_idle(500).await.expect("the runtime is idle");

            let operator = Client::create(
                Definitions::new().task::<OtherTask>(),
                Config::new(Database::new(database.url())),
            )
            .expect("a client with no workflow");
            let mut listed = Vec::new();
            for filter in [
                RunFilter::from(RunFilter::open_workflow_runs()),
                RunFilter::ended_workflow_runs(perennial::ChildRuns::Included).into(),
            ] {
                let page = operator
                    .ops()
                    .list_runs(filter, PageRequest::first(10))
                    .await
                    .expect("the run list");
                listed.extend(page.items);
            }
            assert_eq!(
                forms_of(&listed),
                HashMap::from([
                    (durable.clone(), WorkflowForm::DurableFunction),
                    (graph, WorkflowForm::Graph),
                ])
            );
            let holders = operator
                .limits()
                .list_runs(
                    "list_other_limit",
                    LimitKey::All,
                    None,
                    PageRequest::first(10),
                )
                .await
                .expect("the runs of the limit");
            assert_eq!(
                forms_of(&holders.items).get(&durable),
                Some(&WorkflowForm::DurableFunction)
            );
            operator.close().await;
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime ends");
}
