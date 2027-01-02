//! End-to-end PostgreSQL tests (`TestRuntime`) of graphs whose child node has a run limit per key: one open child run for
//! each entity, over every graph. `WhenFull::Wait` and `WhenFull::Refuse` have one test each.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::{marker::PhantomData, time::Duration};

use perennial::{
    AllOf, Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionSpec, Execution,
    Graph, GraphBuilder, GraphEnd, GraphRunRef, GraphSpec, NoError, NodeOutcome, NodeOutcomeValue,
    Reason, RunLimit, RunStop, StartOutcome, Task, TaskSpec, TestRuntime, TestSettings, WaitAnswer,
    WhenFull, WorkflowContext, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

const DAY: Duration = Duration::from_secs(86_400);
/// How long the child holds its place.
const WORK_TIME: Duration = Duration::from_secs(600);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Job {
    entity: String,
}

/// What a full limit does, with the names of the definitions that have this limit.
trait FullLimit: Send + Sync + 'static {
    const LIMIT: RunLimit;
    const WORK: &'static str;
    const ASKS: &'static str;
}

struct Waits;

impl FullLimit for Waits {
    const LIMIT: RunLimit = RunLimit::new("per_key_waits", 1, WhenFull::Wait);
    const WORK: &'static str = "per_key_waits_work";
    const ASKS: &'static str = "per_key_waits_asks";
}

struct Refuses;

impl FullLimit for Refuses {
    const LIMIT: RunLimit = RunLimit::new("per_key_refuses", 1, WhenFull::Refuse);
    const WORK: &'static str = "per_key_refuses_work";
    const ASKS: &'static str = "per_key_refuses_asks";
}

/// The child: it holds the place of its entity for `WORK_TIME`.
struct Work<L>(PhantomData<L>);

#[perennial::workflow]
impl<L: FullLimit> DurableFunction for Work<L> {
    const NAME: &'static str = L::WORK;
    const VERSION: u16 = 1;
    type Input = Job;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).run_limit(L::LIMIT.per_key("entity"))
    }

    async fn run(ctx: WorkflowContext, _input: Job) -> Result<i64, RunStop<NoError>> {
        ctx.sleep(WORK_TIME).await;
        Ok(7)
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Ended {
    work: NodeOutcomeValue<i64, NoError>,
}

/// Gives the end of the child as a text.
struct Tell;

#[perennial::task]
impl Task for Tell {
    const NAME: &'static str = "per_key_tell";
    type Input = Ended;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: Ended) -> Result<String, AttemptStop<NoError>> {
        Ok(match input.work.into_inner() {
            NodeOutcome::Completed(value) => format!("completed {value}"),
            NodeOutcome::NotCompleted(ended) => ended.reason.code().text().to_owned(),
            other => format!("{other:?}"),
        })
    }
}

/// A graph that runs the child for an entity and goes on after each end of it.
struct Asks<L>(PhantomData<L>);

#[perennial::workflow]
impl<L: FullLimit> Graph for Asks<L> {
    const NAME: &'static str = L::ASKS;
    const VERSION: u16 = 1;
    type Input = Job;
    type Output = String;

    fn spec() -> GraphSpec<Self> {
        let entity = "a".to_owned();
        GraphSpec::new(Execution::Shared, DAY, Job { entity })
    }

    fn build(g: &mut GraphBuilder, input: Job) -> GraphEnd<String> {
        let work = g.child("work", Work::<L>::child_call(input));
        let ended = Ended {
            work: work.outcome(),
        };
        let told = g.task_after("told", Tell::node_call(ended), AllOf::new().ended(&work));
        g.end(&told, AllOf::new().completed(&told))
    }
}

type Asked = GraphRunRef<Job, String>;

/// Starts a graph for `entity` and runs the work that is due.
async fn ask<L: FullLimit>(runtime: &TestRuntime, entity: &str) -> Asked {
    let job = Job {
        entity: entity.to_owned(),
    };
    let run = match runtime.app().start(Asks::<L>::call(job)).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("the graph did not start: {other:?}"),
    };
    let _steps = runtime.run_until_idle(100).await.expect("idle");
    run
}

/// Lets the work that runs now come to its end.
async fn pass_work_time(runtime: &TestRuntime) {
    let _now = runtime.clock().advance(WORK_TIME).await.expect("advance");
    let _steps = runtime.run_until_idle(100).await.expect("idle");
}

/// The text of an ended graph, or "open".
async fn end_of(runtime: &TestRuntime, run: &Asked) -> String {
    match runtime.app().wait(run, Duration::ZERO).await {
        Ok(WaitAnswer::Completed(text)) => text,
        Ok(WaitAnswer::StillOpen(_)) => "open".to_owned(),
        Err(ended) => panic!("the graph did not complete: {ended:?}"),
    }
}

async fn on_runtime<L: FullLimit>(body: impl AsyncFnOnce(&TestRuntime)) {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .task::<Tell>()
            .durable_function::<Work<L>>()
            .graph::<Asks<L>>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            body(runtime).await;
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graph_waits_for_the_child_of_another_graph_with_the_same_key() {
    on_runtime::<Waits>(async |runtime| {
        let first = ask::<Waits>(runtime, "a").await;
        let second = ask::<Waits>(runtime, "a").await;
        let other_key = ask::<Waits>(runtime, "b").await;

        pass_work_time(runtime).await;
        assert_eq!(end_of(runtime, &first).await, "completed 7");
        assert_eq!(end_of(runtime, &other_key).await, "completed 7");
        assert_eq!(end_of(runtime, &second).await, "open");

        pass_work_time(runtime).await;
        assert_eq!(end_of(runtime, &second).await, "completed 7");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graph_goes_on_without_its_child_when_another_graph_holds_the_key() {
    on_runtime::<Refuses>(async |runtime| {
        let first = ask::<Refuses>(runtime, "a").await;
        let second = ask::<Refuses>(runtime, "a").await;
        let other_key = ask::<Refuses>(runtime, "b").await;

        assert_eq!(end_of(runtime, &second).await, "RUN_LIMIT_FULL");
        assert_eq!(end_of(runtime, &first).await, "open");
        assert_eq!(end_of(runtime, &other_key).await, "open");

        pass_work_time(runtime).await;
        assert_eq!(end_of(runtime, &first).await, "completed 7");
        assert_eq!(end_of(runtime, &other_key).await, "completed 7");
        // The end of the first child gave the place back.
        let third = ask::<Refuses>(runtime, "a").await;
        assert_eq!(end_of(runtime, &third).await, "open");
    })
    .await;
}
