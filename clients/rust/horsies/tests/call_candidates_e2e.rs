//! End-to-end PostgreSQL tests (`TestRuntime`) of `among`: the list of the definitions that one step or child call can
//! start. A pick outside the list quarantines the run, also when the version lists the definition. A pick from the list
//! runs. A node of a graph takes the list too: a pick outside it refuses the build. A send and a start refuse the list.
//!
//! Each test makes its own database (`horsies_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use horsies::{
    AllOf, AttemptStop, CallerTransaction, ChildAtParentEnd, DatabaseStepSpec, DatabaseStepStop,
    DatabaseStepTask, DefinitionRef, Definitions, DurableFunction, DurableFunctionSpec,
    DurableRunRef, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, NoError, RunDeadline,
    RunStop, SendOutcome, SendReason, StartOutcome, StartReason, Task, TaskRunRef, TaskSpec,
    TestRuntime, TestRuntimeReason, TestSettings, WorkflowContext, WorkflowRunState,
};
use horsies_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

macro_rules! task {
    ($name:ident, $text:literal) => {
        struct $name;

        #[horsies::task]
        impl Task for $name {
            const NAME: &'static str = $text;
            type Input = i64;
            type Output = i64;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            }

            async fn run(
                _attempt: horsies::Attempt,
                input: i64,
            ) -> Result<i64, AttemptStop<NoError>> {
                Ok(input)
            }
        }
    };
}

macro_rules! database_step {
    ($name:ident, $text:literal) => {
        struct $name;

        impl DatabaseStepTask for $name {
            const NAME: &'static str = $text;
            type Input = i64;
            type Output = i64;
            type Error = NoError;

            fn spec() -> DatabaseStepSpec<Self> {
                DatabaseStepSpec::new(Duration::from_secs(30))
            }

            async fn run(
                _tx: &mut CallerTransaction<'_>,
                input: i64,
            ) -> Result<i64, DatabaseStepStop<NoError>> {
                Ok(input)
            }
        }
    };
}

macro_rules! durable_function {
    ($name:ident, $text:literal) => {
        struct $name;

        #[horsies::workflow]
        impl DurableFunction for $name {
            const NAME: &'static str = $text;
            const VERSION: u16 = 1;
            type Input = i64;
            type Output = i64;
            type Error = NoError;

            fn spec() -> DurableFunctionSpec<Self> {
                DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            }

            async fn run(_ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
                Ok(input)
            }
        }
    };
}

task!(ByRoad, "among_by_road");
task!(BySea, "among_by_sea");
task!(ByAir, "among_by_air");
database_step!(BookRoad, "among_book_road");
database_step!(BookSea, "among_book_sea");
durable_function!(RoadFlow, "among_road_flow");
durable_function!(SeaFlow, "among_sea_flow");
durable_function!(AirFlow, "among_air_flow");

type TaskOfTheTest = DefinitionRef<TaskRunRef<i64, i64, NoError>>;
type FlowOfTheTest = DefinitionRef<DurableRunRef<i64, i64, NoError>>;

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
enum Form {
    RunStep,
    StartStep,
    /// The second call of the list has the pick; the list of the first call names it.
    StartSteps,
    RunInlineStep,
    RunDatabaseStep,
    RunChild,
    StartChild,
}

const FORMS: [Form; 7] = [
    Form::RunStep,
    Form::StartStep,
    Form::StartSteps,
    Form::RunInlineStep,
    Form::RunDatabaseStep,
    Form::RunChild,
    Form::StartChild,
];

/// Whether the list of the call names the definition that the code picks.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
enum Pick {
    FromTheList,
    OutsideTheList,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
struct Case {
    form: Form,
    pick: Pick,
}

impl Pick {
    fn tasks(self) -> Vec<TaskOfTheTest> {
        match self {
            Pick::FromTheList => vec![BySea::definition(), ByRoad::definition()],
            Pick::OutsideTheList => vec![BySea::definition()],
        }
    }

    fn database_steps(self) -> Vec<TaskOfTheTest> {
        match self {
            Pick::FromTheList => vec![BookSea::definition(), BookRoad::definition()],
            Pick::OutsideTheList => vec![BookSea::definition()],
        }
    }

    fn flows(self) -> Vec<FlowOfTheTest> {
        match self {
            Pick::FromTheList => vec![SeaFlow::definition(), RoadFlow::definition()],
            Pick::OutsideTheList => vec![SeaFlow::definition()],
        }
    }
}

/// Makes the call of `case`. The scan of a body does not follow a helper, so the version lists the definitions itself.
async fn make_the_call(ctx: &WorkflowContext, case: Case) {
    let Case { form, pick } = case;
    match form {
        Form::RunStep => {
            let _ended = ctx.run_step(ByRoad::step_call(1).among(pick.tasks())).await;
        }
        Form::StartStep => {
            let _pending = ctx
                .start_step(ByRoad::step_call(1).among(pick.tasks()))
                .await;
        }
        Form::StartSteps => {
            let _pending = ctx
                .start_steps(vec![
                    ByRoad::step_call(1).among(Pick::FromTheList.tasks()),
                    ByRoad::step_call(2).among(pick.tasks()),
                ])
                .await;
        }
        Form::RunInlineStep => {
            let _ended = ctx
                .run_inline_step(ByRoad::inline_call(1).among(pick.tasks()))
                .await;
        }
        Form::RunDatabaseStep => {
            let _ended = ctx
                .run_database_step(BookRoad::call(1).among(pick.database_steps()))
                .await;
        }
        Form::RunChild => {
            let _ended = ctx.run_child(RoadFlow::call(1).among(pick.flows())).await;
        }
        Form::StartChild => {
            let _pending = ctx
                .start_child(
                    RoadFlow::call(1).among(pick.flows()),
                    ChildAtParentEnd::Cancel,
                )
                .await;
        }
    }
}

struct Picks;

#[horsies::workflow]
impl DurableFunction for Picks {
    const NAME: &'static str = "among_picks";
    const VERSION: u16 = 1;
    type Input = Case;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .other_target(ByRoad::definition())
            .other_target(BySea::definition())
            .other_target(BookRoad::definition())
            .other_target(BookSea::definition())
            .other_target(RoadFlow::definition())
            .other_target(SeaFlow::definition())
    }

    async fn run(ctx: WorkflowContext, input: Case) -> Result<i64, RunStop<NoError>> {
        make_the_call(&ctx, input).await;
        Ok(1)
    }
}

/// A graph with a task node and a child node. Each call lists the definitions by sea and by road, and the version lists the
/// ones by air beside them.
struct PicksOfAGraph;

#[horsies::workflow]
impl Graph for PicksOfAGraph {
    const NAME: &'static str = "among_picks_of_a_graph";
    const VERSION: u16 = 1;
    type Input = Pick;
    type Output = i64;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::NoDeadline,
            Pick::FromTheList,
        )
        .other_target(ByAir::definition())
        .other_target(AirFlow::definition())
    }

    fn build(g: &mut GraphBuilder, pick: Pick) -> GraphEnd<i64> {
        let (carrier, flow) = match pick {
            Pick::FromTheList => (ByRoad::call(1), RoadFlow::call(1)),
            Pick::OutsideTheList => (ByAir::call(1), AirFlow::call(1)),
        };
        let task = g.task(
            "task",
            carrier.among([BySea::definition(), ByRoad::definition()]),
        );
        let child = g.child(
            "child",
            flow.among([SeaFlow::definition(), RoadFlow::definition()]),
        );
        g.end(&task, AllOf::new().completed(&task).completed(&child))
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<ByRoad>()
        .task::<BySea>()
        .task::<ByAir>()
        .database_step_task::<BookRoad>()
        .database_step_task::<BookSea>()
        .durable_function::<RoadFlow>()
        .durable_function::<SeaFlow>()
        .durable_function::<AirFlow>()
        .durable_function::<Picks>()
        .graph::<PicksOfAGraph>()
}

/// How the run of each form ended with `pick`: `ended`, or the reason and the detail of its quarantine.
async fn ends_of(pick: Pick) -> Vec<(Form, String)> {
    let database = TestDatabase::create().await;
    let answer: Result<Vec<(Form, String)>, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let mut found = Vec::new();
            for form in FORMS {
                let run = match runtime.app().start(Picks::call(Case { form, pick })).await {
                    StartOutcome::Started(started) => started.run,
                    other => panic!("the start did not start: {other:?}"),
                };
                let _steps = runtime.run_until_idle(100).await.expect("idle");
                let end = match runtime.app().state(&run).await.expect("a state").state {
                    WorkflowRunState::Quarantined(held) => {
                        format!("{}: {}", held.quarantine.reason, held.quarantine.detail)
                    }
                    WorkflowRunState::Ended(_) => "ended".to_owned(),
                    other => format!("open: {other}"),
                };
                found.push((form, end));
            }
            Ok(found)
        },
    )
    .await;
    answer.expect("the test runtime opens and closes")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pick_outside_the_list_of_its_call_quarantines_the_run_with_its_reason() {
    for (form, end) in ends_of(Pick::OutsideTheList).await {
        assert!(
            end.starts_with("STEP_NOT_IN_DEFINITIONS: ")
                && end.contains("is not in the call's among list"),
            "{form:?}: {end}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pick_from_the_list_of_its_call_runs() {
    let expected = FORMS.map(|form| (form, "ended".to_owned()));
    assert_eq!(ends_of(Pick::FromTheList).await, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_and_a_start_outside_a_durable_function_refuse_the_list() {
    let database = TestDatabase::create().await;
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            match app
                .send(ByRoad::call(1).among([ByRoad::definition()]))
                .await
            {
                SendOutcome::NotSent(SendReason::InvalidCall(refused)) => {
                    assert!(refused.detail.contains("`among`"), "{refused:?}");
                }
                other => panic!("the send is refused: {other:?}"),
            }
            match app
                .start(RoadFlow::call(1).among([RoadFlow::definition()]))
                .await
            {
                StartOutcome::NotStarted(StartReason::InvalidCall(refused)) => {
                    assert!(refused.detail.contains("`among`"), "{refused:?}");
                }
                other => panic!("the start is refused: {other:?}"),
            }
            Ok(())
        },
    )
    .await;
    answer.expect("the test runtime opens and closes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graph_node_outside_the_list_of_its_call_refuses_the_build_and_one_from_it_runs() {
    let database = TestDatabase::create().await;
    let answer: Result<Vec<String>, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let mut ends = Vec::new();
            for pick in [Pick::OutsideTheList, Pick::FromTheList] {
                let run = match runtime.app().start(PicksOfAGraph::call(pick)).await {
                    StartOutcome::Started(started) => started.run,
                    other => panic!("the start did not start: {other:?}"),
                };
                let _steps = runtime.run_until_idle(100).await.expect("idle");
                ends.push(
                    match runtime.app().state(&run).await.expect("a state").state {
                        WorkflowRunState::Quarantined(held) => {
                            format!("{}: {}", held.quarantine.reason, held.quarantine.detail)
                        }
                        WorkflowRunState::Ended(_) => "ended".to_owned(),
                        other => format!("open: {other}"),
                    },
                );
            }
            Ok(ends)
        },
    )
    .await;
    let ends = answer.expect("the test runtime opens and closes");
    assert!(
        ends[0].starts_with(
            "GRAPH_BUILD_REFUSED: the graph build has 2 problem(s); NODE_DEFINITION_NOT_IN_CANDIDATES: "
        ),
        "{ends:?}"
    );
    assert_eq!(ends[1], "ended");
}
