//! End-to-end PostgreSQL tests (`TestRuntime`) of a user value with the most levels that it may have: 200 lists and
//! objects, one in the other. Each place that takes such a value gives it back. The reader of `serde_json` refuses more
//! than 128 levels by itself, so a reader that keeps this limit loses a value that the client wrote.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use perennial::{
    AllOf, AttemptStop, BoundedWaitAnswer, ChangeOf, Definitions, DurableFunction,
    DurableFunctionSpec, EndHook, EndHooksReadAnswer, Execution, Graph, GraphBuilder, GraphEnd,
    GraphSpec, NoError, NodeOutcome, NodeOutcomeValue, NodeValue, PerennialError,
    PublishedReadAnswer, PublishedValue, PublishedWaitAnswer, ReplyAnswer, ReplyWaitAnswer,
    RunDeadline, RunEndAnswer, RunEndHookInput, RunId, RunStop, SendOutcome, Signal, SignalOutcome,
    StartOutcome, StepError, Task, TaskSpec, TestRuntime, TestSettings, WaitAnswer, WaitError,
    WorkflowContext, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

const DAY: Duration = Duration::from_secs(86_400);
const SECOND: Duration = Duration::from_secs(1);

/// The most levels of lists and objects of a value that user code builds.
const MOST: usize = 200;
/// The most levels of the one field of a declared error: its stored data has two objects around the field, and the
/// error that a worker child reports is one more object around the data.
const MOST_IN_AN_ERROR: usize = MOST - 3;

const PAGE: PublishedValue<Nested> = PublishedValue::new("nested_page");
const TURN: Signal<Nested, Nested> = Signal::new("nested_turn", 4);

/// Lists in lists: one level for each list.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Nested(Vec<Nested>);

fn nested(levels: usize) -> Nested {
    (1..levels).fold(Nested(Vec::new()), |inner, _| Nested(vec![inner]))
}

fn levels_of(value: &Nested) -> usize {
    let mut levels = 1;
    let mut list = value;
    while let Some(inner) = list.0.first() {
        levels += 1;
        list = inner;
    }
    levels
}

#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
enum Rejected {
    #[perennial(code = "NESTED_REJECTED")]
    Rejected { page: Nested },
}

/// Gives its input back.
struct Echoes;

#[perennial::task]
impl Task for Echoes {
    const NAME: &'static str = "nested_echoes";
    type Input = Nested;
    type Output = Nested;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: perennial::Attempt,
        input: Nested,
    ) -> Result<Nested, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// Fails with its input in the data of its declared error.
struct Rejects;

#[perennial::task]
impl Task for Rejects {
    const NAME: &'static str = "nested_rejects";
    type Input = Nested;
    type Output = i64;
    type Error = Rejected;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: perennial::Attempt,
        input: Nested,
    ) -> Result<i64, AttemptStop<Rejected>> {
        Err(Rejected::Rejected { page: input }.into())
    }
}

/// Publishes its input and reads it back. Its output is the levels of the value that it read.
struct Publishes;

#[perennial::task]
impl Task for Publishes {
    const NAME: &'static str = "nested_publishes";
    type Input = Nested;
    type Output = usize;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).publish(PAGE)
    }

    async fn run(
        attempt: perennial::Attempt,
        input: Nested,
    ) -> Result<usize, AttemptStop<NoError>> {
        attempt.publish(PAGE, input).await;
        match attempt.read_published(PAGE).await {
            Ok(PublishedReadAnswer::Published(page)) => Ok(levels_of(&page)),
            other => panic!("the attempt reads its value: {other:?}"),
        }
    }
}

/// The end hook of `GivesAPage`: its output is the levels of the output of the run that ended.
struct SeesThePage;

#[perennial::task]
impl Task for SeesThePage {
    const NAME: &'static str = "nested_sees_the_page";
    type Input = RunEndHookInput<i64, Nested, NoError>;
    type Output = usize;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: perennial::Attempt,
        input: Self::Input,
    ) -> Result<usize, AttemptStop<NoError>> {
        match input.end {
            Ok(page) => Ok(levels_of(&page)),
            Err(failure) => panic!("the run completed: {failure:?}"),
        }
    }
}

struct GivesAPage;

#[perennial::workflow]
impl DurableFunction for GivesAPage {
    const NAME: &'static str = "nested_gives_a_page";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = Nested;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .end_hook(EndHook::task(SeesThePage::definition(), None))
    }

    async fn run(_ctx: WorkflowContext, _input: i64) -> Result<Nested, RunStop<NoError>> {
        Ok(nested(MOST))
    }
}

/// Waits for a page, replies with it, publishes it and completes with it.
struct Turns;

#[perennial::workflow]
impl DurableFunction for Turns {
    const NAME: &'static str = "nested_turns";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = Nested;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .signal(TURN)
            .publish(PAGE)
    }

    async fn run(ctx: WorkflowContext, _input: i64) -> Result<Nested, RunStop<NoError>> {
        match ctx.wait(TURN.arrival(), DAY).await {
            BoundedWaitAnswer::Member(received) => {
                ctx.reply(&received, received.payload.clone()).await;
                ctx.publish(PAGE, received.payload.clone()).await;
                Ok(received.payload)
            }
            BoundedWaitAnswer::TimeReached(_) => panic!("no page came"),
        }
    }
}

/// Gives a page to each call that takes a value. Its output is the levels of what came back, with the name of the call.
struct PassesItOn;

#[perennial::workflow]
impl DurableFunction for PassesItOn {
    const NAME: &'static str = "nested_passes_it_on";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = Vec<(String, usize)>;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .other_target(Turns::definition())
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<Self::Output, RunStop<NoError>> {
        let mut found = Vec::new();
        let mut note = |call: &str, page: &Nested| found.push((call.to_owned(), levels_of(page)));
        let queued = ctx.run_step(Echoes::step_call(nested(MOST))).await?;
        note("a queued step", &queued);
        let inline = ctx
            .run_inline_step(Echoes::inline_call(nested(MOST)))
            .await?;
        note("an inline step", &inline);
        match ctx
            .run_step(Rejects::step_call(nested(MOST_IN_AN_ERROR)))
            .await
        {
            Err(StepError::Failed(Rejected::Rejected { page })) => note("a declared error", &page),
            other => panic!("the step fails with its error: {other:?}"),
        }
        let recorded = ctx.record(|| nested(MOST)).await?;
        note("a recorded value", &recorded);
        let child = ctx.run_child(GivesAPage::child_call(input)).await?;
        note("a child", &child);

        let turning = ctx.start(Turns::call(input)).await?.run;
        let signaled = ctx
            .signal(&turning, TURN.with(nested(MOST)))
            .await
            .expect("the signal is sent");
        match ctx.wait(ChangeOf::reply(&signaled), DAY).await {
            BoundedWaitAnswer::Member(Ok(ReplyAnswer::Replied(page))) => note("a reply", &page),
            other => panic!("the run replies: {other:?}"),
        }
        match ctx.wait(ChangeOf::end(&turning), DAY).await {
            BoundedWaitAnswer::Member(Ok(RunEndAnswer::Ended(Ok(page)))) => {
                note("a watched end", &page);
            }
            other => panic!("the run completes: {other:?}"),
        }
        match ctx.wait(ChangeOf::published(&turning, PAGE), DAY).await {
            BoundedWaitAnswer::Member(Ok(seen)) => note("a watched published value", &seen.value),
            other => panic!("the run published: {other:?}"),
        }
        match ctx.published(&turning, PAGE).await {
            Ok(PublishedReadAnswer::Published(page)) => note("a published value", &page),
            other => panic!("the run published: {other:?}"),
        }
        Ok(found)
    }
}

/// The value and the outcomes of the nodes before it.
#[derive(Debug, Serialize, Deserialize)]
struct Collected {
    page: NodeValue<Nested>,
    outcome: NodeOutcomeValue<Nested, NoError>,
    rejected: NodeOutcomeValue<i64, Rejected>,
}

/// Its output is the levels of each member of its input.
struct Measures;

#[perennial::task]
impl Task for Measures {
    const NAME: &'static str = "nested_measures";
    type Input = Collected;
    type Output = Vec<usize>;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: perennial::Attempt,
        input: Collected,
    ) -> Result<Vec<usize>, AttemptStop<NoError>> {
        let outcome = match input.outcome.into_inner() {
            NodeOutcome::Completed(page) => levels_of(&page),
            other => panic!("the first node completed: {other:?}"),
        };
        let rejected = match input.rejected.into_inner() {
            NodeOutcome::Failed(Rejected::Rejected { page }) => levels_of(&page),
            other => panic!("the second node failed: {other:?}"),
        };
        Ok(vec![levels_of(&input.page.into_inner()), outcome, rejected])
    }
}

struct CollectsPages;

#[perennial::workflow]
impl Graph for CollectsPages {
    const NAME: &'static str = "nested_collects_pages";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = Vec<usize>;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, 1)
    }

    fn build(g: &mut GraphBuilder, _input: i64) -> GraphEnd<Vec<usize>> {
        let echoed = g.task("echoed", Echoes::node_call(nested(MOST)));
        let rejected = g.task("rejected", Rejects::node_call(nested(MOST_IN_AN_ERROR)));
        let measured = g.task_after(
            "measured",
            Measures::node_call(Collected {
                page: echoed.value(),
                outcome: echoed.outcome(),
                rejected: rejected.outcome(),
            }),
            AllOf::new().completed(&echoed).ended(&rejected),
        );
        g.end(&measured, AllOf::new().completed(&measured))
    }
}

/// Its output is the levels of its input.
struct MeasuresItsInput;

#[perennial::workflow]
impl DurableFunction for MeasuresItsInput {
    const NAME: &'static str = "nested_measures_its_input";
    const VERSION: u16 = 1;
    type Input = Nested;
    type Output = usize;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(_ctx: WorkflowContext, input: Nested) -> Result<usize, RunStop<NoError>> {
        Ok(levels_of(&input))
    }
}

struct EchoesItsInput;

#[perennial::workflow]
impl Graph for EchoesItsInput {
    const NAME: &'static str = "nested_echoes_its_input";
    const VERSION: u16 = 1;
    type Input = Nested;
    type Output = Nested;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, nested(1))
    }

    fn build(g: &mut GraphBuilder, input: Nested) -> GraphEnd<Nested> {
        let echoed = g.task("echoed", Echoes::node_call(input));
        g.end(&echoed, AllOf::new().completed(&echoed))
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Echoes>()
        .task::<Rejects>()
        .task::<Publishes>()
        .task::<SeesThePage>()
        .task::<Measures>()
        .durable_function::<GivesAPage>()
        .durable_function::<Turns>()
        .durable_function::<PassesItOn>()
        .durable_function::<MeasuresItsInput>()
        .graph::<CollectsPages>()
        .graph::<EchoesItsInput>()
}

fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: StartOutcome<R, N, M>,
) -> R {
    match outcome {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start did not start: {other:?}"),
    }
}

fn sent<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: SendOutcome<R, N, M>,
) -> R {
    match outcome {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the send did not send: {other:?}"),
    }
}

async fn idle(runtime: &TestRuntime) {
    let _steps = runtime.run_until_idle(300).await.expect("idle");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_run_gives_back_its_input_output_error_and_published_value_of_the_most_levels() {
    let database = TestDatabase::create().await;
    let answer: Result<Vec<usize>, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let echoing = sent(app.send(Echoes::call(nested(MOST))).await);
            let rejecting = sent(app.send(Rejects::call(nested(MOST_IN_AN_ERROR))).await);
            let publishing = sent(app.send(Publishes::call(nested(MOST))).await);
            idle(runtime).await;

            let input = app.input(&echoing).await.expect("the input reads");
            let output = match app.wait(&echoing, SECOND).await {
                Ok(WaitAnswer::Completed(page)) => page,
                other => panic!("the output reads: {other:?}"),
            };
            let error = match app.wait(&rejecting, SECOND).await {
                Err(WaitError::Failed(Rejected::Rejected { page })) => page,
                other => panic!("the error reads: {other:?}"),
            };
            let in_the_attempt = match app.wait(&publishing, SECOND).await {
                Ok(WaitAnswer::Completed(levels)) => levels,
                other => panic!("the attempt read its value: {other:?}"),
            };
            let published = match app.published(&publishing, PAGE).await {
                Ok(PublishedReadAnswer::Published(page)) => page,
                other => panic!("the published value reads: {other:?}"),
            };
            let seen = match app.wait_published(&publishing, PAGE, SECOND).await {
                Ok(PublishedWaitAnswer::Seen(seen)) => seen.value,
                other => panic!("the wait gives the value: {other:?}"),
            };
            let mut found: Vec<usize> = [&input, &output, &error, &published, &seen]
                .map(levels_of)
                .to_vec();
            found.push(in_the_attempt);
            Ok(found)
        },
    )
    .await;
    assert_eq!(
        answer.expect("scope"),
        [MOST, MOST, MOST_IN_AN_ERROR, MOST, MOST, MOST]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_call_of_a_durable_function_gives_back_a_value_of_the_most_levels() {
    let database = TestDatabase::create().await;
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let run = started(app.start(PassesItOn::call(1)).await);
            idle(runtime).await;
            let found = match app.wait(&run, SECOND).await {
                Ok(WaitAnswer::Completed(found)) => found,
                other => panic!(
                    "the run completes: {other:?}; {:?}",
                    app.state(&run).await.expect("a state").state
                ),
            };
            assert_eq!(found.len(), 9, "{found:?}");
            for (call, levels) in &found {
                let written = match call.as_str() {
                    "a declared error" => MOST_IN_AN_ERROR,
                    _ => MOST,
                };
                assert_eq!(*levels, written, "{call}");
            }
            let step = app
                .step(&run, 1_u32, Echoes::definition())
                .await
                .expect("the client reads the step");
            match step.outcome {
                Some(Ok(page)) => assert_eq!(levels_of(&page), MOST),
                other => panic!("the step completed: {other:?}"),
            }
            Ok(())
        },
    )
    .await;
    answer.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signal_and_its_reply_of_the_most_levels_read_back() {
    let database = TestDatabase::create().await;
    let answer: Result<usize, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let run = started(app.start(Turns::call(1)).await);
            idle(runtime).await;
            let signaled = match app.signal(&run, TURN.with(nested(MOST))).await {
                SignalOutcome::Signaled(signaled) => signaled,
                other => panic!("the signal is sent: {other:?}"),
            };
            idle(runtime).await;
            match app.wait_reply(&signaled, SECOND).await {
                Ok(ReplyWaitAnswer::Replied(page)) => Ok(levels_of(&page)),
                other => panic!("the run replies: {other:?}"),
            }
        },
    )
    .await;
    assert_eq!(answer.expect("scope"), MOST);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graph_node_and_an_end_hook_read_values_of_the_most_levels() {
    let database = TestDatabase::create().await;
    let answer: Result<(Vec<usize>, usize), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let graph = started(app.start(CollectsPages::call(1)).await);
            let subject = started(app.start(GivesAPage::call(1)).await);
            idle(runtime).await;
            let collected = match app.wait(&graph, SECOND).await {
                Ok(WaitAnswer::Completed(levels)) => levels,
                other => {
                    let node = app.step(&graph, "measured", Measures::definition()).await;
                    panic!("the graph completes: {other:?}; its last node: {node:?}")
                }
            };
            let hook = match app.end_hooks(&subject).await.expect("the hooks") {
                EndHooksReadAnswer::Found(runs) => match runs.as_slice() {
                    [RunId::Task(id)] => SeesThePage::ref_of(id.clone()),
                    other => panic!("one hook run: {other:?}"),
                },
                EndHooksReadAnswer::SubjectNotEnded => panic!("the run has not ended"),
            };
            match app.wait(&hook, SECOND).await {
                Ok(WaitAnswer::Completed(levels)) => Ok((collected, levels)),
                other => panic!("the hook completes: {other:?}"),
            }
        },
    )
    .await;
    assert_eq!(
        answer.expect("scope"),
        (vec![MOST, MOST, MOST_IN_AN_ERROR], MOST)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_function_and_a_graph_read_an_input_of_the_most_levels() {
    let database = TestDatabase::create().await;
    let answer: Result<(usize, usize), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let durable = started(app.start(MeasuresItsInput::call(nested(MOST))).await);
            let graph = started(app.start(EchoesItsInput::call(nested(MOST))).await);
            idle(runtime).await;
            let measured = match app.wait(&durable, SECOND).await {
                Ok(WaitAnswer::Completed(levels)) => levels,
                other => panic!(
                    "the durable function reads its input: {other:?}; {:?}",
                    app.state(&durable).await.expect("a state").state
                ),
            };
            match app.wait(&graph, SECOND).await {
                Ok(WaitAnswer::Completed(page)) => Ok((measured, levels_of(&page))),
                other => panic!(
                    "the graph reads its input: {other:?}; {:?}",
                    app.state(&graph).await.expect("a state").state
                ),
            }
        },
    )
    .await;
    assert_eq!(answer.expect("scope"), (MOST, MOST));
}
