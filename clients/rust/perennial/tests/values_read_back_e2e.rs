//! A value that the client takes reads back as it was given: an output `()` or `None` in the outcome of a node and in
//! the input of an end hook, and a value nested to its bound of 200 levels. A value that JSON cannot write (`NaN`,
//! infinity) is refused before anything is stored, never stored as `null`. A value or an error that another build of the
//! definition wrote, and that does not read as the type of the ref, is a reason of the read, never a panic of the reader.
//!
//! The tests on a database need `PERENNIAL_TEST_DATABASE_URL`.

use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Client, Config, Database, Definitions, DurableFunction,
    DurableFunctionSpec, EndHook, Execution, Graph, GraphBuilder, GraphEnd, GraphRunEndHookInput,
    GraphSpec, NoError, NodeOutcome, NodeOutcomeValue, Once, PerennialError, PublishedReadAnswer,
    PublishedValue, Retention, Retry, RunEndHookInput, RunStop, SendOutcome, Signal, StartOutcome,
    StepEnd, StepEndHookInput, Task, TaskSpec, TestRuntime, TestSettings, WaitAnswer,
    WorkflowContext,
    sets::{SendReason, TestRuntimeReason},
};
use perennial_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

const DAY: Duration = Duration::from_secs(86_400);
const HOOK_SAW: PublishedValue<String> = PublishedValue::new("hook_saw");
const LEVEL: PublishedValue<f64> = PublishedValue::new("level");
const MEASURED: Signal<f64, std::convert::Infallible> = Signal::new("measured", 10);

fn task_spec<D: Task>() -> TaskSpec<D> {
    TaskSpec::new(Execution::Shared, Duration::from_secs(10))
        .cancel_grace(Duration::from_secs(1))
        .retry(Retry::none())
        .retention(Retention::days(1))
}

// ---------------------------------------------------------------------------------------------------------------------
// A value that is JSON `null`, from the texts that the core writes
// ---------------------------------------------------------------------------------------------------------------------

/// The outcome of a completed node, as the core writes it into the input of a later node.
fn node_outcome<T: serde::de::DeserializeOwned>(value: &str) -> NodeOutcomeValue<T, NoError> {
    serde_json::from_str(&format!(r#"{{"kind":"ok","value":{value}}}"#))
        .expect("the outcome of a completed node reads")
}

#[test]
fn the_outcome_of_a_node_with_no_value_reads_as_completed() {
    assert_eq!(
        node_outcome::<()>("null").into_inner(),
        NodeOutcome::Completed(())
    );
    assert_eq!(
        node_outcome::<Option<i64>>("null").into_inner(),
        NodeOutcome::Completed(None)
    );
    assert_eq!(
        node_outcome::<Option<i64>>("7").into_inner(),
        NodeOutcome::Completed(Some(7))
    );
}

const RUN: &str = "01900000-0000-7000-8000-000000000001";

/// The input of a run end hook of a completed run, as the core writes it.
fn run_end_text(form: &str, value: &str) -> String {
    format!(
        r#"{{"end_hook_input":2,"subject":"RUN_END","run_id":"{RUN}","workflow_name":"wf","workflow_version":1,"form":"{form}","input":1,"end_kind":"COMPLETED","end_cause":{{"kind":"NONE"}},"outcome":{{"kind":"VALUE","value":{value}}},"ended_at":"2026-12-09T10:30:00.000000Z","end_request":{{"kind":"NOT_REQUESTED"}}}}"#
    )
}

#[test]
fn the_end_hook_input_of_a_run_with_no_value_reads_as_completed() {
    let of_unit: RunEndHookInput<i64, (), NoError> =
        serde_json::from_str(&run_end_text("DURABLE_FUNCTION", "null"))
            .expect("the hook input reads");
    assert_eq!(of_unit.end, Ok(()));
    let of_none: RunEndHookInput<i64, Option<i64>, NoError> =
        serde_json::from_str(&run_end_text("DURABLE_FUNCTION", "null"))
            .expect("the hook input reads");
    assert_eq!(of_none.end, Ok(None));
    let of_graph: GraphRunEndHookInput<i64, ()> =
        serde_json::from_str(&run_end_text("GRAPH", "null")).expect("the hook input reads");
    assert_eq!(of_graph.end, Ok(()));
}

#[test]
fn the_end_hook_input_of_a_step_with_no_value_reads_as_completed() {
    let text = format!(
        r#"{{"end_hook_input":2,"subject":"STEP_END","run_id":"{RUN}","step_seq":4,"step_state":"SUCCEEDED","end_cause":{{"kind":"NONE"}},"work":{{"kind":"TASK_RUN","id":"{RUN}","superseded_attempts":0}},"input":1,"outcome":{{"kind":"VALUE","value":null}},"ended_at":"2026-12-09T10:30:00.000000Z"}}"#
    );
    let read: StepEndHookInput<i64, (), NoError> =
        serde_json::from_str(&text).expect("the hook input reads");
    assert_eq!(read.end, StepEnd::Ended(Ok(())));
}

// ---------------------------------------------------------------------------------------------------------------------
// The same values through a run
// ---------------------------------------------------------------------------------------------------------------------

/// A task with no output value.
struct Quiet;

#[perennial::task]
impl Task for Quiet {
    const NAME: &'static str = "value_quiet";
    type Input = i64;
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        task_spec()
    }
    async fn run(_attempt: Attempt, _input: i64) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AfterQuiet {
    task: NodeOutcomeValue<(), NoError>,
    join: NodeOutcomeValue<(), NoError>,
}

/// A task that takes the outcomes of a [`Quiet`] node and of a join node: neither has a value.
struct SaysWhatEnded;

#[perennial::task]
impl Task for SaysWhatEnded {
    const NAME: &'static str = "value_says_what_ended";
    type Input = AfterQuiet;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        task_spec()
    }
    async fn run(_attempt: Attempt, input: AfterQuiet) -> Result<String, AttemptStop<NoError>> {
        Ok(format!(
            "{:?} {:?}",
            input.task.into_inner(),
            input.join.into_inner()
        ))
    }
}

struct QuietThenSays;

#[perennial::workflow]
impl Graph for QuietThenSays {
    const NAME: &'static str = "value_quiet_then_says";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = String;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, DAY, 1).retention(Retention::days(1))
    }
    fn build(g: &mut GraphBuilder, input: i64) -> GraphEnd<String> {
        let quiet = g.task("quiet", Quiet::node_call(input));
        let joined = g.join("joined", AllOf::new().completed(&quiet));
        let says = g.task_after(
            "says",
            SaysWhatEnded::node_call(AfterQuiet {
                task: quiet.outcome(),
                join: joined.outcome(),
            }),
            AllOf::new().ended(&quiet).ended(&joined),
        );
        g.end(&says, AllOf::new().completed(&says))
    }
}

/// The step end hook of a [`Quiet`] step: it publishes what it saw.
struct QuietStepEnded;

#[perennial::task]
impl Task for QuietStepEnded {
    const NAME: &'static str = "value_quiet_step_ended";
    type Input = StepEndHookInput<i64, (), NoError>;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        task_spec().publish(HOOK_SAW)
    }
    async fn run(
        attempt: Attempt,
        input: StepEndHookInput<i64, (), NoError>,
    ) -> Result<String, AttemptStop<NoError>> {
        attempt.publish(HOOK_SAW, format!("{:?}", input.end)).await;
        Ok(format!("{:?}", input.end))
    }
}

struct QuietStep;

#[perennial::workflow]
impl DurableFunction for QuietStep {
    const NAME: &'static str = "value_quiet_step";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = ();
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).retention(Retention::days(1))
    }
    async fn run(ctx: WorkflowContext, input: i64) -> Result<(), RunStop<NoError>> {
        ctx.run_step_with_end_hooks(
            Quiet::step_call(input),
            [EndHook::task(QuietStepEnded::definition(), None)],
        )
        .await?;
        Ok(())
    }
}

/// The value of a run that completed; another answer fails the test with its facts.
async fn completed<R: perennial::RunRef>(rt: &TestRuntime, run: &R) -> R::Output
where
    R::Output: std::fmt::Debug,
{
    match rt.app().wait(run, Duration::ZERO).await {
        Ok(WaitAnswer::Completed(value)) => value,
        Ok(_) => panic!("the run is still open"),
        Err(_) => panic!("the run did not complete"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_takes_the_outcome_of_a_node_that_has_no_output_value() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .task::<Quiet>()
            .task::<SaysWhatEnded>()
            .graph::<QuietThenSays>(),
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            let run = match rt.app().start(QuietThenSays::call(1)).await {
                StartOutcome::Started(started) => started.run,
                other => panic!("the start of the graph: {other:?}"),
            };
            rt.run_until_idle(500).await.expect("the runtime is idle");
            let state = rt.app().state(&run).await.expect("the state of the run");
            assert_eq!(
                completed(rt, &run).await,
                "Completed(()) Completed(())",
                "{state:?}"
            );
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime ends");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_end_hook_runs_after_a_step_that_has_no_output_value() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .task::<Quiet>()
            .task::<QuietStepEnded>()
            .durable_function::<QuietStep>(),
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            let run = match rt.app().start(QuietStep::call(1)).await {
                StartOutcome::Started(started) => started.run,
                other => panic!("the start of the function: {other:?}"),
            };
            rt.run_until_idle(500).await.expect("the runtime is idle");
            let hooks = match rt.app().step_end_hooks(&run, 1_u32).await {
                Ok(perennial::EndHooksReadAnswer::Found(hooks)) => hooks,
                other => panic!("the end hooks of the step: {other:?}"),
            };
            let Some(perennial::RunId::Task(hook)) = hooks.first().cloned() else {
                panic!("one task hook started: {hooks:?}");
            };
            let hook = QuietStepEnded::ref_of(hook);
            let state = rt.app().state(&hook).await.expect("the state of the hook");
            assert_eq!(completed(rt, &hook).await, "Ended(Ok(()))", "{state:?}");
            assert!(matches!(
                rt.app().published(&hook, HOOK_SAW).await,
                Ok(PublishedReadAnswer::Published(_))
            ));
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime ends");
}

// ---------------------------------------------------------------------------------------------------------------------
// Numbers that JSON cannot write
// ---------------------------------------------------------------------------------------------------------------------

struct Measure;

#[perennial::task]
impl Task for Measure {
    const NAME: &'static str = "value_measure";
    type Input = Option<f64>;
    type Output = Option<f64>;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        task_spec().publish(LEVEL)
    }
    async fn run(
        _attempt: Attempt,
        input: Option<f64>,
    ) -> Result<Option<f64>, AttemptStop<NoError>> {
        // An input of 0 gives a number that JSON cannot write.
        Ok(input.map(|value| 1.0 / value))
    }
}

struct Measuring;

#[perennial::workflow]
impl DurableFunction for Measuring {
    const NAME: &'static str = "value_measuring";
    const VERSION: u16 = 1;
    type Input = f64;
    type Output = f64;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY)
            .retention(Retention::days(1))
            .signal(MEASURED)
    }
    async fn run(_ctx: WorkflowContext, input: f64) -> Result<f64, RunStop<NoError>> {
        Ok(input)
    }
}

/// A client that never reaches a server: a refusal of a value comes before the first statement.
fn client_with_no_server() -> Client {
    Client::create(
        Definitions::new()
            .task::<Measure>()
            .durable_function::<Measuring>(),
        Config::new(Database::new("postgres://postgres@127.0.0.1:1/none")),
    )
    .expect("a client that never connects")
    .with_give_up_after(Duration::ZERO)
    .expect("a whole bound")
}

#[tokio::test]
async fn an_input_with_a_number_that_json_cannot_write_is_refused_by_the_send() {
    for number in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let answer = client_with_no_server()
            .send(Measure::call(Some(number)))
            .await;
        assert!(
            matches!(
                &answer,
                SendOutcome::NotSent(SendReason::InvalidCall(invalid))
                    if invalid.code == perennial::sets::SendInvalid::InputRefused
            ),
            "{number}: {answer:?}"
        );
        let answer = client_with_no_server().start(Measuring::call(number)).await;
        assert!(
            matches!(
                &answer,
                StartOutcome::NotStarted(perennial::sets::StartReason::InvalidCall(invalid))
                    if invalid.code == perennial::sets::StartInvalid::InputRefused
            ),
            "{number}: {answer:?}"
        );
    }
}

#[tokio::test]
async fn a_payload_with_a_number_that_json_cannot_write_is_refused_by_the_signal() {
    let answer = client_with_no_server()
        .signal_or_start(
            Measuring::call(1.0),
            Once::keep("k", DAY),
            MEASURED.with(f64::NAN).dedup_key("d"),
        )
        .await;
    let text = format!("{answer:?}");
    assert!(text.contains("PayloadRefused"), "{text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_that_returns_a_number_that_json_cannot_write_does_not_complete_with_another_value()
{
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new().task::<Measure>(),
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            let run = match rt.app().send(Measure::call(Some(0.0))).await {
                SendOutcome::Sent(sent) => sent.run,
                other => panic!("the send: {other:?}"),
            };
            rt.run_until_idle(100).await.expect("the runtime is idle");
            match rt.app().wait(&run, Duration::ZERO).await {
                Ok(WaitAnswer::Completed(value)) => {
                    panic!("the body returned infinity and the run completed with {value:?}")
                }
                Ok(_) => panic!("the run is still open"),
                Err(ended) => {
                    let text = format!("{ended:?}");
                    assert!(text.contains("ReturnValueNotStorable"), "{text}");
                }
            }
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime ends");
}

// ---------------------------------------------------------------------------------------------------------------------
// An integer above 64 bits
// ---------------------------------------------------------------------------------------------------------------------

const WIDE: u128 = 1 << 100;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WideAfter {
    amount: u128,
    after: NodeOutcomeValue<(), NoError>,
}

struct WideNode;

#[perennial::task]
impl Task for WideNode {
    const NAME: &'static str = "value_wide_node";
    type Input = WideAfter;
    type Output = u128;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        task_spec()
    }
    async fn run(_attempt: Attempt, input: WideAfter) -> Result<u128, AttemptStop<NoError>> {
        Ok(input.amount)
    }
}

struct WidePlain;

#[perennial::task]
impl Task for WidePlain {
    const NAME: &'static str = "value_wide_plain";
    type Input = u128;
    type Output = u128;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        task_spec()
    }
    async fn run(_attempt: Attempt, input: u128) -> Result<u128, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// Gives one wide integer to a node alone, and one beside the outcome of that node.
struct WideGraph;

#[perennial::workflow]
impl Graph for WideGraph {
    const NAME: &'static str = "value_wide_graph";
    const VERSION: u16 = 1;
    type Input = u128;
    type Output = u128;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, DAY, WIDE).retention(Retention::days(1))
    }
    fn build(g: &mut GraphBuilder, input: u128) -> GraphEnd<u128> {
        let plain = g.task("plain", WidePlain::node_call(input));
        let joined = g.join("joined", AllOf::new().completed(&plain));
        let last = g.task_after(
            "last",
            WideNode::node_call(WideAfter {
                amount: input,
                after: joined.outcome(),
            }),
            AllOf::new().completed(&plain).ended(&joined),
        );
        g.end(&last, AllOf::new().completed(&last))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_integer_above_64_bits_reaches_a_node_with_every_digit() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .task::<WidePlain>()
            .task::<WideNode>()
            .graph::<WideGraph>(),
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            let run = match rt.app().start(WideGraph::call(WIDE)).await {
                StartOutcome::Started(started) => started.run,
                other => panic!("the start of the graph: {other:?}"),
            };
            rt.run_until_idle(500).await.expect("the runtime is idle");
            let state = rt.app().state(&run).await.expect("the state of the run");
            match rt.app().wait(&run, Duration::ZERO).await {
                Ok(WaitAnswer::Completed(value)) => assert_eq!(value, WIDE),
                other => panic!("the graph completes: {other:?} {state:?}"),
            }
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime ends");
}

// ---------------------------------------------------------------------------------------------------------------------
// A value nested to its bound
// ---------------------------------------------------------------------------------------------------------------------

/// A list in a list: `depth` levels of arrays.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Nested(Vec<Nested>);

fn nested(depth: usize) -> Nested {
    (1..depth).fold(Nested(Vec::new()), |inner, _| Nested(vec![inner]))
}

struct Deep;

#[perennial::task]
impl Task for Deep {
    const NAME: &'static str = "value_deep";
    type Input = Nested;
    type Output = Nested;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        task_spec()
    }
    async fn run(_attempt: Attempt, input: Nested) -> Result<Nested, AttemptStop<NoError>> {
        Ok(input)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_nested_to_its_bound_of_200_levels_reads_back() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new().task::<Deep>(),
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            for depth in [120_usize, 150, 200] {
                let run = match rt.app().send(Deep::call(nested(depth))).await {
                    SendOutcome::Sent(sent) => sent.run,
                    other => panic!("the send of {depth} levels: {other:?}"),
                };
                rt.run_until_idle(100).await.expect("the runtime is idle");
                match rt.app().wait(&run, Duration::ZERO).await {
                    Ok(WaitAnswer::Completed(value)) => assert_eq!(value, nested(depth)),
                    Ok(_) => panic!("the run of {depth} levels is still open"),
                    Err(ended) => panic!("the run of {depth} levels: {ended:?}"),
                }
            }
            let refused = rt.app().send(Deep::call(nested(201))).await;
            assert!(
                matches!(
                    &refused,
                    SendOutcome::NotSent(SendReason::InvalidCall(invalid))
                        if invalid.code == perennial::sets::SendInvalid::InputRefused
                ),
                "{refused:?}"
            );
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime ends");
}

// ---------------------------------------------------------------------------------------------------------------------
// A value and an error that another build of the definition wrote
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
enum TextRefused {
    #[perennial(code = "VALUE_TEXT_REFUSED")]
    Text { text: String },
}

#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
enum NumberRefused {
    #[perennial(code = "VALUE_NUMBER_REFUSED")]
    Number { number: i64 },
}

/// Gives its input, and refuses the text `refuse`.
struct SaysText;

#[perennial::task]
impl Task for SaysText {
    const NAME: &'static str = "value_says";
    type Input = String;
    type Output = String;
    type Error = TextRefused;
    fn spec() -> TaskSpec<Self> {
        task_spec()
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<TextRefused>> {
        match input.as_str() {
            "refuse" => Err(TextRefused::Text { text: input }.into()),
            _ => Ok(input),
        }
    }
}

/// The task of [`SaysText`] in a build that takes, gives and refuses numbers.
struct SaysNumber;

#[perennial::task]
impl Task for SaysNumber {
    const NAME: &'static str = "value_says";
    type Input = i64;
    type Output = i64;
    type Error = NumberRefused;
    fn spec() -> TaskSpec<Self> {
        task_spec()
    }
    async fn run(_attempt: Attempt, input: i64) -> Result<i64, AttemptStop<NumberRefused>> {
        match input {
            0 => Err(NumberRefused::Number { number: input }.into()),
            _ => Ok(input),
        }
    }
}

/// The debug text of what `read` answers, or of the panic that ended it.
async fn answer_of<T, E>(
    read: impl Future<Output = Result<T, E>> + Send + 'static,
) -> Result<String, String>
where
    T: std::fmt::Debug + Send + 'static,
    E: std::fmt::Debug + Send + 'static,
{
    match tokio::spawn(read).await {
        Ok(answer) => Ok(format!("{answer:?}")),
        Err(ended) => Err(ended.to_string()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_and_an_error_of_another_build_are_reasons_of_the_reads() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new().task::<SaysText>(),
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            let mut runs = Vec::new();
            for text in ["a text", "refuse"] {
                match rt.app().send(SaysText::call(text.to_owned())).await {
                    SendOutcome::Sent(sent) => runs.push(sent.run),
                    other => panic!("the send: {other:?}"),
                }
            }
            rt.run_until_idle(100).await.expect("the runtime is idle");
            let next_build = || {
                Client::create(
                    Definitions::new().task::<SaysNumber>(),
                    Config::new(Database::new(database.url())),
                )
                .expect("a client of the next build")
            };
            let of_next = |index: usize| SaysNumber::ref_of(runs[index].id().clone());
            let (client, run) = (next_build(), of_next(0));
            let output = answer_of(async move { client.wait(&run, Duration::ZERO).await }).await;
            let (client, run) = (next_build(), of_next(0));
            let input = answer_of(async move { client.input(&run).await }).await;
            let (client, run) = (next_build(), of_next(1));
            let error = answer_of(async move { client.wait(&run, Duration::ZERO).await }).await;
            for (read, answer, code) in [
                ("the wait for a value", output, "RunValueUnreadable"),
                ("the read of an input", input, "RunValueUnreadable"),
                ("the wait for an error", error, "RunErrorCodeUnknown"),
            ] {
                let text = answer.unwrap_or_else(|defect| panic!("{read} panicked: {defect}"));
                assert!(text.contains(code), "{read} gives no {code}: {text}");
            }
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime ends");
}
