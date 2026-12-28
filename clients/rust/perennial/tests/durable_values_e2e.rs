//! End-to-end PostgreSQL tests (`TestRuntime`) of the values of a durable function and of a task attempt: a value that
//! JSON cannot hold is refused where it is written, a recorded value that no longer reads as its type is an unreadable
//! record, a published value that does not read as its type is a reason, and a `null` value reads back as the value
//! that it is.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::collections::HashMap;
use std::convert::Infallible;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use perennial::{
    AllOf, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BoundedWaitAnswer,
    ChangeOf, Definitions, DurableFunction, DurableFunctionSpec, EndHook, Execution, Graph,
    GraphBuilder, GraphEnd, GraphSpec, NoError, NodeOutcome, NodeOutcomeValue, PerennialError,
    PublishedValue, RunDeadline, RunEndHookInput, RunStop, Signal, StartOutcome, StepError, Task,
    TaskSpec, TestRuntime, TestSettings, WaitAnswer, WorkflowContext, WorkflowRunState, blocking,
    sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

const HOUR: Duration = Duration::from_secs(3_600);
const RATE: PublishedValue<f64> = PublishedValue::new("values_rate");
const DRIFTING: PublishedValue<Drifting> = PublishedValue::new("values_drifting");
const TOTAL: PublishedValue<i64> = PublishedValue::new("values_total");
/// The published value `TOTAL` with the type that another version of the code gives it.
const TOTAL_AS_TEXT: PublishedValue<String> = PublishedValue::new("values_total");

/// Set by the test that changes the type `Drifting`: from then on no stored value reads as it.
static TYPE_CHANGED: AtomicBool = AtomicBool::new(false);

/// A value whose type changes while a run is open, as a deployment changes it.
#[derive(Debug, Clone, PartialEq, Serialize)]
struct Drifting(i64);

impl<'de> Deserialize<'de> for Drifting {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = i64::deserialize(deserializer)?;
        match TYPE_CHANGED.load(Ordering::SeqCst) {
            true => Err(serde::de::Error::custom("the type changed")),
            false => Ok(Drifting(value)),
        }
    }
}

/// A task whose output is the ratio of its two inputs.
struct Ratio;

#[perennial::task]
impl Task for Ratio {
    const NAME: &'static str = "values_ratio";
    type Input = (i64, i64);
    type Output = Option<f64>;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: perennial::Attempt,
        input: (i64, i64),
    ) -> Result<Option<f64>, AttemptStop<NoError>> {
        Ok(Some(input.0 as f64 / input.1 as f64))
    }
}

/// A task whose input is a float: a value that is no finite number does not encode.
struct Half;

#[perennial::task]
impl Task for Half {
    const NAME: &'static str = "values_half";
    type Input = f64;
    type Output = f64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: perennial::Attempt, input: f64) -> Result<f64, AttemptStop<NoError>> {
        Ok(input / 2.0)
    }
}

/// A task whose attempt publishes a number and reads it back as a text. Its output is the answer of the read.
struct ReadsItsOwnValue;

#[perennial::task]
impl Task for ReadsItsOwnValue {
    const NAME: &'static str = "values_reads_its_own";
    type Input = i64;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).publish(TOTAL)
    }

    async fn run(attempt: perennial::Attempt, input: i64) -> Result<String, AttemptStop<NoError>> {
        attempt.publish(TOTAL, input).await;
        Ok(format!("{:?}", attempt.read_published(TOTAL_AS_TEXT).await))
    }
}

/// The declared error of the code that ran.
#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
enum OutOfStock {
    #[perennial(code = "OUT_OF_STOCK")]
    OutOfStock { item: String },
}

/// The declared error of the next version of the code: it has no `OUT_OF_STOCK` any more.
#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
enum NotDelivered {
    #[perennial(code = "NOT_DELIVERED")]
    NotDelivered { item: String },
}

struct Packs;

#[perennial::task]
impl Task for Packs {
    const NAME: &'static str = "values_packs";
    type Input = String;
    type Output = i64;
    type Error = OutOfStock;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: perennial::Attempt,
        input: String,
    ) -> Result<i64, AttemptStop<OutOfStock>> {
        Err(OutOfStock::OutOfStock { item: input }.into())
    }
}

/// Fails with a declared error whose text has the length that its input names.
struct FailsWithALongError;

#[perennial::task]
impl Task for FailsWithALongError {
    const NAME: &'static str = "values_fails_with_a_long_error";
    type Input = usize;
    type Output = i64;
    type Error = OutOfStock;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: perennial::Attempt,
        input: usize,
    ) -> Result<i64, AttemptStop<OutOfStock>> {
        Err(OutOfStock::OutOfStock {
            item: "x".repeat(input),
        }
        .into())
    }
}

/// What the body of `EndsWithALongValue` returns: a text or a declared error with a text, of so many bytes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
enum LongEnd {
    Output(usize),
    Error(usize),
}

/// A durable function that ends with a value of the length that its input names.
struct EndsWithALongValue;

#[perennial::workflow]
impl DurableFunction for EndsWithALongValue {
    const NAME: &'static str = "values_ends_with_a_long_value";
    const VERSION: u16 = 1;
    type Input = LongEnd;
    type Output = String;
    type Error = OutOfStock;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::After(HOUR))
    }

    async fn run(_ctx: WorkflowContext, input: LongEnd) -> Result<String, RunStop<OutOfStock>> {
        match input {
            LongEnd::Output(bytes) => Ok("x".repeat(bytes)),
            LongEnd::Error(bytes) => Err(OutOfStock::OutOfStock {
                item: "x".repeat(bytes),
            }
            .into()),
        }
    }
}

/// The task `Packs` in the next version of the code. No worker runs it here: only its run ref is used.
struct PacksOfTheNextVersion;

#[perennial::task]
impl Task for PacksOfTheNextVersion {
    const NAME: &'static str = "values_packs";
    type Input = String;
    type Output = i64;
    type Error = NotDelivered;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: perennial::Attempt,
        input: String,
    ) -> Result<i64, AttemptStop<NotDelivered>> {
        Err(NotDelivered::NotDelivered { item: input }.into())
    }
}

/// What a run of `Writes` does with a value that JSON cannot hold.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
enum Writing {
    StepOutput,
    Publish,
    Record,
    Return,
    MapKeyOfAnotherKind,
    /// Another task makes the call. The body returns a value when that task panicked.
    StepInputInAnotherTask,
    /// As `StepInputInAnotherTask`, for a published value.
    PublishInAnotherTask,
}

struct Writes;

#[perennial::workflow]
impl DurableFunction for Writes {
    const NAME: &'static str = "values_writes";
    const VERSION: u16 = 1;
    type Input = Writing;
    type Output = Result<String, Option<f64>>;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline).publish(RATE)
    }

    async fn run(ctx: WorkflowContext, input: Writing) -> Result<Self::Output, RunStop<NoError>> {
        match input {
            Writing::StepOutput => match ctx.run_step(Ratio::step_call((0, 0))).await {
                Ok(value) => Ok(Ok(format!("completed {value:?}"))),
                Err(StepError::NotCompleted(failure)) => {
                    Ok(Ok(perennial::Reason::code(&failure.reason)
                        .text()
                        .to_owned()))
                }
            },
            Writing::Publish => {
                ctx.publish(RATE, f64::NAN).await;
                Ok(Ok("published".to_owned()))
            }
            Writing::Record => {
                let value = ctx.record(|| f64::INFINITY).await;
                Ok(Ok(format!("recorded {value:?}")))
            }
            Writing::Return => Ok(Err(Some(f64::NAN))),
            Writing::MapKeyOfAnotherKind => {
                let value = ctx
                    .record(|| HashMap::from([((1_i64, 2_i64), 3_i64)]))
                    .await;
                Ok(Ok(format!("recorded {value:?}")))
            }
            Writing::StepInputInAnotherTask => {
                let half =
                    in_another_task(async move { ctx.run_step(Half::step_call(f64::NAN)).await });
                Ok(Ok(format!("the step gave {:?}", half.await.is_some())))
            }
            Writing::PublishInAnotherTask => {
                let publish = in_another_task(async move { ctx.publish(RATE, f64::NAN).await });
                Ok(Ok(format!("published {:?}", publish.await.is_some())))
            }
        }
    }
}

/// Publishes, then waits for an hour.
struct Publisher;

#[perennial::workflow]
impl DurableFunction for Publisher {
    const NAME: &'static str = "values_publisher";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = Drifting;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline).publish(DRIFTING)
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<Drifting, RunStop<NoError>> {
        ctx.publish(DRIFTING, Drifting(input)).await;
        Ok(Drifting(input))
    }
}

/// What a body gives in the place of a value whose panic it took.
const FALLBACK: i64 = -7;

/// How a run of `Reads` gets the value whose type changes before its replay.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
enum Reading {
    Recorded,
    /// Another task makes the call. The body returns the fallback when that task panicked.
    RecordedInAnotherTask,
    PublishedOfRun(String),
    /// Another task makes the call. The body goes on to its next call with the fallback when that task panicked.
    PublishedOfRunInAnotherTask(String),
    WaitForPublished(String),
    WaitForEnd(String),
}

/// What `call` gives in another task; `None` when that task panicked.
async fn in_another_task<T: Send + 'static>(
    call: impl Future<Output = T> + Send + 'static,
) -> Option<T> {
    tokio::task::spawn(call).await.ok()
}

/// What `call` gives; `None` when it panicked.
fn unless_it_panics<T>(call: impl FnOnce() -> T) -> Option<T> {
    catch_unwind(AssertUnwindSafe(call)).ok()
}

/// The published value of a run of `Publisher`.
async fn published_of(ctx: &WorkflowContext, id: &str) -> Result<i64, RunStop<NoError>> {
    let run = Publisher::ref_of(id.parse().expect("a workflow run id"));
    match ctx.published(&run, DRIFTING).await? {
        perennial::PublishedReadAnswer::Published(value) => Ok(value.0),
        perennial::PublishedReadAnswer::NotPublishedYet => Ok(-1),
    }
}

struct Reads;

#[perennial::workflow]
impl DurableFunction for Reads {
    const NAME: &'static str = "values_reads";
    const VERSION: u16 = 1;
    type Input = Reading;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .other_target(Publisher::definition())
    }

    async fn run(ctx: WorkflowContext, input: Reading) -> Result<i64, RunStop<NoError>> {
        let ctx = Arc::new(ctx);
        let value = match input {
            Reading::Recorded => ctx.record(|| Drifting(1)).await?.0,
            Reading::RecordedInAnotherTask => {
                let other = Arc::clone(&ctx);
                match in_another_task(async move { other.record(|| Drifting(1)).await }).await {
                    Some(value) => value?.0,
                    None => return Ok(FALLBACK),
                }
            }
            Reading::PublishedOfRun(id) => published_of(&ctx, &id).await?,
            Reading::PublishedOfRunInAnotherTask(id) => {
                let other = Arc::clone(&ctx);
                match in_another_task(async move { published_of(&other, &id).await }).await {
                    Some(value) => value?,
                    None => FALLBACK,
                }
            }
            Reading::WaitForPublished(id) => {
                let run = Publisher::ref_of(id.parse().expect("a workflow run id"));
                match ctx.wait(ChangeOf::published(&run, DRIFTING), HOUR).await {
                    BoundedWaitAnswer::Member(seen) => seen?.value.0,
                    BoundedWaitAnswer::TimeReached(_) => -1,
                }
            }
            Reading::WaitForEnd(id) => {
                let run = Publisher::ref_of(id.parse().expect("a workflow run id"));
                match ctx.wait(ChangeOf::end(&run), HOUR).await {
                    BoundedWaitAnswer::Member(Ok(perennial::RunEndAnswer::Ended(Ok(value)))) => {
                        value.0
                    }
                    _ => -1,
                }
            }
        };
        ctx.sleep(HOUR).await;
        Ok(value)
    }
}

/// Records the value in a blocking body, and returns the fallback when the call panicked.
struct ReadsInABlockingBody;

#[perennial::workflow]
impl BlockingDurableFunction for ReadsInABlockingBody {
    const NAME: &'static str = "values_reads_in_a_blocking_body";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    fn run(ctx: blocking::WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        let value = match unless_it_panics(|| ctx.record(|| Drifting(input))) {
            Some(value) => value?.0,
            None => return Ok(FALLBACK),
        };
        ctx.sleep(HOUR);
        Ok(value)
    }
}

/// A task with no value: its output is `()`, which JSON writes as `null`.
struct Notes;

#[perennial::task]
impl Task for Notes {
    const NAME: &'static str = "values_notes";
    type Input = i64;
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: perennial::Attempt, _input: i64) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

/// The outcomes of the nodes before it: a task with no value, a sleep and a join.
#[derive(Debug, Serialize, Deserialize)]
struct Collected {
    noted: NodeOutcomeValue<(), NoError>,
    slept: NodeOutcomeValue<(), NoError>,
    joined: NodeOutcomeValue<(), NoError>,
}

struct Collects;

#[perennial::task]
impl Task for Collects {
    const NAME: &'static str = "values_collects";
    type Input = Collected;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: perennial::Attempt,
        input: Collected,
    ) -> Result<String, AttemptStop<NoError>> {
        let name = |outcome: NodeOutcome<(), NoError>| match outcome {
            NodeOutcome::Completed(()) => "completed",
            NodeOutcome::Failed(never) => match never {},
            NodeOutcome::NotCompleted(_) => "not completed",
            NodeOutcome::NodeNotEnded(_) => "not ended",
        };
        Ok([input.noted, input.slept, input.joined]
            .map(|outcome| name(outcome.into_inner()))
            .join(", "))
    }
}

struct CollectsOutcomes;

#[perennial::workflow]
impl Graph for CollectsOutcomes {
    const NAME: &'static str = "values_collects_outcomes";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = String;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, 1)
    }

    fn build(g: &mut GraphBuilder, input: i64) -> GraphEnd<String> {
        let noted = g.task("noted", Notes::node_call(input));
        let slept = g.sleep("slept", Duration::from_secs(60));
        let joined = g.join("joined", AllOf::new().ended(&noted).ended(&slept));
        let collected = g.task_after(
            "collected",
            Collects::node_call(Collected {
                noted: noted.outcome(),
                slept: slept.outcome(),
                joined: joined.outcome(),
            }),
            AllOf::new().ended(&noted).ended(&slept).ended(&joined),
        );
        g.end(&collected, AllOf::new().completed(&collected))
    }
}

const RELEASE: Signal<String, Infallible> = Signal::new("values_release", 5);

/// The outcome of a signal wait node.
#[derive(Debug, Serialize, Deserialize)]
struct Released {
    release: NodeOutcomeValue<String, NoError>,
}

/// Says who released the order, or the code of the wait that no signal ended.
struct Decides;

#[perennial::task]
impl Task for Decides {
    const NAME: &'static str = "values_decides";
    type Input = Released;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: perennial::Attempt,
        input: Released,
    ) -> Result<String, AttemptStop<NoError>> {
        Ok(match input.release.into_inner() {
            NodeOutcome::Completed(name) => format!("released by {name}"),
            NodeOutcome::Failed(never) => match never {},
            NodeOutcome::NotCompleted(failure) => {
                perennial::Reason::code(&failure.reason).text().to_owned()
            }
            NodeOutcome::NodeNotEnded(_) => "not ended".to_owned(),
        })
    }
}

/// Waits a minute for a release, then decides with the outcome of the wait.
struct WaitsForARelease;

#[perennial::workflow]
impl Graph for WaitsForARelease {
    const NAME: &'static str = "values_waits_for_a_release";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = String;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, 1).signal(RELEASE)
    }

    fn build(g: &mut GraphBuilder, _input: i64) -> GraphEnd<String> {
        let release = g.signal_wait("release", RELEASE.arrival(), Duration::from_secs(60));
        let decided = g.task_after(
            "decided",
            Decides::node_call(Released {
                release: release.outcome(),
            }),
            AllOf::new().ended(&release),
        );
        g.end(&decided, AllOf::new().completed(&decided))
    }
}

/// The end hook of a workflow with no value: it gives the end that it read.
struct SeesTheEnd;

#[perennial::task]
impl Task for SeesTheEnd {
    const NAME: &'static str = "values_sees_the_end";
    type Input = RunEndHookInput<i64, (), NoError>;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: perennial::Attempt,
        input: Self::Input,
    ) -> Result<String, AttemptStop<NoError>> {
        Ok(format!("{:?} {:?}", input.end_kind(), input.end.is_ok()))
    }
}

struct NoValue;

#[perennial::workflow]
impl DurableFunction for NoValue {
    const NAME: &'static str = "values_no_value";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = ();
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .end_hook(EndHook::task(SeesTheEnd::definition(), None))
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<(), RunStop<NoError>> {
        let () = ctx.run_step(Notes::step_call(input)).await?;
        Ok(())
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Ratio>()
        .task::<Half>()
        .task::<ReadsItsOwnValue>()
        .task::<Packs>()
        .task::<FailsWithALongError>()
        .task::<Notes>()
        .task::<Collects>()
        .task::<Decides>()
        .task::<SeesTheEnd>()
        .durable_function::<Writes>()
        .durable_function::<EndsWithALongValue>()
        .durable_function::<Publisher>()
        .durable_function::<Reads>()
        .blocking_durable_function::<ReadsInABlockingBody>()
        .durable_function::<NoValue>()
        .graph::<CollectsOutcomes>()
        .graph::<WaitsForARelease>()
}

fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: StartOutcome<R, N, M>,
) -> R {
    match outcome {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start did not start: {other:?}"),
    }
}

async fn idle(runtime: &TestRuntime) {
    let _steps = runtime.run_until_idle(300).await.expect("idle");
}

/// The end of a run of `Writes`: its value, or the reason and the detail of its quarantine.
async fn written(runtime: &TestRuntime, writing: Writing) -> String {
    let run = started(runtime.app().start(Writes::call(writing)).await);
    idle(runtime).await;
    match runtime.app().state(&run).await.expect("a state").state {
        WorkflowRunState::Quarantined(quarantined) => format!(
            "{:?}: {}",
            quarantined.quarantine.reason, quarantined.quarantine.detail
        ),
        _ => format!(
            "{:?}",
            runtime.app().wait(&run, Duration::from_secs(1)).await
        ),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_that_json_cannot_hold_is_refused_where_a_run_writes_it() {
    let database = TestDatabase::create().await;
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let mut found = Vec::new();
            for writing in [
                Writing::StepOutput,
                Writing::Publish,
                Writing::Record,
                Writing::Return,
                Writing::MapKeyOfAnotherKind,
                Writing::StepInputInAnotherTask,
                Writing::PublishInAnotherTask,
            ] {
                found.push((writing, written(runtime, writing).await));
            }
            let text = format!("{found:#?}");
            assert!(
                found[0].1.contains("RETURN_VALUE_NOT_STORABLE"),
                "the step ends as a value that does not encode: {text}"
            );
            for (writing, end) in &found[1..] {
                let (reason, cause) = match writing {
                    Writing::MapKeyOfAnotherKind => ("WorkflowCodeRaised", "key"),
                    Writing::Return => ("ReturnValueNotStorable", "finite"),
                    _ => ("WorkflowCodeRaised", "finite"),
                };
                assert!(
                    end.starts_with(reason) && end.contains(cause),
                    "{writing:?} quarantines the run with {reason}: {text}"
                );
            }
            Ok(())
        },
    )
    .await;
    answer.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_that_no_longer_reads_as_its_type_is_an_unreadable_record_in_a_body_and_a_reason_in_a_client()
 {
    let database = TestDatabase::create().await;
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let publisher = started(runtime.app().start(Publisher::call(4)).await);
            idle(runtime).await;
            let id = publisher.id().to_string();
            let mut readers = Vec::new();
            for reading in [
                Reading::Recorded,
                Reading::RecordedInAnotherTask,
                Reading::PublishedOfRun(id.clone()),
                Reading::PublishedOfRunInAnotherTask(id.clone()),
                Reading::WaitForPublished(id.clone()),
                Reading::WaitForEnd(id.clone()),
            ] {
                let run = started(runtime.app().start(Reads::call(reading.clone())).await);
                readers.push((reading, run));
            }
            let blocking = started(runtime.app().start(ReadsInABlockingBody::call(1)).await);
            idle(runtime).await;
            for (reading, run) in &readers {
                let state = runtime.app().state(run).await.expect("a state").state;
                assert_eq!(state.to_string(), "OPEN ACTIVE", "{reading:?}: {state:?}");
            }
            let state = runtime.app().state(&blocking).await.expect("a state").state;
            assert_eq!(
                state.to_string(),
                "OPEN ACTIVE",
                "a blocking body: {state:?}"
            );

            TYPE_CHANGED.store(true, Ordering::SeqCst);
            let _now = runtime.clock().advance(HOUR).await.expect("advance");
            idle(runtime).await;
            let state = runtime.app().state(&blocking).await.expect("a state").state;
            let mut found = vec![format!("a blocking body: {state}")];
            for (reading, run) in &readers {
                let state = runtime.app().state(run).await.expect("a state").state;
                found.push(format!("{reading:?}: {state}"));
            }
            let read_by_the_client = [
                format!(
                    "{:?}",
                    runtime
                        .app()
                        .wait(&publisher, Duration::from_secs(1))
                        .await
                        .map(|_| "a value")
                ),
                format!(
                    "{:?}",
                    runtime
                        .app()
                        .published(&publisher, DRIFTING)
                        .await
                        .map(|_| "a value")
                ),
                format!(
                    "{:?}",
                    runtime
                        .app()
                        .wait_published(&publisher, DRIFTING, Duration::from_secs(1))
                        .await
                        .map(|_| "a value")
                ),
            ];
            TYPE_CHANGED.store(false, Ordering::SeqCst);
            for answer in &read_by_the_client {
                assert!(
                    answer.contains("DeployError") && answer.contains("RunValueUnreadable"),
                    "a read of the client gives the reason of the value: {read_by_the_client:#?}"
                );
            }
            for line in &found {
                assert!(
                    line.ends_with("QUARANTINED RECORD_UNREADABLE"),
                    "{found:#?}"
                );
            }
            Ok(())
        },
    )
    .await;
    answer.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_error_whose_code_the_error_type_does_not_name_is_an_unknown_error_code() {
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = match runtime.app().send(Packs::call("a book".to_owned())).await {
                perennial::SendOutcome::Sent(sent) => sent.run,
                other => panic!("send: {other:?}"),
            };
            idle(runtime).await;
            let next = PacksOfTheNextVersion::ref_of(run.id().clone());
            Ok(format!(
                "{:?}",
                runtime.app().wait(&next, Duration::from_secs(1)).await
            ))
        },
    )
    .await;
    let read = answer.expect("scope");
    assert!(
        read.contains("RunErrorCodeUnknown") && read.contains("OUT_OF_STOCK"),
        "the reason names the stored code: {read}"
    );
}

/// Data of a declared error over the stored value limit (8 MiB) ends the run with a built-in code, and the detail names the
/// error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_error_whose_data_was_over_the_stored_limit_is_a_reason_of_the_wait() {
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let call = FailsWithALongError::call(9 << 20);
            let run = match runtime.app().send(call).await {
                perennial::SendOutcome::Sent(sent) => sent.run,
                other => panic!("send: {other:?}"),
            };
            idle(runtime).await;
            let read = runtime.app().wait(&run, Duration::from_secs(1)).await;
            Ok(format!("{read:?}").chars().take(400).collect())
        },
    )
    .await;
    let read = answer.expect("scope");
    assert!(
        read.contains("ResultTooLarge") && read.contains("OUT_OF_STOCK"),
        "the reason names the limit and the error: {read}"
    );
}

/// The start of the text of the end of a durable run whose body returned `end`.
async fn end_of_a_long_value(runtime: &TestRuntime, end: LongEnd) -> String {
    let run = started(runtime.app().start(EndsWithALongValue::call(end)).await);
    idle(runtime).await;
    let read = runtime.app().wait(&run, Duration::from_secs(1)).await;
    format!("{read:?}").chars().take(400).collect()
}

/// A durable body whose output or error data is over the stored value limit (8 MiB) ends its run with a built-in code,
/// and the detail names the error whose data was left out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_body_whose_value_was_over_the_stored_limit_ends_result_too_large() {
    let database = TestDatabase::create().await;
    let answer: Result<(String, String), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let output = end_of_a_long_value(runtime, LongEnd::Output(9 << 20)).await;
            let error = end_of_a_long_value(runtime, LongEnd::Error(9 << 20)).await;
            Ok((output, error))
        },
    )
    .await;
    let (output, error) = answer.expect("scope");
    assert!(output.contains("ResultTooLarge"), "{output}");
    assert!(
        error.contains("ResultTooLarge") && error.contains("OUT_OF_STOCK"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_published_value_that_does_not_read_as_its_type_is_a_reason_in_an_attempt() {
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = match runtime.app().send(ReadsItsOwnValue::call(7)).await {
                perennial::SendOutcome::Sent(sent) => sent.run,
                other => panic!("send: {other:?}"),
            };
            idle(runtime).await;
            Ok(format!(
                "{:?}",
                runtime.app().wait(&run, Duration::from_secs(1)).await
            ))
        },
    )
    .await;
    let read = answer.expect("scope");
    assert!(
        read.starts_with("Ok(Completed(") && read.contains("RunValueUnreadable"),
        "{read}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graph_node_reads_the_completed_outcome_of_a_node_with_no_value() {
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(runtime.app().start(CollectsOutcomes::call(1)).await);
            idle(runtime).await;
            let _now = runtime.clock().advance(HOUR).await.expect("advance");
            idle(runtime).await;
            Ok(format!(
                "{:?}",
                runtime.app().wait(&run, Duration::from_secs(1)).await
            ))
        },
    )
    .await;
    assert_eq!(
        answer.expect("scope"),
        "Ok(Completed(\"completed, completed, completed\"))"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graph_node_reads_the_outcome_of_a_signal_wait_that_timed_out() {
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(runtime.app().start(WaitsForARelease::call(1)).await);
            idle(runtime).await;
            let _now = runtime
                .clock()
                .advance(Duration::from_secs(60))
                .await
                .expect("advance");
            idle(runtime).await;
            Ok(format!(
                "{:?}",
                runtime.app().wait(&run, Duration::from_secs(1)).await
            ))
        },
    )
    .await;
    assert_eq!(
        answer.expect("scope"),
        "Ok(Completed(\"SIGNAL_WAIT_TIMED_OUT\"))"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_read_with_a_definition_that_cannot_end_like_the_step_is_refused() {
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(runtime.app().start(WaitsForARelease::call(1)).await);
            idle(runtime).await;
            let _now = runtime
                .clock()
                .advance(Duration::from_secs(60))
                .await
                .expect("advance");
            idle(runtime).await;
            let read = runtime
                .app()
                .step(&run, "release", WaitsForARelease::definition())
                .await;
            Ok(match read {
                Ok(state) => format!("{:?}", state.outcome),
                Err(reason) => perennial::Reason::code(&reason).text().to_owned(),
            })
        },
    )
    .await;
    assert_eq!(answer.expect("scope"), "STEP_OF_ANOTHER_DEFINITION");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_and_a_node_read_the_payload_that_a_signal_wait_took() {
    let database = TestDatabase::create().await;
    let answer: Result<(String, String), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(runtime.app().start(WaitsForARelease::call(1)).await);
            idle(runtime).await;
            match runtime
                .app()
                .signal(&run, RELEASE.with("ana".to_owned()))
                .await
            {
                perennial::SignalOutcome::Signaled(_) => {}
                other => panic!("the signal: {other:?}"),
            }
            idle(runtime).await;
            let of_the_client = runtime
                .app()
                .step(&run, "release", RELEASE)
                .await
                .expect("the step of the wait")
                .outcome;
            let of_the_node = runtime.app().wait(&run, Duration::from_secs(1)).await;
            Ok((format!("{of_the_client:?}"), format!("{of_the_node:?}")))
        },
    )
    .await;
    assert_eq!(
        answer.expect("scope"),
        (
            "Some(Ok(\"ana\"))".to_owned(),
            "Ok(Completed(\"released by ana\"))".to_owned()
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_end_hook_of_a_run_with_no_value_reads_that_the_run_completed() {
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(runtime.app().start(NoValue::call(1)).await);
            idle(runtime).await;
            let hook = match runtime.app().end_hooks(&run).await.expect("the hooks") {
                perennial::EndHooksReadAnswer::Found(runs) => match runs.as_slice() {
                    [perennial::RunId::Task(id)] => SeesTheEnd::ref_of(id.clone()),
                    other => panic!("one hook run: {other:?}"),
                },
                perennial::EndHooksReadAnswer::SubjectNotEnded => panic!("the run has not ended"),
            };
            match runtime.app().wait(&hook, Duration::from_secs(1)).await {
                Ok(WaitAnswer::Completed(text)) => Ok(text),
                other => panic!("the hook did not complete: {other:?}"),
            }
        },
    )
    .await;
    assert_eq!(answer.expect("scope"), "Completed true");
}
