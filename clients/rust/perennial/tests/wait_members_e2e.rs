//! End-to-end PostgreSQL tests (`TestRuntime`) of the waits of a durable body: a wait for one member gives the answer of
//! the member or the time bound, a list of changes of other runs is a bounded wait, and each early signal of a wait has
//! its own place in the answer.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    AttemptStop, BoundedWaitAnswer, ChangeOf, Definitions, DurableFunction, DurableFunctionSpec,
    EndRequest, Execution, FirstOf3, NoError, RunDeadline, RunEndAnswer, RunStop, Signal, Task,
    TaskSpec, TestRuntime, TestSettings, Value, WorkflowContext, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;

const HOUR: Duration = Duration::from_secs(3_600);
const GO: Signal<i64, Infallible> = Signal::new("wait_members_go", 4);

struct Same;

#[perennial::task]
impl Task for Same {
    const NAME: &'static str = "wait_members_same";
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: perennial::Attempt, number: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(number)
    }
}

/// The text of the end of a run of [`Same`].
fn text_of_end<E: std::fmt::Debug>(
    end: Result<RunEndAnswer<perennial::TaskRunRef<i64, i64, NoError>>, E>,
) -> String {
    match end {
        Ok(RunEndAnswer::Ended(Ok(value))) => format!("ended:{value}"),
        other => format!("{other:?}"),
    }
}

/// Waits for a step, for the end of another run, for a signal, and for a signal that does not come.
struct OneOfEach;

#[perennial::workflow]
impl DurableFunction for OneOfEach {
    const NAME: &'static str = "wait_members_one";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = Vec<String>;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .signal(GO)
            .other_target(Same::definition())
    }

    async fn run(ctx: WorkflowContext, number: i64) -> Result<Vec<String>, RunStop<NoError>> {
        let mut answers = Vec::new();
        let step = ctx.start_step(Same::step_call(number)).await;
        answers.push(match ctx.wait(step, HOUR).await {
            BoundedWaitAnswer::Member(Ok(value)) => format!("step:{value}"),
            BoundedWaitAnswer::Member(Err(stopped)) => format!("{stopped:?}"),
            BoundedWaitAnswer::TimeReached(_) => "time".to_owned(),
        });
        let sent = ctx.send(Same::call(number + 1)).await.expect("the send");
        answers.push(match ctx.wait(ChangeOf::end(&sent.run), HOUR).await {
            BoundedWaitAnswer::Member(end) => text_of_end(end),
            BoundedWaitAnswer::TimeReached(_) => "time".to_owned(),
        });
        for _ in 0..2 {
            answers.push(match ctx.wait(GO.arrival(), HOUR).await {
                BoundedWaitAnswer::Member(signal) => format!("signal:{}", signal.payload),
                BoundedWaitAnswer::TimeReached(_) => "time".to_owned(),
            });
        }
        Ok(answers)
    }
}

/// Waits for the ends of two runs as one list, and then for the end of a run that sleeps, with two early signals.
struct ManyChanges;

#[perennial::workflow]
impl DurableFunction for ManyChanges {
    const NAME: &'static str = "wait_members_many";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = Vec<String>;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .signal(GO)
            .other_target(Same::definition())
            .other_target(Sleeps::definition())
    }

    async fn run(ctx: WorkflowContext, number: i64) -> Result<Vec<String>, RunStop<NoError>> {
        let mut answers = Vec::new();
        let mut ends = Vec::new();
        for each in [number, number + 1] {
            let sent = ctx.send(Same::call(each)).await.expect("the send");
            ends.push(ChangeOf::end(&sent.run));
        }
        match ctx.wait_all_list_until(ends, HOUR).await {
            BoundedWaitAnswer::Member(all) => answers.extend(all.into_iter().map(text_of_end)),
            BoundedWaitAnswer::TimeReached(_) => answers.push("time".to_owned()),
        }
        let asleep = ctx.start(Sleeps::call(())).await.expect("the start");
        let early = (EndRequest::arrival(), GO.arrival());
        answers.push(
            match ctx
                .wait_all_or_signal((ChangeOf::end(&asleep.run),), early, HOUR)
                .await
            {
                FirstOf3::First(_) => "the end".to_owned(),
                FirstOf3::Second(_) => "the end request".to_owned(),
                FirstOf3::Third(signal) => format!("signal:{}", signal.payload),
                FirstOf3::TimeReached(_) => "time".to_owned(),
            },
        );
        Ok(answers)
    }
}

struct Sleeps;

#[perennial::workflow]
impl DurableFunction for Sleeps {
    const NAME: &'static str = "wait_members_sleeps";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = ();
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        ctx.sleep(24 * HOUR).await;
        Ok(())
    }
}

/// Starts `call`, sends it `GO` with 7, passes two hours, and gives the text of its outcome.
async fn answers_of<T: Value + std::fmt::Debug>(
    call: perennial::DurableFunctionCall<i64, T, NoError>,
) -> String {
    let database = TestDatabase::create().await;
    let end: Result<String, TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .task::<Same>()
            .durable_function::<OneOfEach>()
            .durable_function::<ManyChanges>()
            .durable_function::<Sleeps>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = match runtime.app().start(call).await {
                perennial::StartOutcome::Started(started) => started.run,
                other => panic!("the start did not start: {other:?}"),
            };
            let sent = runtime.app().signal(&run, GO.with(7)).await;
            assert!(
                matches!(sent, perennial::SignalOutcome::Signaled(_)),
                "{sent:?}"
            );
            let _steps = runtime.run_until_idle(1_000).await.expect("idle");
            let _now = runtime.clock().advance(2 * HOUR).await.expect("advance");
            let _steps = runtime.run_until_idle(1_000).await.expect("idle");
            Ok(format!(
                "{:?}",
                runtime.app().wait(&run, Duration::from_secs(5)).await
            ))
        },
    )
    .await;
    end.expect("the scope of the runtime")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_for_one_member_gives_the_answer_of_the_member_or_the_time() {
    let end = answers_of(OneOfEach::call(4)).await;
    assert!(
        end.contains(r#"["step:4", "ended:5", "signal:7", "time"]"#),
        "{end}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_of_changes_is_a_bounded_wait_and_an_early_signal_has_its_place() {
    let end = answers_of(ManyChanges::call(4)).await;
    assert!(
        end.contains(r#"["ended:4", "ended:5", "signal:7"]"#),
        "{end}"
    );
}
