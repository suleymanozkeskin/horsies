//! End-to-end PostgreSQL tests (`TestRuntime`) of the end of a wake-up whose body is a blocking `fn`: a context call
//! that has to wait unwinds the body, and what the body does during the unwind never ends the process. One test counts
//! the runtimes that the calls of such a body use.
//!
//! Each test makes its own database (`horsies_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use horsies::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, Definitions,
    Execution, FirstOf1, NoError, PublishedValue, QuarantineReason, RunDeadline, RunStop, Signal,
    SignalOutcome, SignalReceived, StartOutcome, Task, TaskSpec, TestRuntime, TestRuntimeReason,
    TestSettings, WaitAnswer, WorkflowRunState, blocking,
};
use horsies_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

const HOUR: Duration = Duration::from_secs(3_600);
const STAGE: PublishedValue<String> = PublishedValue::new("blocking_stage");
const RATE: PublishedValue<f64> = PublishedValue::new("blocking_rate");
const QUESTION: Signal<String, String> = Signal::new("blocking_question", 4);

/// Publishes the last stage when it goes out of scope.
struct LeavesTheStage<'a>(&'a blocking::WorkflowContext);

impl Drop for LeavesTheStage<'_> {
    fn drop(&mut self) {
        self.0.publish(STAGE, "left".to_owned());
    }
}

/// Sleeps while a value whose destructor calls the context is alive.
struct CallsInADestructor;

#[horsies::workflow]
impl BlockingDurableFunction for CallsInADestructor {
    const NAME: &'static str = "blocking_calls_in_a_destructor";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .publish(STAGE)
            .other_target(Sleeps::definition())
    }

    fn run(ctx: blocking::WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        ctx.publish(STAGE, "entered".to_owned());
        {
            let _stage = LeavesTheStage(&ctx);
            ctx.sleep(HOUR);
        }
        Ok(input)
    }
}

struct Sleeps;

#[horsies::workflow]
impl BlockingDurableFunction for Sleeps {
    const NAME: &'static str = "blocking_sleeps";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    fn run(ctx: blocking::WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        ctx.sleep(HOUR);
        Ok(input)
    }
}

/// A call that horsies refuses, and that gives the body no value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum RefusedCall {
    /// A second reply to one signal.
    SecondReply,
    /// A published value that JSON cannot hold.
    ValueWithNoText,
    /// A sleep for less than a microsecond.
    BoundThatIsTooSmall,
}

/// Makes its call when it goes out of scope.
struct CallsAtTheEnd<'a> {
    ctx: &'a blocking::WorkflowContext,
    received: &'a SignalReceived<String, String>,
    call: RefusedCall,
}

impl Drop for CallsAtTheEnd<'_> {
    fn drop(&mut self) {
        match self.call {
            RefusedCall::SecondReply => self.ctx.reply(self.received, "again".to_owned()),
            RefusedCall::ValueWithNoText => self.ctx.publish(RATE, f64::NAN),
            RefusedCall::BoundThatIsTooSmall => self.ctx.sleep(Duration::from_nanos(1)),
        }
    }
}

/// Replies to a signal, then panics while a value whose destructor makes a refused call is alive.
struct FailsWithARefusedCall;

#[horsies::workflow]
impl BlockingDurableFunction for FailsWithARefusedCall {
    const NAME: &'static str = "blocking_fails_with_a_refused_call";
    const VERSION: u16 = 1;
    type Input = RefusedCall;
    type Output = i64;
    type Error = NoError;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .publish(RATE)
            .signal(QUESTION)
            .other_target(Sleeps::definition())
    }

    fn run(ctx: blocking::WorkflowContext, input: RefusedCall) -> Result<i64, RunStop<NoError>> {
        match ctx.wait_first((QUESTION.arrival(),), HOUR) {
            FirstOf1::First(received) => {
                ctx.reply(&received, "yes".to_owned());
                let _calls_at_the_end = CallsAtTheEnd {
                    ctx: &ctx,
                    received: &received,
                    call: input,
                };
                panic!("the body fails after its reply");
            }
            FirstOf1::TimeReached(_) => Ok(0),
        }
    }
}

/// The id of the runtime that polls the calling code, as text.
fn runtime_here() -> String {
    tokio::runtime::Handle::current().id().to_string()
}

/// Gives the runtime that ran it.
struct NamesItsRuntime;

#[horsies::task]
impl Task for NamesItsRuntime {
    const NAME: &'static str = "blocking_names_its_runtime";
    type Input = ();
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok(runtime_here())
    }
}

/// Runs `input` inline steps, and gives the number of them that another runtime ran than the one of the body.
struct CountsStepsOfAnotherRuntime;

#[horsies::workflow]
impl BlockingDurableFunction for CountsStepsOfAnotherRuntime {
    const NAME: &'static str = "blocking_counts_steps_of_another_runtime";
    const VERSION: u16 = 1;
    type Input = u32;
    type Output = u32;
    type Error = NoError;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    fn run(ctx: blocking::WorkflowContext, input: u32) -> Result<u32, RunStop<NoError>> {
        let mut elsewhere = 0;
        for _step in 0..input {
            let ran_on = ctx.run_inline_step(NamesItsRuntime::inline_call(()))?;
            elsewhere += u32::from(ran_on != runtime_here());
        }
        Ok(elsewhere)
    }
}

fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: StartOutcome<R, N, M>,
) -> R {
    match outcome {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start did not start: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocking_body_that_sleeps_completes_after_its_replay() {
    let database = TestDatabase::create().await;
    let answer: Result<i64, TestRuntimeReason> = TestRuntime::run(
        Definitions::new().blocking_durable_function::<Sleeps>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(runtime.app().start(Sleeps::call(5)).await);
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            let _now = runtime.clock().advance(HOUR).await.expect("advance");
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            match runtime.app().wait(&run, Duration::from_secs(1)).await {
                Ok(WaitAnswer::Completed(value)) => Ok(value),
                other => panic!("the run did not complete: {other:?}"),
            }
        },
    )
    .await;
    assert_eq!(answer.expect("scope"), 5);
}

/// The calls of a blocking body run on the runtime of its wake-up. On a second runtime, each call and each statement
/// would pass between the threads of two runtimes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_step_of_a_blocking_body_runs_on_another_runtime() {
    let database = TestDatabase::create().await;
    let elsewhere: Result<u32, TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .task::<NamesItsRuntime>()
            .blocking_durable_function::<CountsStepsOfAnotherRuntime>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(
                runtime
                    .app()
                    .start(CountsStepsOfAnotherRuntime::call(3))
                    .await,
            );
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            match runtime.app().wait(&run, Duration::from_secs(1)).await {
                Ok(WaitAnswer::Completed(value)) => Ok(value),
                other => panic!("the run did not complete: {other:?}"),
            }
        },
    )
    .await;
    assert_eq!(
        elsewhere.expect("scope"),
        0,
        "steps of 3 that ran on a runtime other than the one of the wake-up"
    );
}

/// The call of the destructor is a call after the suspend, so the run is quarantined with the step of the suspend.
/// The process goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_destructor_that_calls_the_context_at_a_suspend_quarantines_the_run_and_not_the_process()
{
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .blocking_durable_function::<Sleeps>()
            .blocking_durable_function::<CallsInADestructor>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(runtime.app().start(CallsInADestructor::call(5)).await);
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            Ok(runtime
                .app()
                .state(&run)
                .await
                .expect("a state")
                .state
                .to_string())
        },
    )
    .await;
    assert_eq!(
        answer.expect("scope"),
        "QUARANTINED DURABLE_SUSPEND_SWALLOWED"
    );
}

/// A refused call of a method with no answer is a defect of the body. A destructor cannot raise it while the body
/// unwinds: Rust would end the process, so the first panic goes on. A call that the client refuses never reaches the
/// engine, and the panic is the cause of the quarantine. A call that the engine refuses is the cause itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_call_of_a_destructor_while_the_body_panics_holds_the_run_and_not_the_process() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .blocking_durable_function::<Sleeps>()
            .blocking_durable_function::<FailsWithARefusedCall>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let the_panic = "the body fails after its reply";
            for (call, cause) in [
                (RefusedCall::SecondReply, "(SIGNAL_ALREADY_REPLIED)"),
                (RefusedCall::ValueWithNoText, the_panic),
                (RefusedCall::BoundThatIsTooSmall, the_panic),
            ] {
                let run = started(app.start(FailsWithARefusedCall::call(call)).await);
                let _steps = runtime.run_until_idle(100).await.expect("idle");
                match app.signal(&run, QUESTION.with("ready?".to_owned())).await {
                    SignalOutcome::Signaled(_signaled) => {}
                    other => panic!("the signal is sent: {other:?}"),
                }
                let _steps = runtime.run_until_idle(100).await.expect("idle");
                match app.state(&run).await.expect("a state").state {
                    WorkflowRunState::Quarantined(held) => {
                        assert_eq!(
                            held.quarantine.reason,
                            QuarantineReason::WorkflowCodeRaised,
                            "{call:?}: {held:?}"
                        );
                        assert!(held.quarantine.detail.contains(cause), "{call:?}: {held:?}");
                    }
                    other => panic!("the run is quarantined after {call:?}: {other}"),
                }
            }
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}
