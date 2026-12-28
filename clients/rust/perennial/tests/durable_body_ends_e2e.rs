//! End-to-end PostgreSQL tests (`TestRuntime`) of each way that a durable body can end: a value, a declared error, a
//! failed step, and each kind of panic. The async form and the blocking form of one body end the run the same way. A
//! body that handles the panic of a refused call does not end its run. A step whose deadline passed before its start is
//! not refused: it ends with the deadline.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::task::Poll;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use perennial::{
    AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, Definitions,
    DurableFunction, DurableFunctionSpec, Execution, PerennialDefect, PerennialError, RunDeadline,
    RunStop, StartBy, StartOutcome, StepError, Task, TaskSpec, TestRuntime, TestSettings,
    Timestamp, WorkflowContext, WorkflowRunState, blocking, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
enum Declined {
    #[perennial(code = "CARD_DECLINED")]
    CardDeclined { cents: u64 },
}

/// How a body ends.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
enum End {
    WideValue,
    DeclaredError,
    FailedStep,
    StepAfterItsDeadline,
    PanicWithAText,
    PanicWithAnOwnedText,
    PanicWithNoText,
    PanicWithADefect,
    PanicWithALongText,
}

const ENDS: [End; 9] = [
    End::WideValue,
    End::DeclaredError,
    End::FailedStep,
    End::StepAfterItsDeadline,
    End::PanicWithAText,
    End::PanicWithAnOwnedText,
    End::PanicWithNoText,
    End::PanicWithADefect,
    End::PanicWithALongText,
];

/// Integers that a float of 64 bits does not hold.
type Wide = (u64, i128, u128);

const WIDE: Wide = (u64::MAX - 1, i128::MIN + 1, u128::MAX - 1);

/// The ends that need no context.
fn end_with(end: End) -> Result<Wide, Declined> {
    match end {
        End::WideValue | End::FailedStep | End::StepAfterItsDeadline => Ok(WIDE),
        End::DeclaredError => Err(Declined::CardDeclined {
            cents: (1 << 53) + 1,
        }),
        End::PanicWithAText => panic!("the body broke"),
        End::PanicWithAnOwnedText => panic!("the body broke at {}", 7),
        End::PanicWithNoText => std::panic::panic_any(7_u32),
        End::PanicWithADefect => std::panic::panic_any(PerennialDefect {
            subject: "the shelf".to_owned(),
            cause: "it is empty".to_owned(),
        }),
        End::PanicWithALongText => panic!("{}", "long ".repeat(200_000)),
    }
}

struct Breaks;

#[perennial::task]
impl Task for Breaks {
    const NAME: &'static str = "ends_breaks";
    type Input = i64;
    type Output = i64;
    type Error = perennial::NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: perennial::Attempt,
        _input: i64,
    ) -> Result<i64, AttemptStop<perennial::NoError>> {
        panic!("the step broke")
    }
}

/// A deadline that passed before each start of a step.
fn long_ago() -> StartBy<Timestamp> {
    let time = Utc
        .with_ymd_and_hms(2020, 1, 1, 0, 0, 0)
        .single()
        .expect("one time");
    StartBy::FirstAttempt(time)
}

struct Ends;

#[perennial::workflow]
impl DurableFunction for Ends {
    const NAME: &'static str = "ends_async";
    const VERSION: u16 = 1;
    type Input = End;
    type Output = Wide;
    type Error = Declined;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, input: End) -> Result<Wide, RunStop<Declined>> {
        if input == End::FailedStep {
            match ctx.run_step(Breaks::step_call(1)).await {
                Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
                other => panic!("the step fails: {other:?}"),
            }
        }
        if input == End::StepAfterItsDeadline {
            match ctx
                .run_step(Breaks::step_call(1).start_by(long_ago()))
                .await
            {
                Err(StepError::NotCompleted(failure)) => {
                    let code = perennial::Reason::code(&failure.reason);
                    assert_eq!(code.text(), "DEADLINE_PASSED_BEFORE_ATTEMPT");
                    return Err(failure.into());
                }
                other => panic!("the deadline of the step passed: {other:?}"),
            }
        }
        Ok(end_with(input)?)
    }
}

struct BlockingEnds;

#[perennial::workflow]
impl BlockingDurableFunction for BlockingEnds {
    const NAME: &'static str = "ends_blocking";
    const VERSION: u16 = 1;
    type Input = End;
    type Output = Wide;
    type Error = Declined;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    fn run(ctx: blocking::WorkflowContext, input: End) -> Result<Wide, RunStop<Declined>> {
        if input == End::FailedStep {
            match ctx.run_step(Breaks::step_call(1)) {
                Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
                other => panic!("the step fails: {other:?}"),
            }
        }
        if input == End::StepAfterItsDeadline {
            match ctx.run_step(Breaks::step_call(1).start_by(long_ago())) {
                Err(StepError::NotCompleted(failure)) => {
                    let code = perennial::Reason::code(&failure.reason);
                    assert_eq!(code.text(), "DEADLINE_PASSED_BEFORE_ATTEMPT");
                    return Err(failure.into());
                }
                other => panic!("the deadline of the step passed: {other:?}"),
            }
        }
        Ok(end_with(input)?)
    }
}

/// The answer of `call`, or the payload of the panic that it raised.
async fn caught<F: Future>(call: F) -> Result<F::Output, Box<dyn Any + Send>> {
    let mut call = std::pin::pin!(call);
    std::future::poll_fn(move |context| {
        match std::panic::catch_unwind(AssertUnwindSafe(|| call.as_mut().poll(context))) {
            Ok(Poll::Ready(answer)) => Poll::Ready(Ok(answer)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    })
    .await
}

/// Makes a second call while the first one runs, and handles its refusal: the body goes on as if nothing happened.
/// Gives whether the second call was refused.
async fn handled_second_call(ctx: &WorkflowContext) -> bool {
    let (_now, second) = tokio::join!(ctx.now(), caught(ctx.new_id()));
    second.is_err()
}

/// A refused call that the body handles.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
enum RefusedCall {
    SecondCallAtTheSameTime,
    SleepOfZero,
}

/// Handles the panic of a refused call, and returns whether the call was refused.
struct HandlesARefusedCall;

#[perennial::workflow]
impl DurableFunction for HandlesARefusedCall {
    const NAME: &'static str = "ends_handles_a_refused_call";
    const VERSION: u16 = 1;
    type Input = RefusedCall;
    type Output = bool;
    type Error = perennial::NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .other_target(Breaks::definition())
    }

    async fn run(
        ctx: WorkflowContext,
        input: RefusedCall,
    ) -> Result<bool, RunStop<perennial::NoError>> {
        Ok(match input {
            RefusedCall::SecondCallAtTheSameTime => handled_second_call(&ctx).await,
            RefusedCall::SleepOfZero => caught(ctx.sleep(Duration::ZERO)).await.is_err(),
        })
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

/// The end of `run`: its quarantine reason and detail, or what `Client::wait` answers, with no time in it.
async fn text_of_end(
    runtime: &TestRuntime,
    run: &perennial::DurableRunRef<End, Wide, Declined>,
) -> String {
    let _steps = runtime.run_until_idle(100).await.expect("idle");
    match runtime.app().state(run).await.expect("a state").state {
        WorkflowRunState::Quarantined(quarantined) => format!(
            "{:?}: {}",
            quarantined.quarantine.reason, quarantined.quarantine.detail
        ),
        _ => match runtime.app().wait(run, Duration::from_secs(1)).await {
            Ok(perennial::WaitAnswer::Completed(value)) => format!("completed {value:?}"),
            Err(perennial::WaitError::Failed(error)) => format!("failed {error:?}"),
            Err(perennial::WaitError::NotCompleted(failure)) => {
                perennial::Reason::code(&failure.reason).text().to_owned()
            }
            other => panic!("the run has no end: {other:?}"),
        },
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_end_of_a_durable_body_ends_the_run_the_same_way_in_both_forms() {
    let database = TestDatabase::create().await;
    let answer: Result<Vec<(End, String, String)>, TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .task::<Breaks>()
            .durable_function::<Ends>()
            .blocking_durable_function::<BlockingEnds>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let mut found = Vec::new();
            for end in ENDS {
                let run = started(runtime.app().start(Ends::call(end)).await);
                let of_async = text_of_end(runtime, &run).await;
                let run = started(runtime.app().start(BlockingEnds::call(end)).await);
                let of_blocking = text_of_end(runtime, &run).await;
                found.push((end, of_async, of_blocking));
            }
            Ok(found)
        },
    )
    .await;
    for (end, of_async, of_blocking) in answer.expect("scope") {
        let shown: String = of_async.chars().take(200).collect();
        assert_eq!(of_async, of_blocking, "{end:?}");
        let expected = match end {
            End::WideValue => format!("completed {WIDE:?}"),
            End::DeclaredError => "failed CardDeclined { cents: 9007199254740993 }".to_owned(),
            End::FailedStep | End::StepAfterItsDeadline => "FAILED_OUTCOME_RETURNED".to_owned(),
            End::PanicWithAText => "the body broke".to_owned(),
            End::PanicWithAnOwnedText => "the body broke at 7".to_owned(),
            End::PanicWithNoText => "the panic payload is not text".to_owned(),
            End::PanicWithADefect => "PerennialDefect: the shelf: it is empty".to_owned(),
            End::PanicWithALongText => "long long".to_owned(),
        };
        assert!(of_async.contains(&expected), "{end:?}: {shown}");
        assert!(
            of_async.len() < 100_000,
            "{end:?}: the stored text of a panic is bounded, it has {} bytes",
            of_async.len()
        );
    }
}

/// The reason and the detail of the quarantine of a run whose body handles `refused` and returns a value.
async fn quarantine_after(refused: RefusedCall) -> String {
    let database = TestDatabase::create().await;
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .task::<Breaks>()
            .durable_function::<HandlesARefusedCall>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = started(
                runtime
                    .app()
                    .start(HandlesARefusedCall::call(refused))
                    .await,
            );
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            Ok(
                match runtime.app().state(&run).await.expect("a state").state {
                    WorkflowRunState::Quarantined(held) => {
                        format!("{:?}: {}", held.quarantine.reason, held.quarantine.detail)
                    }
                    _ => panic!("the run is not held"),
                },
            )
        },
    )
    .await;
    answer.expect("scope")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_handles_the_refusal_of_a_second_call_at_the_same_time_is_quarantined() {
    let held = quarantine_after(RefusedCall::SecondCallAtTheSameTime).await;
    assert!(held.starts_with("WorkflowCodeRaised: "), "{held}");
    assert!(held.contains("while another context call runs"), "{held}");
}

/// The answer of a sleep holds no refusal, so a refused sleep is a defect of the body. The quarantine names the call and
/// the code of the refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_handles_the_refusal_of_a_sleep_of_zero_is_quarantined() {
    let held = quarantine_after(RefusedCall::SleepOfZero).await;
    assert!(held.starts_with("WorkflowCodeRaised: "), "{held}");
    assert!(held.contains("ctx.sleep is refused: "), "{held}");
    assert!(held.contains("(DURATION_OUT_OF_RANGE)"), "{held}");
}
