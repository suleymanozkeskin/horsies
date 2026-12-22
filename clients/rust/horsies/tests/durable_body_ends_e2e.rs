//! End-to-end PostgreSQL tests (`TestRuntime`) of each way that a durable body can end: a value, a declared error, a
//! failed step, and each kind of panic. The async form and the blocking form of one body end the run the same way.
//!
//! Each test makes its own database (`horsies_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use horsies::{
    AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, Definitions,
    DurableFunction, DurableFunctionSpec, Execution, HorsiesDefect, HorsiesError, RunDeadline,
    RunStop, StartOutcome, StepError, Task, TaskSpec, TestRuntime, TestRuntimeReason, TestSettings,
    WorkflowContext, WorkflowRunStatus, blocking,
};
use horsies_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, HorsiesError, Serialize, Deserialize)]
enum Declined {
    #[horsies(code = "CARD_DECLINED")]
    CardDeclined { cents: u64 },
}

/// How a body ends.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
enum End {
    WideValue,
    DeclaredError,
    FailedStep,
    PanicWithAText,
    PanicWithAnOwnedText,
    PanicWithNoText,
    PanicWithADefect,
    PanicWithALongText,
}

const ENDS: [End; 8] = [
    End::WideValue,
    End::DeclaredError,
    End::FailedStep,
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
        End::WideValue | End::FailedStep => Ok(WIDE),
        End::DeclaredError => Err(Declined::CardDeclined {
            cents: (1 << 53) + 1,
        }),
        End::PanicWithAText => panic!("the body broke"),
        End::PanicWithAnOwnedText => panic!("the body broke at {}", 7),
        End::PanicWithNoText => std::panic::panic_any(7_u32),
        End::PanicWithADefect => std::panic::panic_any(HorsiesDefect {
            subject: "the shelf".to_owned(),
            cause: "it is empty".to_owned(),
        }),
        End::PanicWithALongText => panic!("{}", "long ".repeat(200_000)),
    }
}

struct Breaks;

#[horsies::task]
impl Task for Breaks {
    const NAME: &'static str = "ends_breaks";
    type Input = i64;
    type Output = i64;
    type Error = horsies::NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: horsies::Attempt,
        _input: i64,
    ) -> Result<i64, AttemptStop<horsies::NoError>> {
        panic!("the step broke")
    }
}

struct Ends;

#[horsies::workflow]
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
            match ctx.run_step(Breaks::call(1)).await {
                Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
                other => panic!("the step fails: {other:?}"),
            }
        }
        Ok(end_with(input)?)
    }
}

struct BlockingEnds;

#[horsies::workflow]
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
            match ctx.run_step(Breaks::call(1)) {
                Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
                other => panic!("the step fails: {other:?}"),
            }
        }
        Ok(end_with(input)?)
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
    run: &horsies::DurableRunRef<End, Wide, Declined>,
) -> String {
    let _steps = runtime.run_until_idle(100).await.expect("idle");
    match runtime.app().state(run).await.expect("a state").state {
        WorkflowRunStatus::Quarantined(quarantined) => format!(
            "{:?}: {}",
            quarantined.quarantine.reason, quarantined.quarantine.detail
        ),
        _ => match runtime.app().wait(run, Duration::from_secs(1)).await {
            Ok(horsies::WaitAnswer::Completed(value)) => format!("completed {value:?}"),
            Err(horsies::WaitError::Failed(error)) => format!("failed {error:?}"),
            Err(horsies::WaitError::NotCompleted(failure)) => {
                horsies::Reason::code(&failure.reason).text().to_owned()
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
            End::FailedStep => "FAILED_OUTCOME_RETURNED".to_owned(),
            End::PanicWithAText => "the body broke".to_owned(),
            End::PanicWithAnOwnedText => "the body broke at 7".to_owned(),
            End::PanicWithNoText => "the panic payload is not text".to_owned(),
            End::PanicWithADefect => "HorsiesDefect: the shelf: it is empty".to_owned(),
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
