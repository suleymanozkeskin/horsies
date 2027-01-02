//! End-to-end tests of the stand-in bodies of the test runtime: a stand-in that panics ends its attempt as the
//! registered body does, and the attempt of a stand-in has the facts of its run (the fencing token of a rerun, the stop
//! of its inline step).
//!
//! Each test makes its own database on the server of `PERENNIAL_TEST_DATABASE_URL`
//! (`perennial_test_support::database::TestDatabase`, named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`) and drops
//! it at the end.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Definitions, DurableFunction,
    DurableFunctionSpec, Execution, NoError, PerennialError, RerunOutcome, Retry, RunDeadline,
    RunStop, SendOutcome, StartOutcome, StopRequestAnswer, Task, TaskRunRef, TaskSpec, TestRuntime,
    TestSettings, WaitAnswer, WorkflowContext, blocking, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
enum ChargeError {
    #[perennial(code = "CARD_DECLINED")]
    CardDeclined,
}

struct Charge;

#[perennial::task]
impl Task for Charge {
    const NAME: &'static str = "stand_in_charge";
    type Input = i64;
    type Output = i64;
    type Error = ChargeError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, input: i64) -> Result<i64, AttemptStop<ChargeError>> {
        Ok(input)
    }
}

struct BlockingCharge;

#[perennial::task]
impl BlockingTask for BlockingCharge {
    const NAME: &'static str = "stand_in_blocking_charge";
    type Input = i64;
    type Output = i64;
    type Error = ChargeError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    fn run(_attempt: blocking::Attempt, input: i64) -> Result<i64, AttemptStop<ChargeError>> {
        Ok(input)
    }
}

/// Doubles its input in work of its attempt.
struct Doubled;

#[perennial::task]
impl Task for Doubled {
    const NAME: &'static str = "stand_in_doubled";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(attempt: Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        let work = attempt
            .spawn("double", async move { input * 2 })
            .expect("a running attempt takes work");
        Ok(work.await.expect("the work ends"))
    }
}

/// Runs [`Charge`] as an inline step.
struct InlineCharge;

#[perennial::workflow]
impl DurableFunction for InlineCharge {
    const NAME: &'static str = "stand_in_inline_charge";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        match ctx.run_inline_step(Charge::inline_call(input)).await {
            Ok(charged) => Ok(charged),
            Err(other) => panic!("the inline step completes: {other:?}"),
        }
    }
}

/// An output whose encode panics for a negative number.
#[derive(Debug, Clone, PartialEq, Deserialize)]
struct Receipt(i64);

impl Serialize for Receipt {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        assert!(self.0 >= 0, "the receipt has a negative number");
        self.0.serialize(serializer)
    }
}

struct Print;

#[perennial::task]
impl Task for Print {
    const NAME: &'static str = "stand_in_print";
    type Input = i64;
    type Output = Receipt;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, input: i64) -> Result<Receipt, AttemptStop<NoError>> {
        Ok(Receipt(input))
    }
}

struct BlockingPrint;

#[perennial::task]
impl BlockingTask for BlockingPrint {
    const NAME: &'static str = "stand_in_blocking_print";
    type Input = i64;
    type Output = Receipt;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    fn run(_attempt: blocking::Attempt, input: i64) -> Result<Receipt, AttemptStop<NoError>> {
        Ok(Receipt(input))
    }
}

/// A blocking task with a timeout of one second.
struct Hold;

#[perennial::task]
impl BlockingTask for Hold {
    const NAME: &'static str = "stand_in_hold";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(1)).retry(Retry::none())
    }
    fn run(_attempt: blocking::Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// Runs [`Hold`] as an inline step, and gives how the step ended. A run of its own process may run a blocking task.
struct InlineHold;

#[perennial::workflow]
impl DurableFunction for InlineHold {
    const NAME: &'static str = "stand_in_inline_hold";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Isolated, RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, input: i64) -> Result<String, RunStop<NoError>> {
        Ok(format!(
            "{:?}",
            ctx.run_inline_step(Hold::inline_call(input)).await
        ))
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Charge>()
        .blocking_task::<BlockingCharge>()
        .task::<Doubled>()
        .task::<Print>()
        .blocking_task::<BlockingPrint>()
        .blocking_task::<Hold>()
        .durable_function::<InlineCharge>()
        .durable_function::<InlineHold>()
}

fn sent<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: SendOutcome<R, N, M>,
) -> R {
    match outcome {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the send commits: {other:?}"),
    }
}

/// How `run` ended, as one text.
async fn end_of(runtime: &TestRuntime, run: &TaskRunRef<i64, i64, ChargeError>) -> String {
    format!("{:?}", runtime.app().wait(run, Duration::ZERO).await)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stand_in_that_panics_ends_its_attempt_as_an_unhandled_exception() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            runtime.with_body::<Charge, _, _>(|_attempt, input| async move {
                assert!(input < 0, "the card reader is offline");
                Ok(input)
            });
            runtime.with_blocking_body::<BlockingCharge, _>(|_attempt, input| {
                assert!(input < 0, "the card reader is offline");
                Ok(input)
            });
            let run = sent(runtime.app().send(Charge::call(1)).await);
            let blocking_run = sent(runtime.app().send(BlockingCharge::call(1)).await);
            let _steps = runtime
                .run_until_idle(50)
                .await
                .expect("the panic of a stand-in is an end of its attempt, not of the engine");
            for run in [&run, &blocking_run] {
                let end = end_of(runtime, run).await;
                assert!(end.contains("UnhandledException"), "{end}");
                assert!(end.contains("the card reader is offline"), "{end}");
            }
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime opens and closes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_and_the_stand_in_of_a_queued_task_start_work_of_their_attempt() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            runtime.with_body::<Charge, _, _>(|attempt, input| async move {
                let work = attempt
                    .spawn("charge", async move { input })
                    .expect("a stand-in runs where its registered body runs");
                Ok(work.await.expect("the work ends"))
            });
            let doubled = sent(runtime.app().send(Doubled::call(21)).await);
            let charged = sent(runtime.app().send(Charge::call(7)).await);
            let _steps = runtime
                .run_until_idle(50)
                .await
                .expect("the engine is idle");
            assert!(matches!(
                runtime.app().wait(&doubled, Duration::ZERO).await,
                Ok(WaitAnswer::Completed(42))
            ));
            assert!(matches!(
                runtime.app().wait(&charged, Duration::ZERO).await,
                Ok(WaitAnswer::Completed(7))
            ));
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime opens and closes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_fencing_token_of_a_stand_in_grows_across_a_rerun() {
    let database = TestDatabase::create().await;
    let tokens: Arc<Mutex<Vec<u64>>> = Arc::default();
    let seen = Arc::clone(&tokens);
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let recorded = Arc::clone(&seen);
            runtime.with_body::<Charge, _, _>(move |attempt, _input| {
                recorded
                    .lock()
                    .expect("the tokens")
                    .push(attempt.fencing_token());
                async move { Err(ChargeError::CardDeclined.into()) }
            });
            let run = sent(runtime.app().send(Charge::call(1)).await);
            let _steps = runtime
                .run_until_idle(50)
                .await
                .expect("the engine is idle");
            match runtime.app().rerun(&run, "the card works again").await {
                RerunOutcome::Rerun(_rerun) => {}
                other => panic!("the rerun commits: {other:?}"),
            }
            let _steps = runtime
                .run_until_idle(50)
                .await
                .expect("the engine is idle");
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime opens and closes");
    let tokens = tokens.lock().expect("the tokens").clone();
    assert_eq!(tokens.len(), 2, "{tokens:?}");
    assert!(
        tokens[1] > tokens[0],
        "an attempt after another attempt of its chain has a greater token: {tokens:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stand_in_of_a_task_runs_in_place_of_its_body_in_an_inline_step() {
    let database = TestDatabase::create().await;
    let scope: Result<i64, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            runtime.with_body::<Charge, _, _>(|_attempt, input| async move { Ok(input + 100) });
            let run = match runtime.app().start(InlineCharge::call(1)).await {
                StartOutcome::Started(started) => started.run,
                other => panic!("the start commits: {other:?}"),
            };
            let _steps = runtime
                .run_until_idle(50)
                .await
                .expect("the engine is idle");
            match runtime.app().wait(&run, Duration::ZERO).await {
                Ok(WaitAnswer::Completed(charged)) => Ok(charged),
                other => panic!("the run completes: {other:?}"),
            }
        },
    )
    .await;
    assert_eq!(scope.expect("the test runtime opens and closes"), 101);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stand_in_whose_output_panics_at_its_encode_ends_its_attempt_as_a_raised_encode() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            runtime.with_body::<Print, _, _>(|_attempt, _input| async move { Ok(Receipt(-1)) });
            runtime.with_blocking_body::<BlockingPrint, _>(|_attempt, _input| Ok(Receipt(-1)));
            let run = sent(runtime.app().send(Print::call(1)).await);
            let blocking_run = sent(runtime.app().send(BlockingPrint::call(1)).await);
            let _steps = runtime
                .run_until_idle(50)
                .await
                .expect("the panic of an encode is an end of its attempt, not of the engine");
            // The encode of the output is not the stand-in: it has the code and the text of the Python and TypeScript
            // clients.
            for run in [&run, &blocking_run] {
                let end = format!("{:?}", runtime.app().wait(run, Duration::ZERO).await);
                assert!(end.contains("ResultEncodeRaised"), "{end}");
                assert!(
                    end.contains(
                        "the encode of the returned value raised the receipt has a negative number"
                    ),
                    "{end}"
                );
            }
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime opens and closes");
}

/// No stop reaches the stand-in of a queued task: its wait for one goes on until the body drops it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_wait_for_a_stop_request_of_a_queued_stand_in_does_not_end() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            runtime.with_body::<Charge, _, _>(|attempt, input| async move {
                let wait = Duration::from_millis(200);
                match tokio::time::timeout(wait, attempt.wait_stop_request()).await {
                    Ok(stop) => Err(stop.into()),
                    Err(_no_stop_came) => Ok(input),
                }
            });
            let run = sent(runtime.app().send(Charge::call(7)).await);
            let _steps = runtime
                .run_until_idle(50)
                .await
                .expect("the engine is idle");
            match runtime.app().wait(&run, Duration::ZERO).await {
                Ok(WaitAnswer::Completed(charged)) => assert_eq!(charged, 7),
                other => panic!("the run completes: {other:?}"),
            }
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime opens and closes");
}

/// How long the stand-in of [`Hold`] waits for a stop: longer than the timeout of its step.
const LONGEST_HOLD: Duration = Duration::from_secs(10);

/// The cause of the stop that reached `attempt`, or that none came within [`LONGEST_HOLD`].
fn held_until_a_stop(attempt: &blocking::Attempt) -> String {
    let started = Instant::now();
    while started.elapsed() < LONGEST_HOLD {
        match attempt.stop_request() {
            StopRequestAnswer::StopRequested(stop) => return format!("{:?}", stop.cause),
            StopRequestAnswer::NoStopRequest => std::thread::sleep(Duration::from_millis(20)),
        }
    }
    "no stop came".to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stand_in_of_a_task_in_an_inline_step_sees_the_timeout_of_its_step() {
    let database = TestDatabase::create().await;
    let (tell, told) = std::sync::mpsc::channel();
    let scope: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let tell = tell.clone();
            runtime.with_blocking_body::<Hold, _>(move |attempt, input| {
                let _test_ended = tell.send(held_until_a_stop(&attempt));
                Ok(input)
            });
            let run = match runtime.app().start(InlineHold::call(1)).await {
                StartOutcome::Started(started) => started.run,
                other => panic!("the start commits: {other:?}"),
            };
            let _steps = runtime
                .run_until_idle(50)
                .await
                .expect("the engine is idle");
            match runtime.app().wait(&run, Duration::ZERO).await {
                Ok(WaitAnswer::Completed(end)) => Ok(end),
                other => panic!("the run completes: {other:?}"),
            }
        },
    )
    .await;
    let end = scope.expect("the test runtime opens and closes");
    assert!(end.contains("TaskTimeout"), "{end}");
    let cause = told
        .recv_timeout(LONGEST_HOLD + Duration::from_secs(5))
        .expect("the stand-in tells what it saw");
    assert_eq!(cause, "TimeoutPassed");
}
