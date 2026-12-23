//! End-to-end tests of `app.step` on a signal wait node of a graph: it is read with the signal that it waits for.
//!
//! Each test makes its own database on the server of `HORSIES_TEST_DATABASE_URL`
//! (`horsies_test_support::database::TestDatabase`, named with the prefix of `HORSIES_TEST_DATABASE_PREFIX`) and drops
//! it at the end.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    AllOf, Attempt, AttemptStop, Definitions, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec,
    NoError, Reason, ReasonCode, Retry, RunDeadline, Signal, SignalOutcome, SignalWaitEndReason,
    StartOutcome, StepError, Task, TaskSpec, TestRuntime, TestRuntimeReason, TestSettings,
};
use horsies_test_support::database::TestDatabase;

const PAYMENT: Signal<i64, Infallible> = Signal::new("wait_read_payment", 4);
const REFUND: Signal<i64, Infallible> = Signal::new("wait_read_refund", 4);
const HOUR: Duration = Duration::from_secs(3_600);

struct Close;

#[horsies::task]
impl Task for Close {
    const NAME: &'static str = "wait_read_close";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, order: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(order)
    }
}

/// Closes after the wait for the payment and the wait for the refund ended.
struct Order;

#[horsies::workflow]
impl Graph for Order {
    const NAME: &'static str = "wait_read_order";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, 1)
            .signal(PAYMENT)
            .signal(REFUND)
    }
    fn build(g: &mut GraphBuilder, order: i64) -> GraphEnd<i64> {
        let payment = g.signal_wait("payment", PAYMENT.arrival(), HOUR);
        let refund = g.signal_wait("refund", REFUND.arrival(), HOUR);
        let closed = g.task_after(
            "closed",
            Close::call(order),
            AllOf::new().ended(&payment).ended(&refund),
        );
        g.end(&closed, AllOf::new().completed(&closed))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signal_wait_node_gives_its_payload_or_its_time_out_to_a_read_with_its_signal() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new().task::<Close>().graph::<Order>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let run = match app.start(Order::call(1)).await {
                StartOutcome::Started(started) => started.run,
                other => panic!("the start commits: {other:?}"),
            };
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            let waiting = app
                .step(&run, "payment", PAYMENT)
                .await
                .expect("the open wait");
            assert_eq!(waiting.outcome, None);

            match app.signal(&run, PAYMENT.with(458)).await {
                SignalOutcome::Signaled(_) => {}
                other => panic!("the run takes the signal: {other:?}"),
            }
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            let _now = runtime.clock().advance(2 * HOUR).await.expect("advance");
            let _steps = runtime.run_until_idle(100).await.expect("idle");

            let taken: Option<Result<i64, StepError<NoError, SignalWaitEndReason>>> = app
                .step(&run, "payment", PAYMENT)
                .await
                .expect("the wait that took a signal")
                .outcome;
            assert_eq!(taken, Some(Ok(458)));

            let timed_out = app
                .step(&run, "refund", REFUND)
                .await
                .expect("the wait that timed out");
            match timed_out.outcome {
                Some(Err(StepError::NotCompleted(ended))) => {
                    assert_eq!(ended.reason.code(), ReasonCode::SignalWaitTimedOut);
                }
                other => panic!("no refund came in time: {other:?}"),
            }

            let other = app
                .step(&run, "payment", REFUND)
                .await
                .expect_err("the node waits for another signal");
            let other = format!("{other:?}");
            assert!(other.contains("StepOfAnotherDefinition"), "{other}");
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime opens and closes");
}
