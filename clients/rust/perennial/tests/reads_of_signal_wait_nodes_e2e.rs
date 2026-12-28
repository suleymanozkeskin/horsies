//! End-to-end tests of `app.step` on a signal wait node of a graph: it is read with the signal that it waits for. A signal
//! wait can be the output of a graph, and a later node can read the outcome of a signal wait, a sleep and a join.
//!
//! Each test makes its own database on the server of `PERENNIAL_TEST_DATABASE_URL`
//! (`perennial_test_support::database::TestDatabase`, named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`) and drops
//! it at the end.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Definitions, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec,
    NoError, NodeOutcome, NodeOutcomeValue, Reason, ReasonCode, Retry, RunDeadline, Signal,
    SignalOutcome, StartOutcome, StepError, Task, TaskSpec, TestRuntime, TestSettings, WaitAnswer,
    sets::{SignalWaitEndReason, TestRuntimeReason},
};
use perennial_test_support::database::TestDatabase;

const PAYMENT: Signal<i64, Infallible> = Signal::new("wait_read_payment", 4);
const REFUND: Signal<i64, Infallible> = Signal::new("wait_read_refund", 4);
const HOUR: Duration = Duration::from_secs(3_600);

struct Close;

#[perennial::task]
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

#[perennial::workflow]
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
            Close::node_call(order),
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

/// The outcomes of nodes that run no task.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Gates {
    payment: NodeOutcomeValue<i64, NoError>,
    refund: NodeOutcomeValue<i64, NoError>,
    pause: NodeOutcomeValue<(), NoError>,
    gate: NodeOutcomeValue<(), NoError>,
}

/// Gives the outcomes of its input as one text.
struct ReadGates;

#[perennial::task]
impl Task for ReadGates {
    const NAME: &'static str = "wait_read_gates";
    type Input = Gates;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, gates: Gates) -> Result<String, AttemptStop<NoError>> {
        fn text<T: std::fmt::Debug>(outcome: NodeOutcomeValue<T, NoError>) -> String {
            match outcome.into_inner() {
                NodeOutcome::Completed(value) => format!("completed {value:?}"),
                NodeOutcome::NotCompleted(end) => end.reason.code().text().to_owned(),
                other => format!("{other:?}"),
            }
        }
        Ok([
            text(gates.payment),
            text(gates.refund),
            text(gates.pause),
            text(gates.gate),
        ]
        .join(", "))
    }
}

/// Completes with the payment.
struct Paid;

#[perennial::workflow]
impl Graph for Paid {
    const NAME: &'static str = "wait_read_paid";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, 1)
            .signal(PAYMENT)
            .signal(REFUND)
    }
    fn build(g: &mut GraphBuilder, _order: i64) -> GraphEnd<i64> {
        let payment = g.signal_wait("payment", PAYMENT.arrival(), HOUR);
        let refund = g.signal_wait("refund", REFUND.arrival(), Duration::from_secs(60));
        let pause = g.sleep("pause", Duration::from_secs(5));
        let gate = g.join("gate", AllOf::new().completed(&payment));
        let read = g.task_after(
            "read",
            ReadGates::node_call(Gates {
                payment: payment.outcome(),
                refund: refund.outcome(),
                pause: pause.outcome(),
                gate: gate.outcome(),
            }),
            AllOf::new()
                .completed(&payment)
                .ended(&refund)
                .ended(&pause)
                .ended(&gate),
        );
        g.end(&payment, AllOf::new().completed(&payment).completed(&read))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graph_ends_with_a_signal_and_a_node_reads_the_outcome_of_each_kind_of_node() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new().task::<ReadGates>().graph::<Paid>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let run = match app.start(Paid::call(1)).await {
                StartOutcome::Started(started) => started.run,
                other => panic!("the start commits: {other:?}"),
            };
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            match app.signal(&run, PAYMENT.with(458)).await {
                SignalOutcome::Signaled(_) => {}
                other => panic!("the run takes the signal: {other:?}"),
            }
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            let _now = runtime
                .clock()
                .advance(Duration::from_secs(120))
                .await
                .expect("the clock moves");
            let _steps = runtime.run_until_idle(100).await.expect("idle");
            let read = app
                .step(&run, "read", ReadGates::definition())
                .await
                .expect("a step");
            let seen = format!("{:?}", read.outcome);
            assert!(
                seen.contains("completed 458, SIGNAL_WAIT_TIMED_OUT, completed (), completed ()"),
                "{seen}"
            );
            match app.wait(&run, Duration::from_secs(5)).await {
                Ok(WaitAnswer::Completed(cents)) => assert_eq!(cents, 458),
                other => panic!("the graph completes: {other:?}"),
            }
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}
