//! A signal to a run whose record retention dropped, an end request or a version move of a graph run, and a read or a
//! wait by a ref of the other workflow form: each call answers with the reason of its contract, in a caller transaction,
//! in a database step, from the app and from a durable body.
//!
//! The tests need the `tokio-postgres` feature and `PERENNIAL_TEST_DATABASE_URL`.
#![cfg(feature = "tokio-postgres")]

use std::time::Duration;

use perennial::sets::HeldSignalReason;
use perennial::{
    AllOf, AnyHeldCall, Attempt, AttemptStop, BoundedWaitAnswer, CallerTransaction, ChangeToken,
    ChangeWaitAnswer, Client, CommandOutcome, DatabaseStepSpec, DatabaseStepStop, DatabaseStepTask,
    Definitions, DurableFunction, DurableFunctionSpec, DurableRunRef, EndRequestAnswer, Execution,
    Graph, GraphBuilder, GraphEnd, GraphRunRef, GraphSpec, HeldAnswer, NameKind, NamedTarget,
    NoError, PageRequest, PublishedValue, RequestEndOutcome, Retention, Retry, RunStop,
    RunningSteps, Signal, SignalOutcome, StartOutcome, Task, TaskSpec, TestRuntime, TestSettings,
    Value, VersionMoveOutcome, VersionMoveRecorded, WaitAnswer, WorkflowContext, WorkflowRunId,
    sets::{
        RecordedRequestEndReason, RecordedVersionMoveReason, RequestEndReason, TestRuntimeReason,
        VersionMoveReason,
    },
};
use perennial_test_support::database::TestDatabase;

const DAY: Duration = Duration::from_secs(86_400);
/// The retention, in days, of a run whose record the tests let go. The test runtime drops no partition: its purge removes
/// the record of an ended run after the retention. The purge leaves a record to the drop of its partition when that drop
/// is at most one partition away, as it always is with a retention of one day.
const PURGED_AFTER_DAYS: u32 = 7;
/// The bound within which a client of these tests repairs a lost reply.
const TRY_FOR: Duration = Duration::from_millis(300);
const GO: Signal<String, std::convert::Infallible> = Signal::new("go", 10);
const STATUS: PublishedValue<String> = PublishedValue::new("status");
const RECEIVER: &str = "other_runs_receiver";
const GRAPH: &str = "other_runs_graph";

type ReceiverRun = DurableRunRef<String, String, NoError>;

struct Echo;

#[perennial::task]
impl Task for Echo {
    const NAME: &'static str = "other_runs_echo";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .cancel_grace(Duration::from_secs(1))
            .retry(Retry::none())
            .retention(Retention::days(1))
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// Waits for one signal and gives its payload.
struct Receiver;

#[perennial::workflow]
impl DurableFunction for Receiver {
    const NAME: &'static str = RECEIVER;
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY)
            .retention(Retention::days(PURGED_AFTER_DAYS))
            .signal(GO)
    }
    async fn run(ctx: WorkflowContext, _input: String) -> Result<String, RunStop<NoError>> {
        match ctx.wait(GO.arrival(), DAY).await {
            BoundedWaitAnswer::Member(received) => Ok(received.payload),
            BoundedWaitAnswer::TimeReached(_) => Ok("no signal".to_owned()),
        }
    }
}

/// A graph with one node.
struct OneNode;

#[perennial::workflow]
impl Graph for OneNode {
    const NAME: &'static str = GRAPH;
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, DAY, "check".to_owned()).retention(Retention::days(1))
    }
    fn build(g: &mut GraphBuilder, input: String) -> GraphEnd<String> {
        let node = g.task("node", Echo::node_call(input));
        g.end(&node, AllOf::new().completed(&node))
    }
}

/// Signals the run of its input inside the step's transaction and gives the text of the held call.
struct SignalInStep;

impl DatabaseStepTask for SignalInStep {
    const NAME: &'static str = "other_runs_signal_in_step";
    type Input = ReceiverRun;
    type Output = String;
    type Error = NoError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(10)).retry(Retry::none())
    }
    async fn run(
        tx: &mut CallerTransaction<'_>,
        receiver: ReceiverRun,
    ) -> Result<String, DatabaseStepStop<NoError>> {
        match tx
            .after_commit()
            .signal(&receiver, GO.with("late".to_owned()))
            .await
        {
            Ok(held) => Ok(held.call.to_string()),
            Err(reason) => Ok(format!("the signal was refused: {reason:?}")),
        }
    }
}

/// Runs [`SignalInStep`] and gives its output.
struct SignalsInStep;

#[perennial::workflow]
impl DurableFunction for SignalsInStep {
    const NAME: &'static str = "other_runs_signals_in_step";
    const VERSION: u16 = 1;
    type Input = ReceiverRun;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).retention(Retention::days(1))
    }
    async fn run(ctx: WorkflowContext, receiver: ReceiverRun) -> Result<String, RunStop<NoError>> {
        Ok(ctx.run_database_step(SignalInStep::call(receiver)).await?)
    }
}

/// Asks the run that its input names to end and to move to version 2, and gives what each call answered.
struct Asker;

#[perennial::workflow]
impl DurableFunction for Asker {
    const NAME: &'static str = "other_runs_asker";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).retention(Retention::days(1))
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let id: WorkflowRunId = input.parse().expect("the input names a workflow run");
        let run = DurableRunRef::of_id(id);
        let ended = ctx.request_end(&run, DAY, "stop").await;
        let moved = ctx.move_to_version(&run, 2, "next").await;
        Ok(format!(
            "end={}|move={}",
            found_by_end_request(ended),
            found_by_version_move(moved)
        ))
    }
}

/// The definition that a refused end request found, or the whole answer.
fn found_by_end_request(answer: Result<EndRequestAnswer, RecordedRequestEndReason>) -> String {
    match answer {
        Err(RecordedRequestEndReason::RunOfAnotherDefinition(reason)) => reason.found.name,
        other => format!("{other:?}"),
    }
}

/// The definition that a refused version move found, or the whole answer.
fn found_by_version_move(answer: Result<VersionMoveRecorded, RecordedVersionMoveReason>) -> String {
    match answer {
        Err(RecordedVersionMoveReason::RunOfAnotherDefinition(reason)) => reason.found.name,
        other => format!("{other:?}"),
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Echo>()
        .database_step_task::<SignalInStep>()
        .durable_function::<Receiver>()
        .durable_function::<SignalsInStep>()
        .durable_function::<Asker>()
        .graph::<OneNode>()
}

/// Runs `body` on a test runtime over its own database.
async fn with_runtime<F>(body: F)
where
    F: AsyncFnOnce(&TestRuntime, &TestDatabase),
{
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()).give_up_after(TRY_FOR),
        async |rt| {
            body(rt, &database).await;
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime ends");
}

/// A client of the runtime that a spawned task can own.
fn client_of(rt: &TestRuntime) -> Client {
    rt.app().with_give_up_after(TRY_FOR).expect("a whole bound")
}

async fn idle(rt: &TestRuntime) {
    rt.run_until_idle(500).await.expect("the runtime is idle");
}

fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: StartOutcome<R, N, M>,
) -> R {
    match outcome {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start: {other:?}"),
    }
}

async fn output_of<In: Value>(
    rt: &TestRuntime,
    run: &DurableRunRef<In, String, NoError>,
) -> String {
    idle(rt).await;
    match rt.app().wait(run, Duration::from_secs(5)).await {
        Ok(WaitAnswer::Completed(output)) => output,
        other => panic!("the run did not complete: {other:?}"),
    }
}

/// A run of [`Receiver`] that ended, and whose record retention dropped.
async fn dropped_run(rt: &TestRuntime) -> ReceiverRun {
    let run = started(rt.app().start(Receiver::call("x".to_owned())).await);
    let cancelled = rt
        .app()
        .cancel(&run, RunningSteps::StopRunningSteps, "not needed")
        .await;
    assert!(
        matches!(cancelled, perennial::CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    idle(rt).await;
    rt.clock()
        .advance(60 * DAY)
        .await
        .expect("the clock of the database moves");
    idle(rt).await;
    let state = format!("{:?}", rt.app().state(&run).await);
    assert!(state.contains("RunDroppedByRetention"), "{state}");
    run
}

/// Fails unless the apply of a held signal was refused because retention dropped its run.
#[track_caller]
fn names_the_drop<R: std::fmt::Debug>(
    answer: HeldAnswer<SignalOutcome<R, HeldSignalReason, perennial::OutcomeUnknowable>>,
) {
    match answer {
        HeldAnswer::Resolved(SignalOutcome::NotSignaled(
            HeldSignalReason::RunDroppedByRetention(_),
        )) => {}
        other => panic!("the answer of the held signal: {other:?}"),
    }
}

/// A connection of the caller, with its driver task.
async fn caller_connection(url: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
        .await
        .expect("connect");
    let _driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signal_in_a_caller_transaction_to_a_dropped_run_is_held_and_its_answer_names_the_drop() {
    with_runtime(async |rt: &TestRuntime, database: &TestDatabase| {
        let run = dropped_run(rt).await;
        let client = client_of(rt);
        let url = database.url().to_owned();
        // The call runs in a task of its own: a defect of the client is a panic of its caller.
        let held = tokio::spawn(async move {
            let mut connection = caller_connection(&url).await;
            let mut transaction = connection.transaction().await.expect("begin");
            let held = {
                let mut caller = client.transaction(&mut transaction);
                caller
                    .after_commit()
                    .signal(&run, GO.with("late".to_owned()))
                    .await
                    .expect("the signal is held")
            };
            transaction.commit().await.expect("commit");
            held
        })
        .await
        .expect("the signal of the caller transaction answers");
        idle(rt).await;
        let answer = rt.app().held_answer(&held.call).await;
        names_the_drop(answer.expect("the answer of the held signal"));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signal_in_a_database_step_to_a_dropped_run_is_held_and_its_answer_names_the_drop() {
    with_runtime(async |rt: &TestRuntime, _database: &TestDatabase| {
        let run = dropped_run(rt).await;
        let sender = started(rt.app().start(SignalsInStep::call(run)).await);
        let text = output_of(rt, &sender).await;
        let Ok(AnyHeldCall::Signal(call)) = text.parse::<AnyHeldCall>() else {
            panic!("the step gives no held signal: {text}");
        };
        idle(rt).await;
        let answer = rt.app().held_answer(&call).await;
        names_the_drop(answer.expect("the answer of the held signal"));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_end_request_and_a_version_move_of_a_graph_run_answer_the_graph_that_the_run_is_of() {
    with_runtime(async |rt: &TestRuntime, _database: &TestDatabase| {
        let graph: GraphRunRef<String, String> =
            started(rt.app().start(OneNode::call("x".to_owned())).await);
        let the_graph = NamedTarget {
            kind: NameKind::Workflow,
            name: GRAPH.to_owned(),
        };
        let (client, run) = (client_of(rt), DurableRunRef::of_id(graph.id().clone()));
        let ended = tokio::spawn(async move { client.request_end(&run, DAY, "stop").await })
            .await
            .expect("the end request answers");
        match ended {
            RequestEndOutcome::NotApplied(RequestEndReason::RunOfAnotherDefinition(reason)) => {
                assert_eq!(reason.found, the_graph);
            }
            other => panic!("the end request: {other:?}"),
        }
        let (client, run) = (client_of(rt), DurableRunRef::of_id(graph.id().clone()));
        let moved = tokio::spawn(async move { client.move_to_version(&run, 2, "next").await })
            .await
            .expect("the version move answers");
        match moved {
            VersionMoveOutcome::NotApplied(VersionMoveReason::RunOfAnotherDefinition(reason)) => {
                assert_eq!(reason.found, the_graph);
            }
            other => panic!("the version move: {other:?}"),
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_body_that_asks_a_graph_run_to_end_or_to_move_gets_the_graph_that_the_run_is_of()
{
    with_runtime(async |rt: &TestRuntime, _database: &TestDatabase| {
        let graph = started(rt.app().start(OneNode::call("x".to_owned())).await);
        let asker = started(rt.app().start(Asker::call(graph.id().to_string())).await);
        let answers = output_of(rt, &asker).await;
        assert_eq!(answers, format!("end={GRAPH}|move={GRAPH}"));
    })
    .await;
}

/// The debug text of what each read and each wait of the run `$run` answers. `$step` names a step of its form.
macro_rules! each_read {
    ($client:expr, $run:expr, $token:expr, $step:expr) => {{
        let (client, run, token): (&Client, _, &ChangeToken) = ($client, $run, $token);
        let page = || PageRequest::first(10);
        let now = Duration::ZERO;
        [
            ("state", format!("{:?}", client.state(run).await)),
            ("input", format!("{:?}", client.input(run).await)),
            (
                "published",
                format!("{:?}", client.published(run, STATUS).await),
            ),
            ("steps", format!("{:?}", client.steps(run, page()).await)),
            (
                "step",
                format!("{:?}", client.step(run, $step, Echo::definition()).await),
            ),
            ("end_hooks", format!("{:?}", client.end_hooks(run).await)),
            (
                "step_end_hooks",
                format!("{:?}", client.step_end_hooks(run, $step).await),
            ),
            (
                "history",
                format!("{:?}", client.history(run, page()).await),
            ),
            ("wait", format!("{:?}", client.wait(run, now).await)),
            (
                "wait_change",
                format!("{:?}", client.wait_change(run, now).await),
            ),
            (
                "wait_change_after",
                format!("{:?}", client.wait_change_after(run, token, now).await),
            ),
            (
                "wait_published",
                format!("{:?}", client.wait_published(run, STATUS, now).await),
            ),
            (
                "wait_published_after",
                format!(
                    "{:?}",
                    client.wait_published_after(run, STATUS, token, now).await
                ),
            ),
        ]
    }};
}

const OTHER_DEFINITION: &str = "RunOfAnotherDefinition";

/// The token of the state that the run `run` has now.
async fn state_token(client: &Client, run: &impl perennial::WorkflowRef) -> ChangeToken {
    match client.wait_change(run, Duration::ZERO).await {
        Ok(ChangeWaitAnswer::Seen(seen)) => seen.token,
        other => panic!("the state of the run: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_read_and_wait_by_a_ref_of_the_other_form_answers_the_workflow_of_the_run() {
    with_runtime(async |rt: &TestRuntime, _database: &TestDatabase| {
        let client = client_of(rt);
        let receiver = started(rt.app().start(Receiver::call("x".to_owned())).await);
        let graph = started(rt.app().start(OneNode::call("x".to_owned())).await);
        idle(rt).await;
        let of_receiver = state_token(&client, &receiver).await;
        let of_graph = state_token(&client, &graph).await;
        let receiver_as_graph = GraphRunRef::of_id(receiver.id().clone());
        let graph_as_durable = DurableRunRef::of_id(graph.id().clone());
        for (call, answer) in each_read!(&client, &receiver_as_graph, &of_receiver, "node") {
            assert!(
                answer.contains(OTHER_DEFINITION) && answer.contains(RECEIVER),
                "{call} of a durable run by a graph ref: {answer}"
            );
        }
        for (call, answer) in each_read!(&client, &graph_as_durable, &of_graph, 1_u32) {
            assert!(
                answer.contains(OTHER_DEFINITION) && answer.contains(GRAPH),
                "{call} of a graph run by a durable ref: {answer}"
            );
        }
        let receiver_by_id = DurableRunRef::of_id(receiver.id().clone());
        let graph_by_id = GraphRunRef::of_id(graph.id().clone());
        for (call, answer) in each_read!(&client, &receiver_by_id, &of_receiver, 1_u32) {
            assert!(!answer.contains(OTHER_DEFINITION), "{call}: {answer}");
        }
        for (call, answer) in each_read!(&client, &graph_by_id, &of_graph, "node") {
            assert!(!answer.contains(OTHER_DEFINITION), "{call}: {answer}");
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_command_by_a_ref_of_the_other_form_answers_the_workflow_of_the_run_and_changes_nothing()
 {
    with_runtime(async |rt: &TestRuntime, _database: &TestDatabase| {
        let client = client_of(rt);
        let receiver = started(rt.app().start(Receiver::call("x".to_owned())).await);
        let graph = started(rt.app().start(OneNode::call("x".to_owned())).await);
        let as_graph = GraphRunRef::of_id(receiver.id().clone());
        let as_durable = DurableRunRef::of_id(graph.id().clone());
        let stop = RunningSteps::StopRunningSteps;
        let why = "by another form";
        for (command, answer) in [
            ("pause", format!("{:?}", client.pause(&as_graph, why).await)),
            (
                "resume",
                format!("{:?}", client.resume(&as_graph, why).await),
            ),
            (
                "fail",
                format!("{:?}", client.fail(&as_graph, stop, why).await),
            ),
            (
                "cancel",
                format!("{:?}", client.cancel(&as_graph, stop, why).await),
            ),
        ] {
            assert!(
                answer.contains(OTHER_DEFINITION) && answer.contains(RECEIVER),
                "{command} of a durable run by a graph ref: {answer}"
            );
        }
        let minute = Duration::from_secs(60);
        for (command, answer) in [
            (
                "pause",
                format!("{:?}", client.pause(&as_durable, why).await),
            ),
            (
                "request_end",
                format!("{:?}", client.request_end(&as_durable, minute, why).await),
            ),
            (
                "move_to_version",
                format!("{:?}", client.move_to_version(&as_durable, 2, why).await),
            ),
            (
                "cancel",
                format!("{:?}", client.cancel(&as_durable, stop, why).await),
            ),
        ] {
            assert!(
                answer.contains(OTHER_DEFINITION) && answer.contains(GRAPH),
                "{command} of a graph run by a durable ref: {answer}"
            );
        }
        let own = DurableRunRef::of_id(receiver.id().clone());
        let paused = client.pause(&own, why).await;
        assert!(
            matches!(paused, CommandOutcome::Applied { .. }),
            "{paused:?}"
        );
    })
    .await;
}
