//! End-to-end PostgreSQL tests (`TestRuntime`) of the recorded calls of a durable function on another run: the
//! commands (`pause`, `resume`, `fail`, `cancel`, `request_end`, `move_to_version`), `signal`, `signal_or_start`,
//! `reply`, `state`, `published`, and the waits of `ChangeOf` (`published`, `published_after`, `reply`, `end`). A keyed
//! send to a named queue is the same request from a body and from a client.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use perennial::{
    AttemptStop, BoundedWaitAnswer, ChangeOf, Definitions, DurableFunction, DurableFunctionSpec,
    Execution, KeyedSendOutcome, KeyedSent, NoError, Once, PublishedReadAnswer, PublishedValue,
    Queue, ReplyAnswer, RunEndAnswer, RunStop, RunningSteps, Signal, SignaledOrStarted, Task,
    TaskSpec, TestRuntime, TestSettings, WaitAnswer, WorkflowContext, WorkflowRunId,
    sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;

/// The started run of a start that must have started: any other outcome fails the test with its facts.
fn started<R, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: perennial::StartOutcome<R, N, M>,
    what: &str,
) -> perennial::Started<R>
where
    R: std::fmt::Debug,
{
    match outcome {
        perennial::StartOutcome::Started(started) => started,
        other => panic!("{what}: {other:?}"),
    }
}

const DAY: Duration = Duration::from_secs(86_400);
const STAGE: PublishedValue<String> = PublishedValue::new("stage");
const GREET: Signal<String, String> = Signal::new("greet", 10);

/// A run that publishes a value, then sleeps; the target of the commands and the reads.
struct Sleeper;

#[perennial::workflow]
impl DurableFunction for Sleeper {
    const NAME: &'static str = "recorded_sleeper";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).publish(STAGE)
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        ctx.publish(STAGE, format!("stage:{input}")).await;
        ctx.sleep(Duration::from_secs(3_600)).await;
        Ok(input)
    }
}

/// The second version of the sleeper: a move target.
struct SleeperTwo;

#[perennial::workflow]
impl DurableFunction for SleeperTwo {
    const NAME: &'static str = "recorded_sleeper";
    const VERSION: u16 = 2;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).publish(STAGE)
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        ctx.publish(STAGE, format!("stage:{input}")).await;
        ctx.sleep(Duration::from_secs(3_600)).await;
        Ok(input)
    }
}

/// Commands the run that its input names, and writes each answer as text.
struct Commander;

#[perennial::workflow]
impl DurableFunction for Commander {
    const NAME: &'static str = "recorded_commander";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).other_target(Sleeper::definition())
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let id: WorkflowRunId = input.parse().expect("the input names a workflow run");
        let target = Sleeper::ref_of(id);
        let paused = ctx.pause(&target, "pause for the test").await;
        let paused_again = ctx.pause(&target, "pause again").await;
        let resumed = ctx.resume(&target, "resume for the test").await;
        let requested = ctx
            .request_end(&target, Duration::from_secs(60), "end for the test")
            .await;
        let requested_again = ctx
            .request_end(&target, Duration::from_secs(60), "end again")
            .await;
        let moved = ctx.move_to_version(&target, 2, "move for the test").await;
        let failed = ctx
            .fail(&target, RunningSteps::StopRunningSteps, "fail for the test")
            .await;
        let paused_late = ctx.pause(&target, "pause late").await;
        let cancelled_late = ctx
            .cancel(&target, RunningSteps::StopRunningSteps, "cancel late")
            .await;
        let empty_reason = ctx.pause(&target, "").await;
        Ok(format!(
            "paused={paused:?}|paused_again={paused_again:?}|resumed={resumed:?}|requested={requested:?}|\
             requested_again={requested_again:?}|moved={moved:?}|failed={failed:?}|paused_late={paused_late:?}|\
             cancelled_late={cancelled_late:?}|empty_reason={empty_reason:?}"
        ))
    }
}

/// Reads the state and the published value of the run that its input names.
struct Reader;

#[perennial::workflow]
impl DurableFunction for Reader {
    const NAME: &'static str = "recorded_reader";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).other_target(Sleeper::definition())
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let id: WorkflowRunId = input.parse().expect("the input names a workflow run");
        let target = Sleeper::ref_of(id);
        let state = ctx.state(&target).await.expect("recorded state read");
        let published = match ctx
            .published(&target, STAGE)
            .await
            .expect("recorded published read")
        {
            PublishedReadAnswer::Published(value) => format!("published:{value}"),
            PublishedReadAnswer::NotPublishedYet => "not published".to_owned(),
        };
        let end = ctx.wait(ChangeOf::end(&target), DAY).await;
        let end = match end {
            BoundedWaitAnswer::Member(Ok(RunEndAnswer::Ended(Ok(value)))) => {
                format!("completed:{value}")
            }
            other => format!("end wait gave {other:?}"),
        };
        Ok(format!("state={}|{published}|end={end}", state.state))
    }
}

/// Takes two greetings and replies to each.
struct Receiver;

#[perennial::workflow]
impl DurableFunction for Receiver {
    const NAME: &'static str = "recorded_receiver";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).signal(GREET)
    }
    async fn run(ctx: WorkflowContext, _input: String) -> Result<String, RunStop<NoError>> {
        let mut greeted = Vec::new();
        for _ in 0..2 {
            let BoundedWaitAnswer::Member(received) = ctx.wait(GREET.arrival(), DAY).await else {
                return Ok("no greeting came".to_owned());
            };
            let payload = received.payload.clone();
            ctx.reply(&received, format!("hello {payload}")).await;
            greeted.push(payload);
        }
        Ok(greeted.join(","))
    }
}

/// Starts the receiver with a signal under a key, signals it again under the same key, and waits for the first reply.
struct Greeter;

#[perennial::workflow]
impl DurableFunction for Greeter {
    const NAME: &'static str = "recorded_greeter";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).other_target(Receiver::definition())
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let key = || Once::keep(format!("receiver-{input}"), Duration::from_secs(60));
        let first = ctx
            .signal_or_start(
                Receiver::call(input.clone()),
                key(),
                GREET.with("a".to_owned()),
            )
            .await
            .expect("signal_or_start");
        let SignaledOrStarted::StartedWithSignal(started) = first else {
            return Ok(format!("the first call gave {first:?}"));
        };
        let second = ctx
            .signal_or_start(
                Receiver::call(input.clone()),
                key(),
                GREET.with("b".to_owned()),
            )
            .await
            .expect("signal_or_start again");
        let SignaledOrStarted::SignaledOpenRun(open) = second else {
            return Ok(format!("the second call gave {second:?}"));
        };
        let reply = ctx.wait(ChangeOf::reply(&started.sent), DAY).await;
        let reply_b = ctx.wait(ChangeOf::reply(&open.sent), DAY).await;
        let text = |answer: BoundedWaitAnswer<
            Result<ReplyAnswer<String>, perennial::sets::ChangeOfReplyReason>,
        >| {
            match answer {
                BoundedWaitAnswer::Member(Ok(ReplyAnswer::Replied(reply))) => reply,
                other => format!("{other:?}"),
            }
        };
        Ok(format!(
            "{}|{}|same_run={}",
            text(reply),
            text(reply_b),
            started.run.id() == open.run.id()
        ))
    }
}

/// Signals a run that its input names, with a signal that the receiver declares, and waits for the reply.
struct Pinger;

#[perennial::workflow]
impl DurableFunction for Pinger {
    const NAME: &'static str = "recorded_pinger";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).other_target(Receiver::definition())
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let id: WorkflowRunId = input.parse().expect("the input names a workflow run");
        let receiver = Receiver::ref_of(id);
        let signaled = ctx
            .signal(&receiver, GREET.with("ping".to_owned()))
            .await
            .expect("recorded signal");
        match ctx.wait(ChangeOf::reply(&signaled), DAY).await {
            BoundedWaitAnswer::Member(Ok(ReplyAnswer::Replied(reply))) => Ok(reply),
            other => Ok(format!("reply wait gave {other:?}")),
        }
    }
}

/// A queue whose runs wait behind the runs of the default queue, which has the priority 50.
const BULK: Queue = Queue::new("recorded_bulk", 90);

/// A task of the default queue.
struct Resize;

#[perennial::task]
impl Task for Resize {
    const NAME: &'static str = "recorded_resize";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }
    async fn run(_attempt: perennial::Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// The task that declares the queue [`BULK`].
struct Sweep;

#[perennial::task]
impl Task for Sweep {
    const NAME: &'static str = "recorded_sweep";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).queue(BULK)
    }
    async fn run(_attempt: perennial::Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// Sends [`Resize`] to [`BULK`] with its input as the key, and names no priority. Its output is the id of the run.
struct SendsToBulk;

#[perennial::workflow]
impl DurableFunction for SendsToBulk {
    const NAME: &'static str = "recorded_sends_to_bulk";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY)
    }
    async fn run(ctx: WorkflowContext, key: String) -> Result<String, RunStop<NoError>> {
        match ctx
            .send_keyed(Resize::call(1).queue(BULK), Once::keep(key, DAY))
            .await?
        {
            KeyedSent::Sent(sent) => Ok(sent.run.id().to_string()),
            KeyedSent::AlreadySent(already) => Ok(already.run.id().to_string()),
            KeyedSent::KeyConflict(conflict) => Ok(format!("a conflict: {conflict:?}")),
        }
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Resize>()
        .task::<Sweep>()
        .durable_function::<SendsToBulk>()
        .durable_function::<Sleeper>()
        .durable_function::<SleeperTwo>()
        .durable_function::<Commander>()
        .durable_function::<Reader>()
        .durable_function::<Receiver>()
        .durable_function::<Greeter>()
        .durable_function::<Pinger>()
}

async fn text_of(
    runtime: &TestRuntime,
    run: &perennial::DurableRunRef<String, String, NoError>,
) -> String {
    runtime.run_until_idle(200).await.expect("idle");
    match runtime
        .app()
        .wait(run, Duration::from_secs(5))
        .await
        .expect("the run completes")
    {
        WaitAnswer::Completed(text) => text,
        WaitAnswer::StillOpen(open) => panic!("the run is still open: {open:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_function_commands_another_run() {
    let database = TestDatabase::create().await;
    let summary: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let target = started(
                app.start(Sleeper::call("t".to_owned())).await,
                "start the sleeper",
            );
            runtime.run_until_idle(100).await.expect("idle after start");
            let commander = started(
                app.start(Commander::call(target.run.id().to_string()))
                    .await,
                "start the commander",
            );
            Ok(text_of(runtime, &commander.run).await)
        },
    )
    .await;
    let summary = summary.expect("scope");
    assert!(summary.contains("paused=Ok(Applied"), "{summary}");
    assert!(
        summary.contains("paused_again=Ok(AlreadyInTargetState)"),
        "{summary}"
    );
    assert!(summary.contains("resumed=Ok(Applied"), "{summary}");
    assert!(
        summary.contains("requested=Ok(EndRequestRecorded"),
        "{summary}"
    );
    assert!(
        summary.contains("requested_again=Ok(EarlierEndRequestKept"),
        "{summary}"
    );
    assert!(
        summary.contains("moved=Ok(VersionMoveRecorded"),
        "{summary}"
    );
    assert!(summary.contains("failed=Ok(Applied"), "{summary}");
    assert!(summary.contains("paused_late=Err("), "{summary}");
    assert!(
        summary.contains("empty_reason=Err(InvalidCall("),
        "{summary}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_function_reads_the_state_and_the_published_value_of_another_run() {
    let database = TestDatabase::create().await;
    let summary: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let target = started(
                app.start(Sleeper::call("t".to_owned())).await,
                "start the sleeper",
            );
            runtime.run_until_idle(100).await.expect("idle after start");
            let reader = started(
                app.start(Reader::call(target.run.id().to_string())).await,
                "start the reader",
            );
            runtime
                .run_until_idle(100)
                .await
                .expect("idle with the reader waiting");
            runtime
                .clock()
                .advance(Duration::from_secs(3_601))
                .await
                .expect("advance past the sleep");
            Ok(text_of(runtime, &reader.run).await)
        },
    )
    .await;
    let summary = summary.expect("scope");
    assert!(summary.contains("state=OPEN ACTIVE"), "{summary}");
    assert!(summary.contains("published:stage:t"), "{summary}");
    assert!(summary.contains("end=completed:t"), "{summary}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_function_signals_another_run_and_waits_for_the_reply() {
    let database = TestDatabase::create().await;
    let summary: Result<(String, String), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let greeter = started(
                app.start(Greeter::call("g".to_owned())).await,
                "start the greeter",
            );
            let by_key = text_of(runtime, &greeter.run).await;

            let receiver = started(
                app.start(Receiver::call("r".to_owned())).await,
                "start the receiver",
            );
            runtime
                .run_until_idle(100)
                .await
                .expect("idle with the receiver waiting");
            let pinger = started(
                app.start(Pinger::call(receiver.run.id().to_string())).await,
                "start the pinger",
            );
            let by_run = text_of(runtime, &pinger.run).await;
            Ok((by_key, by_run))
        },
    )
    .await;
    let (by_key, by_run) = summary.expect("scope");
    assert_eq!(by_key, "hello a|hello b|same_run=true");
    assert_eq!(by_run, "hello ping");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_keyed_send_of_a_body_to_a_named_queue_is_the_same_request_as_the_send_of_a_client() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let key = "resize-1".to_owned();
            let sender = started(
                app.start(SendsToBulk::call(key.clone())).await,
                "start the sender",
            );
            let sent_by_the_body = text_of(runtime, &sender.run).await;
            match app
                .send_keyed(Resize::call(1).queue(BULK), Once::keep(key, DAY))
                .await
            {
                KeyedSendOutcome::AlreadySent(again) => {
                    assert_eq!(again.run.id().to_string(), sent_by_the_body);
                    let state = app.state(&again.run).await.expect("a state");
                    assert_eq!(state.priority, 90, "the priority of the named queue");
                }
                other => panic!("the client makes the same request: {other:?}"),
            }
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}
