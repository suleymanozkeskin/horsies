//! End-to-end PostgreSQL tests (`TestRuntime`) of the members of an object in a user value. The members keep the order
//! that the value gives them, on each path. A `HashMap` reads back as the same map from an output and from a published
//! value. A body that builds an ordered map again at each replay makes the same calls, and a second send of an equal
//! ordered map with the same key is the same send.
//!
//! Each test makes its own database (`horsies_test_support::database::TestDatabase`) and drops it at the end.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use horsies::{
    AttemptStop, BoundedWaitAnswer, ChildAtParentEnd, Definitions, DurableFunction,
    DurableFunctionSpec, Execution, KeyedSendOutcome, NoError, Once, PublishedReadAnswer,
    PublishedValue, ReplyWaitAnswer, RunDeadline, RunStop, SendOutcome, Signal, SignalOutcome,
    StartOutcome, Task, TaskSpec, TestRuntime, TestRuntimeReason, TestSettings, WaitAnswer,
    WorkflowContext,
};
use horsies_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

const SECOND: Duration = Duration::from_secs(1);
const HOUR: Duration = Duration::from_secs(3_600);
const DAY: Duration = Duration::from_secs(86_400);

/// The points of each player, the best player first. It is written as an object, and the order of its members is a part
/// of the value.
#[derive(Debug, Clone, PartialEq)]
struct Ranking(Vec<(String, i64)>);

impl Serialize for Ranking {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(player, points)| (player, points)))
    }
}

impl<'de> Deserialize<'de> for Ranking {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Members;

        impl<'de> serde::de::Visitor<'de> for Members {
            type Value = Ranking;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an object with the points of each player")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut members: A,
            ) -> Result<Ranking, A::Error> {
                let mut pairs = Vec::new();
                while let Some(pair) = members.next_entry()? {
                    pairs.push(pair);
                }
                Ok(Ranking(pairs))
            }
        }

        deserializer.deserialize_map(Members)
    }
}

const RANKING: PublishedValue<Ranking> = PublishedValue::new("maps_ranking");
const CORRECTION: Signal<Ranking, Ranking> = Signal::new("maps_correction", 8);

/// A ranking whose members are not in the order of their names, and not in the opposite order.
fn ranking() -> Ranking {
    Ranking(
        [("mia", 9), ("zoe", 7), ("adam", 3), ("noah", 1)]
            .map(|(player, points)| (player.to_owned(), points))
            .to_vec(),
    )
}

/// Gives its input back.
struct Returns;

#[horsies::task]
impl Task for Returns {
    const NAME: &'static str = "maps_returns";
    type Input = Ranking;
    type Output = Ranking;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(
        _attempt: horsies::Attempt,
        input: Ranking,
    ) -> Result<Ranking, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// Sends its input along each path of a body, and gives each value that it read with the name of its path.
struct Board;

#[horsies::workflow]
impl DurableFunction for Board {
    const NAME: &'static str = "maps_board";
    const VERSION: u16 = 1;
    type Input = Ranking;
    type Output = Vec<(String, Ranking)>;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .publish(RANKING)
            .signal(CORRECTION)
    }

    async fn run(ctx: WorkflowContext, input: Ranking) -> Result<Self::Output, RunStop<NoError>> {
        let of_step = ctx.run_step(Returns::step_call(input.clone())).await?;
        let to_record = input.clone();
        let recorded = ctx.record(move || to_record).await?;
        ctx.publish(RANKING, input.clone()).await;
        let mut read = vec![
            ("the output of a step".to_owned(), of_step),
            ("a recorded value".to_owned(), recorded),
        ];
        match ctx.wait(CORRECTION.arrival(), DAY).await {
            BoundedWaitAnswer::Member(received) => {
                ctx.reply(&received, input.clone()).await;
                read.push(("a signal".to_owned(), received.payload));
            }
            BoundedWaitAnswer::TimeReached(_) => {}
        }
        read.push(("the input of a run".to_owned(), input));
        Ok(read)
    }
}

const TALLY: PublishedValue<HashMap<String, i64>> = PublishedValue::new("maps_tally");

fn tally() -> HashMap<String, i64> {
    (0..24)
        .map(|number| (format!("item-{number}"), number))
        .collect()
}

/// Publishes a hash map and returns one.
struct Tallies;

#[horsies::task]
impl Task for Tallies {
    const NAME: &'static str = "maps_tallies";
    type Input = i64;
    type Output = HashMap<String, i64>;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).publish(TALLY)
    }

    async fn run(
        attempt: horsies::Attempt,
        _input: i64,
    ) -> Result<HashMap<String, i64>, AttemptStop<NoError>> {
        attempt.publish(TALLY, tally()).await;
        Ok(tally())
    }
}

/// The stock of each item. The map is in a struct with other fields, as in a real input.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Stock {
    warehouse: String,
    items: BTreeMap<String, i64>,
}

const STOCK: PublishedValue<Stock> = PublishedValue::new("maps_stock");
const RESTOCK: Signal<Stock, Stock> = Signal::new("maps_restock", 8);

/// The same stock, in a new map.
fn stock() -> Stock {
    Stock {
        warehouse: "north".to_owned(),
        items: (0..24)
            .map(|number| (format!("item-{number}"), number))
            .collect(),
    }
}

struct Count;

#[horsies::task]
impl Task for Count {
    const NAME: &'static str = "maps_count";
    type Input = Stock;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: horsies::Attempt, input: Stock) -> Result<i64, AttemptStop<NoError>> {
        Ok(input.items.values().sum())
    }
}

struct CountInAChild;

#[horsies::workflow]
impl DurableFunction for CountInAChild {
    const NAME: &'static str = "maps_count_in_a_child";
    const VERSION: u16 = 1;
    type Input = Stock;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(_ctx: WorkflowContext, input: Stock) -> Result<i64, RunStop<NoError>> {
        Ok(input.items.values().sum())
    }
}

/// Takes one restock and replies with the stock that it knows.
struct Shelf;

#[horsies::workflow]
impl DurableFunction for Shelf {
    const NAME: &'static str = "maps_shelf";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline).signal(RESTOCK)
    }

    async fn run(ctx: WorkflowContext, _input: i64) -> Result<i64, RunStop<NoError>> {
        match ctx.wait(RESTOCK.arrival(), DAY).await {
            BoundedWaitAnswer::Member(received) => {
                ctx.reply(&received, stock()).await;
                ctx.sleep(HOUR).await;
                Ok(received.payload.items.values().sum())
            }
            BoundedWaitAnswer::TimeReached(_) => Ok(0),
        }
    }
}

/// The call that a run of `CallsWithAMap` makes with a stock that it builds at each replay.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
enum MapCall {
    RunStep,
    StartStep,
    RunInlineStep,
    RunChild,
    StartChild,
    Send,
    Start,
    Publish,
    /// A signal to the run of this id.
    Signal(String),
}

/// Makes the call that its input names, then sleeps. The wake-up after the sleep makes the call again from the body.
struct CallsWithAMap;

#[horsies::workflow]
impl DurableFunction for CallsWithAMap {
    const NAME: &'static str = "maps_calls_with_a_map";
    const VERSION: u16 = 1;
    type Input = MapCall;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .publish(STOCK)
            .other_target(Shelf::definition())
    }

    async fn run(ctx: WorkflowContext, input: MapCall) -> Result<String, RunStop<NoError>> {
        match input {
            MapCall::RunStep => {
                let _count = ctx.run_step(Count::step_call(stock())).await?;
            }
            MapCall::StartStep => {
                let count = ctx.start_step(Count::step_call(stock())).await;
                let (_count,) = ctx.wait_all((count,)).await;
            }
            MapCall::RunInlineStep => {
                let _count = ctx.run_inline_step(Count::inline_call(stock())).await?;
            }
            MapCall::RunChild => {
                let _count = ctx.run_child(CountInAChild::child_call(stock())).await?;
            }
            MapCall::StartChild => {
                let count = ctx
                    .start_child(CountInAChild::child_call(stock()), ChildAtParentEnd::Cancel)
                    .await;
                let (_count,) = ctx.wait_all((count,)).await;
            }
            MapCall::Send => {
                let _sent = ctx.send(Count::call(stock())).await?;
            }
            MapCall::Start => {
                let _started = ctx.start(CountInAChild::call(stock())).await?;
            }
            MapCall::Publish => ctx.publish(STOCK, stock()).await,
            MapCall::Signal(id) => {
                let shelf = Shelf::ref_of(id.parse().expect("a workflow run id"));
                let _signaled = ctx.signal(&shelf, RESTOCK.with(stock())).await?;
            }
        }
        ctx.sleep(HOUR).await;
        Ok("made the same call again".to_owned())
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Returns>()
        .task::<Tallies>()
        .task::<Count>()
        .durable_function::<Board>()
        .durable_function::<CountInAChild>()
        .durable_function::<Shelf>()
        .durable_function::<CallsWithAMap>()
}

fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: StartOutcome<R, N, M>,
) -> R {
    match outcome {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start did not start: {other:?}"),
    }
}

fn sent<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: SendOutcome<R, N, M>,
) -> R {
    match outcome {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the send did not send: {other:?}"),
    }
}

async fn idle(runtime: &TestRuntime) {
    let _steps = runtime.run_until_idle(500).await.expect("idle");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_members_of_an_object_keep_the_order_of_the_value_on_each_path() {
    let database = TestDatabase::create().await;
    let answer: Result<Vec<(String, Ranking)>, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let task = sent(app.send(Returns::call(ranking())).await);
            let board = started(app.start(Board::call(ranking())).await);
            idle(runtime).await;
            let signaled = match app.signal(&board, CORRECTION.with(ranking())).await {
                SignalOutcome::Signaled(signaled) => signaled,
                other => panic!("the signal is sent: {other:?}"),
            };
            idle(runtime).await;

            let mut read = match app.wait(&board, SECOND).await {
                Ok(WaitAnswer::Completed(read)) => read,
                other => panic!("the board completes: {other:?}"),
            };
            match app.wait(&task, SECOND).await {
                Ok(WaitAnswer::Completed(output)) => {
                    read.push(("the output of a task run".to_owned(), output));
                }
                other => panic!("the task run completes: {other:?}"),
            }
            match app.published(&board, RANKING).await {
                Ok(PublishedReadAnswer::Published(value)) => {
                    read.push(("a published value".to_owned(), value));
                }
                other => panic!("the board publishes: {other:?}"),
            }
            match app.wait_reply(&signaled, SECOND).await {
                Ok(ReplyWaitAnswer::Replied(value)) => read.push(("a reply".to_owned(), value)),
                other => panic!("the board replies: {other:?}"),
            }
            Ok(read)
        },
    )
    .await;
    let read = answer.expect("scope");
    assert_eq!(read.len(), 7, "{read:?}");
    for (path, value) in &read {
        assert_eq!(*value, ranking(), "{path}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hash_map_reads_back_as_the_same_map_from_an_output_and_a_published_value() {
    let database = TestDatabase::create().await;
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let run = sent(app.send(Tallies::call(1)).await);
            idle(runtime).await;
            match app.wait(&run, SECOND).await {
                Ok(WaitAnswer::Completed(output)) => assert_eq!(output, tally()),
                other => panic!("the task run completes: {other:?}"),
            }
            match app.published(&run, TALLY).await {
                Ok(PublishedReadAnswer::Published(value)) => assert_eq!(value, tally()),
                other => panic!("the attempt publishes: {other:?}"),
            }
            Ok(())
        },
    )
    .await;
    answer.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_builds_an_ordered_map_again_at_each_replay_makes_the_same_calls() {
    let database = TestDatabase::create().await;
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let shelf = started(runtime.app().start(Shelf::call(1)).await);
            idle(runtime).await;
            let mut runs = Vec::new();
            for call in [
                MapCall::RunStep,
                MapCall::StartStep,
                MapCall::RunInlineStep,
                MapCall::RunChild,
                MapCall::StartChild,
                MapCall::Send,
                MapCall::Start,
                MapCall::Publish,
                MapCall::Signal(shelf.id().to_string()),
            ] {
                let run = started(runtime.app().start(CallsWithAMap::call(call.clone())).await);
                runs.push((format!("{call:?}"), run));
            }
            idle(runtime).await;
            let _now = runtime.clock().advance(HOUR).await.expect("advance");
            idle(runtime).await;

            let mut found = Vec::new();
            for (call, run) in &runs {
                let state = runtime.app().state(run).await.expect("a state").state;
                found.push(format!("{call}: {state}"));
            }
            let state = runtime.app().state(&shelf).await.expect("a state").state;
            found.push(format!("the reply: {state}"));
            assert!(
                found.iter().all(|line| line.ends_with("ENDED COMPLETED")),
                "{found:#?}"
            );
            Ok(())
        },
    )
    .await;
    answer.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_send_of_an_equal_ordered_map_with_the_same_key_is_the_same_send() {
    let database = TestDatabase::create().await;
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let send = async || {
                runtime
                    .app()
                    .send_keyed(Count::call(stock()), Once::keep("stock-1".to_owned(), DAY))
                    .await
            };
            let first = match send().await {
                KeyedSendOutcome::Sent(sent) => sent,
                other => panic!("the first send: {other:?}"),
            };
            match send().await {
                KeyedSendOutcome::Sent(again) => {
                    assert!(again.already_sent, "{again:?}");
                    assert_eq!(again.run.id(), first.run.id());
                }
                other => panic!("the same send again: {other:?}"),
            }
            idle(runtime).await;
            match runtime.app().wait(&first.run, Duration::from_secs(1)).await {
                Ok(WaitAnswer::Completed(count)) => assert_eq!(count, 276),
                other => panic!("the task run: {other:?}"),
            }
            Ok(())
        },
    )
    .await;
    answer.expect("scope");
}
