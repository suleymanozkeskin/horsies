//! The end path of a task body in a child: the encode of the returned value
//! runs off the runtime worker (`async_end_path`) for an async body, and
//! stays on the thread of a blocking body (`blocking_end_path`). Both
//! macro paths are checked: `async_task_fn!` and `blocking_task_fn!`, and
//! `#[horsies::task]` and `#[horsies::blocking_task]`.
//!
//! A runtime with one worker thread runs a ticker task and the body. While
//! the `Serialize` implementation of the returned value sleeps, the ticker
//! ticks only when the worker handed its other tasks to another thread
//! (`block_in_place`).

use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use horsies_core::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, RawTaskResult};
use horsies_core::{RegisteredTask, TaskResult};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::end_path::plain_result;
use crate::{AppConfig, Horsies, TaskError};

/// The time that one `Serialize` call of a probe value sleeps.
const ENCODE_SLEEP: Duration = Duration::from_millis(300);
/// The time between two ticks of the ticker.
const TICK: Duration = Duration::from_millis(10);
/// The ticks that a ticker must make while a worker handed its tasks over:
/// the sleep is 30 ticks long, so a tenth of them is far under what a
/// ticker on another thread makes and far over what a blocked worker makes
/// (none).
const LEAST_TICKS_WHILE_HANDED_OVER: u64 = 3;
/// The time that the ticker gets to start before a body runs.
const TICKER_START: Duration = Duration::from_millis(60);

/// What a probe saw: the ticks of its ticker, and the ticks that came
/// during its last `Serialize` call.
struct Probe {
    ticks: AtomicU64,
    during_encode: AtomicU64,
}

impl Probe {
    const fn new() -> Self {
        Self {
            ticks: AtomicU64::new(0),
            during_encode: AtomicU64::new(0),
        }
    }
}

/// One probe per test, by the `ID` of its value type.
static PROBES: [Probe; 6] = [
    Probe::new(),
    Probe::new(),
    Probe::new(),
    Probe::new(),
    Probe::new(),
    Probe::new(),
];

/// A value that writes `1` after a sleep, and counts the ticks of the
/// probe `ID` during the sleep.
#[derive(Debug)]
struct SlowValue<const ID: usize>;

impl<const ID: usize> Serialize for SlowValue<ID> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let before = PROBES[ID].ticks.load(Ordering::Acquire);
        std::thread::sleep(ENCODE_SLEEP);
        let after = PROBES[ID].ticks.load(Ordering::Acquire);
        PROBES[ID]
            .during_encode
            .store(after.saturating_sub(before), Ordering::Release);
        serializer.serialize_u8(1)
    }
}

impl<'de, const ID: usize> Deserialize<'de> for SlowValue<ID> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let _one = u8::deserialize(deserializer)?;
        Ok(Self)
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Pair {
    a: i64,
    b: i64,
}

fn pair_input() -> Vec<u8> {
    serde_json::to_vec(&Pair { a: 1, b: 2 }).unwrap()
}

async fn slow_async_fn(_input: Pair) -> Result<SlowValue<0>, TaskError<Infallible>> {
    Ok(SlowValue)
}

#[allow(clippy::needless_pass_by_value)]
fn slow_blocking_fn(_input: Pair) -> Result<SlowValue<1>, TaskError<Infallible>> {
    Ok(SlowValue)
}

#[horsies::task("end_path_probe_async")]
async fn slow_async_attribute(a: i64) -> Result<SlowValue<2>, TaskError<Infallible>> {
    let _unused = a;
    Ok(SlowValue)
}

#[horsies::blocking_task("end_path_probe_blocking")]
fn slow_blocking_attribute(a: i64) -> Result<SlowValue<3>, TaskError<Infallible>> {
    let _unused = a;
    Ok(SlowValue)
}

#[horsies::task("end_path_probe_current_thread")]
async fn plain_async_attribute(a: i64) -> Result<i64, TaskError<Infallible>> {
    Ok(a)
}

/// The registered task `name` of an app that registered it with `register`.
fn registered(
    name: &str,
    register: impl FnOnce(&mut Horsies) -> Result<(), crate::HorsiesError>,
) -> RegisteredTask {
    let mut app = Horsies::new(AppConfig::from_database_url(
        "postgresql://localhost/horsies",
        crate::OutageTolerance::none(),
        crate::TEST_KEY_HORIZON,
    ))
    .expect("an app");
    register(&mut app).expect("the task registers");
    app.tasks().get(name).expect("the registered task").clone()
}

fn async_body_of(task: RegisteredTask) -> Arc<dyn AsyncTaskFn> {
    match task {
        RegisteredTask::Async { task, .. } => task,
        RegisteredTask::Blocking { .. } => panic!("an async task was expected"),
    }
}

fn blocking_body_of(task: RegisteredTask) -> Arc<dyn BlockingTaskFn> {
    match task {
        RegisteredTask::Blocking { task, .. } => task,
        RegisteredTask::Async { .. } => panic!("a blocking task was expected"),
    }
}

/// Start the ticker of probe `ID`, and give it time to run before the body
/// starts.
async fn started_ticker(id: usize) -> tokio::task::JoinHandle<()> {
    let ticker = tokio::spawn(async move {
        loop {
            tokio::time::sleep(TICK).await;
            let _earlier = PROBES[id].ticks.fetch_add(1, Ordering::AcqRel);
        }
    });
    tokio::time::sleep(TICKER_START).await;
    ticker
}

fn ticks_during_encode(id: usize) -> u64 {
    PROBES[id].during_encode.load(Ordering::Acquire)
}

fn assert_one(result: RawTaskResult) {
    match plain_result(result) {
        TaskResult::Ok(bytes) => assert_eq!(bytes, b"1"),
        TaskResult::Err(error) => panic!("the task failed: {error}"),
    }
}

/// An async body of `async_task_fn!` ends its result under `block_in_place`:
/// the ticker on the one worker thread ticks during the encode.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn the_encode_of_an_async_task_fn_runs_off_the_runtime_worker() {
    let RegisteredTask::Async { task, .. } = crate::async_task_fn!(slow_async_fn, Pair) else {
        panic!("async_task_fn! built a blocking task");
    };
    let ticker = started_ticker(0).await;
    let input = pair_input();
    let ended = tokio::spawn(async move { task.execute(&input).await })
        .await
        .expect("the body task ends");
    ticker.abort();
    assert_one(ended);
    assert!(
        ticks_during_encode(0) >= LEAST_TICKS_WHILE_HANDED_OVER,
        "the ticker made {} ticks during the encode",
        ticks_during_encode(0)
    );
}

/// The same for the task attribute on an `async fn`.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn the_encode_of_an_async_task_attribute_runs_off_the_runtime_worker() {
    let task = async_body_of(registered("end_path_probe_async", |app| {
        slow_async_attribute::register(app).map(|_function| ())
    }));
    let ticker = started_ticker(2).await;
    let input = serde_json::to_vec(&slow_async_attribute::Input { a: 1 }).unwrap();
    let ended = tokio::spawn(async move { task.execute(&input).await })
        .await
        .expect("the body task ends");
    ticker.abort();
    assert_one(ended);
    assert!(
        ticks_during_encode(2) >= LEAST_TICKS_WHILE_HANDED_OVER,
        "the ticker made {} ticks during the encode",
        ticks_during_encode(2)
    );
}

/// A blocking body of `blocking_task_fn!` ends its result on its own
/// thread: no `block_in_place`, so the ticker of a worker that runs the
/// call makes no tick during the encode. The result is the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn the_encode_of_a_blocking_task_fn_does_not_hand_over_the_worker() {
    let RegisteredTask::Blocking { task, .. } = crate::blocking_task_fn!(slow_blocking_fn, Pair)
    else {
        panic!("blocking_task_fn! built an async task");
    };
    let ticker = started_ticker(1).await;
    let input = pair_input();
    let ended = tokio::spawn(async move { task.execute(&input) })
        .await
        .expect("the body task ends");
    ticker.abort();
    assert_one(ended);
    assert_eq!(ticks_during_encode(1), 0);
}

/// The same for the attribute on a blocking `fn`.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn the_encode_of_a_blocking_task_attribute_does_not_hand_over_the_worker() {
    let task = blocking_body_of(registered("end_path_probe_blocking", |app| {
        slow_blocking_attribute::register(app).map(|_function| ())
    }));
    let ticker = started_ticker(3).await;
    let input = serde_json::to_vec(&slow_blocking_attribute::Input { a: 1 }).unwrap();
    let ended = tokio::spawn(async move { task.execute(&input) })
        .await
        .expect("the body task ends");
    ticker.abort();
    assert_one(ended);
    assert_eq!(ticks_during_encode(3), 0);
}

/// A body polled on a current-thread runtime (`#[tokio::test]`) gives its
/// result: `block_in_place` would panic there, so the end path runs in
/// place.
#[tokio::test]
async fn an_async_task_fn_polled_on_a_current_thread_runtime_returns_its_result() {
    async fn add(input: Pair) -> Result<i64, TaskError<Infallible>> {
        Ok(input.a + input.b)
    }
    let RegisteredTask::Async { task, .. } = crate::async_task_fn!(add, Pair) else {
        panic!("async_task_fn! built a blocking task");
    };
    match plain_result(task.execute(&pair_input()).await) {
        TaskResult::Ok(bytes) => assert_eq!(bytes, b"3"),
        TaskResult::Err(error) => panic!("the task failed: {error}"),
    }
}

/// The same for the task attribute.
#[tokio::test]
async fn an_async_task_attribute_polled_on_a_current_thread_runtime_returns_its_result() {
    let task = async_body_of(registered("end_path_probe_current_thread", |app| {
        plain_async_attribute::register(app).map(|_function| ())
    }));
    let input = serde_json::to_vec(&plain_async_attribute::Input { a: 4 }).unwrap();
    match plain_result(task.execute(&input).await) {
        TaskResult::Ok(bytes) => assert_eq!(bytes, b"4"),
        TaskResult::Err(error) => panic!("the task failed: {error}"),
    }
}
