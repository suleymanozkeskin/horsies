//! Compile test: the future of a task body that awaits many app calls through nested async functions is `Send`
//! with the default `recursion_limit` (no `#![recursion_limit]` in this file). The call futures of the crate are
//! boxed `Send` futures, so the compiler proves `Send` for each layer in one step, not through the whole nest.
//!
//! The test needs no database: it only has to compile, and it runs one assertion on the proven bound.

use std::future::Future;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Execution, KeyedSendOutcome, NoError, NoWaitApp, Once, Queue, Retention,
    Retry, Task, TaskRunRef, TaskSpec,
};

const Q: Queue = Queue::new("depth.q", 5);

struct Leaf;

#[perennial::task]
impl Task for Leaf {
    const NAME: &'static str = "depth_leaf";
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q)
            .retry(Retry::none())
            .retention(Retention::days(1))
    }

    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

type LeafRun = TaskRunRef<String, String, NoError>;

async fn send_leaf(app: &NoWaitApp, key: &str) -> Result<Option<LeafRun>, AttemptStop<NoError>> {
    match app
        .send_keyed(
            Leaf::call(key.to_owned()),
            Once::keep(key.to_owned(), Duration::from_secs(60)),
        )
        .await
    {
        KeyedSendOutcome::Sent(sent) => Ok(Some(sent.run)),
        KeyedSendOutcome::AlreadySent(already) => Ok(Some(already.run)),
        KeyedSendOutcome::KeyConflict(_) => Ok(None),
        KeyedSendOutcome::NotSent(reason) => Err(reason.into()),
        KeyedSendOutcome::MaybeKeyedSent(maybe) => Err(maybe.into()),
    }
}

/// One layer of the nest: two calls, then the next layer.
macro_rules! layers {
    ($name:ident, $next:ident) => {
        async fn $name(app: &NoWaitApp, depth: u32) -> Result<u32, AttemptStop<NoError>> {
            let first = send_leaf(app, &format!("{}-a-{depth}", stringify!($name))).await?;
            let second = send_leaf(app, &format!("{}-b-{depth}", stringify!($name))).await?;
            let found = u32::from(first.is_some()) + u32::from(second.is_some());
            Ok(found + $next(app, depth + 1).await?)
        }
    };
}

async fn layer_last(app: &NoWaitApp, depth: u32) -> Result<u32, AttemptStop<NoError>> {
    let sent = send_leaf(app, &format!("last-{depth}")).await?;
    Ok(u32::from(sent.is_some()))
}

layers!(layer_12, layer_last);
layers!(layer_11, layer_12);
layers!(layer_10, layer_11);
layers!(layer_09, layer_10);
layers!(layer_08, layer_09);
layers!(layer_07, layer_08);
layers!(layer_06, layer_07);
layers!(layer_05, layer_06);
layers!(layer_04, layer_05);
layers!(layer_03, layer_04);
layers!(layer_02, layer_03);
layers!(layer_01, layer_02);

struct Deep;

#[perennial::task]
impl Task for Deep {
    const NAME: &'static str = "depth_deep";
    type Input = String;
    type Output = u32;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q)
            .retry(Retry::none())
            .retention(Retention::days(1))
    }

    async fn run(attempt: Attempt, _input: String) -> Result<u32, AttemptStop<NoError>> {
        layer_01(attempt.app(), 0).await
    }
}

fn is_send<F: Future + Send>(_: &F) {}

/// Names the bound: the future of the first layer is `Send`, and so is the future that `Deep::run` gives.
fn the_nested_future_is_send(app: &NoWaitApp, attempt: Attempt) {
    is_send(&layer_01(app, 0));
    is_send(&Deep::run(attempt, String::new()));
}

#[test]
fn a_task_body_with_deep_nested_calls_is_send_with_the_default_recursion_limit() {
    // The bound is checked when this file compiles. The function is named here so that it is used.
    let checked: fn(&NoWaitApp, Attempt) = the_nested_future_is_send;
    let _ = checked;
}
