//! Tasks of the second-set live tests: quick tasks of each seat kind, and tasks that leave work after their body
//! returns.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Execution, NoError, Retention, Task,
    TaskSpec, blocking,
};
use perennial_core::host::current_run;
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;
use crate::markers;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeftInput {
    pub label: String,
}

/// Append one line of left work to the `left` marker file.
fn note_left(label: &str, text: &str) {
    markers::append_line("left", &format!("{label}:{text}"))
        .expect("the left-work task appends its marker line");
}

/// The wall clock in seconds since 1970, with microseconds.
fn unix_seconds() -> String {
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs_f64())
        .unwrap_or(0.0);
    format!("{seconds:.6}")
}

pub struct QuickIsolated;
#[perennial::task]
impl Task for QuickIsolated {
    const NAME: &'static str = "e2e_quick_isolated";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(1))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input + 1)
    }
}

pub struct QuickShared;
#[perennial::task]
impl Task for QuickShared {
    const NAME: &'static str = "e2e_quick_shared";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(1))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input + 1)
    }
}

pub struct QuickThread;
#[perennial::task]
impl BlockingTask for QuickThread {
    const NAME: &'static str = "e2e_quick_thread";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    fn run(_attempt: blocking::Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input + 1)
    }
}

async fn ends_within_grace(
    attempt: Attempt,
    input: LeftInput,
) -> Result<String, AttemptStop<NoError>> {
    let work_label = input.label;
    let _work = attempt
        .spawn("later", async move {
            tokio::time::sleep(Duration::from_millis(800)).await;
            note_left(&work_label, "left_done");
        })
        .expect("the body starts work in its run");
    Ok("returned".to_owned())
}

async fn starts_more_in_grace(
    attempt: Attempt,
    input: LeftInput,
) -> Result<String, AttemptStop<NoError>> {
    let outer_label = input.label;
    let attempt = Arc::new(attempt);
    let of_the_work = Arc::clone(&attempt);
    let _work = attempt
        .spawn("outer", async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let inner_label = outer_label.clone();
            let _inner = of_the_work
                .spawn("inner", async move {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    note_left(&inner_label, "inner_done");
                })
                .expect("work of the run starts more work");
            note_left(&outer_label, "outer_done");
        })
        .expect("the body starts work in its run");
    Ok("returned".to_owned())
}

async fn alive_after_grace(
    attempt: Attempt,
    input: LeftInput,
) -> Result<String, AttemptStop<NoError>> {
    struct NoteDrop(String);
    impl Drop for NoteDrop {
        fn drop(&mut self) {
            note_left(&self.0, &format!("saw_cancel:{}", unix_seconds()));
        }
    }
    let work_label = input.label.clone();
    let _work = attempt
        .spawn("forever", async move {
            let _guard = NoteDrop(work_label);
            tokio::time::sleep(Duration::from_secs(60)).await;
        })
        .expect("the body starts work in its run");
    note_left(&input.label, &format!("returned:{}", unix_seconds()));
    Ok("returned".to_owned())
}

async fn swallows_every_cancel(input: LeftInput) -> Result<String, AttemptStop<NoError>> {
    let handle = current_run().expect("an async body takes the run handle");
    let work = handle
        .register_host_work("stubborn")
        .expect("an open run takes host work");
    let label = input.label;
    let _host = tokio::spawn(async move {
        let mut seen = 0_u32;
        loop {
            seen = work.stop_round_after(seen).await;
            note_left(&label, &format!("swallowed:{}", unix_seconds()));
        }
    });
    Ok("returned".to_owned())
}

async fn past_the_deadline(
    attempt: Attempt,
    input: LeftInput,
) -> Result<String, AttemptStop<NoError>> {
    let work_label = input.label;
    let _work = attempt
        .spawn("later", async move {
            tokio::time::sleep(Duration::from_millis(1_600)).await;
            note_left(&work_label, "left_done");
        })
        .expect("the body starts work in its run");
    tokio::time::sleep(Duration::from_millis(200)).await;
    Ok("returned".to_owned())
}

pub struct LeftEndsWithinGraceShared;
#[perennial::task]
impl Task for LeftEndsWithinGraceShared {
    const NAME: &'static str = "e2e_left_ends_within_grace_shared";
    type Input = LeftInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: LeftInput) -> Result<String, AttemptStop<NoError>> {
        ends_within_grace(attempt, input).await
    }
}

pub struct LeftEndsWithinGraceIsolated;
#[perennial::task]
impl Task for LeftEndsWithinGraceIsolated {
    const NAME: &'static str = "e2e_left_ends_within_grace_isolated";
    type Input = LeftInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(10))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: LeftInput) -> Result<String, AttemptStop<NoError>> {
        ends_within_grace(attempt, input).await
    }
}

pub struct LeftStartsMoreInGraceShared;
#[perennial::task]
impl Task for LeftStartsMoreInGraceShared {
    const NAME: &'static str = "e2e_left_starts_more_in_grace_shared";
    type Input = LeftInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(3))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: LeftInput) -> Result<String, AttemptStop<NoError>> {
        starts_more_in_grace(attempt, input).await
    }
}

pub struct LeftStartsMoreInGraceIsolated;
#[perennial::task]
impl Task for LeftStartsMoreInGraceIsolated {
    const NAME: &'static str = "e2e_left_starts_more_in_grace_isolated";
    type Input = LeftInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(10))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(3))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: LeftInput) -> Result<String, AttemptStop<NoError>> {
        starts_more_in_grace(attempt, input).await
    }
}

pub struct LeftAliveAfterGraceShared;
#[perennial::task]
impl Task for LeftAliveAfterGraceShared {
    const NAME: &'static str = "e2e_left_alive_after_grace_shared";
    type Input = LeftInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(1))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: LeftInput) -> Result<String, AttemptStop<NoError>> {
        alive_after_grace(attempt, input).await
    }
}

pub struct LeftAliveAfterGraceIsolated;
#[perennial::task]
impl Task for LeftAliveAfterGraceIsolated {
    const NAME: &'static str = "e2e_left_alive_after_grace_isolated";
    type Input = LeftInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(10))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(1))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: LeftInput) -> Result<String, AttemptStop<NoError>> {
        alive_after_grace(attempt, input).await
    }
}

pub struct LeftSwallowsEveryCancelShared;
#[perennial::task]
impl Task for LeftSwallowsEveryCancelShared {
    const NAME: &'static str = "e2e_left_swallows_every_cancel_shared";
    type Input = LeftInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(1))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: LeftInput) -> Result<String, AttemptStop<NoError>> {
        swallows_every_cancel(input).await
    }
}

pub struct LeftSwallowsEveryCancelIsolated;
#[perennial::task]
impl Task for LeftSwallowsEveryCancelIsolated {
    const NAME: &'static str = "e2e_left_swallows_every_cancel_isolated";
    type Input = LeftInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(10))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(1))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: LeftInput) -> Result<String, AttemptStop<NoError>> {
        swallows_every_cancel(input).await
    }
}

pub struct LeftPastTheDeadlineShared;
#[perennial::task]
impl Task for LeftPastTheDeadlineShared {
    const NAME: &'static str = "e2e_left_past_the_deadline_shared";
    type Input = LeftInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(1))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(3))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: LeftInput) -> Result<String, AttemptStop<NoError>> {
        past_the_deadline(attempt, input).await
    }
}

pub struct LeftPastTheDeadlineIsolated;
#[perennial::task]
impl Task for LeftPastTheDeadlineIsolated {
    const NAME: &'static str = "e2e_left_past_the_deadline_isolated";
    type Input = LeftInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(1))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(3))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: LeftInput) -> Result<String, AttemptStop<NoError>> {
        past_the_deadline(attempt, input).await
    }
}
