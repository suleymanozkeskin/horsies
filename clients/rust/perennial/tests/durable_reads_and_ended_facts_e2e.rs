//! End-to-end PostgreSQL tests (`TestRuntime`) of the durable reads of another run: `WorkflowContext::state`,
//! `ChangeOf::state`, `ChangeOf::state_after`, `ChangeOf::published` and the ended facts (`ended_at`, cancel cause,
//! deadline cause) of `ChangeOf::end`.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use perennial::{
    BoundedWaitAnswer, ChangeOf, Definitions, DurableFunction, DurableFunctionSpec, Execution,
    NoError, PublishedValue, PublishedWaitAnswer, RunEndAnswer, RunStop, RunningSteps, StepError,
    TestRuntime, TestSettings, WaitAnswer, WorkflowContext, WorkflowRunId, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;

/// The start that committed; any other outcome fails the test with its facts.
fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: perennial::StartOutcome<R, N, M>,
    what: &str,
) -> perennial::Started<R> {
    match outcome {
        perennial::StartOutcome::Started(started) => started,
        other => panic!("{what}: {other:?}"),
    }
}

const DAY: Duration = Duration::from_secs(86_400);

struct Sleeper;

#[perennial::workflow]
impl DurableFunction for Sleeper {
    const NAME: &'static str = "reads_sleeper";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY)
    }
    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        ctx.sleep(Duration::from_secs(3_600)).await;
        Ok(input)
    }
}

/// Reads the state of the run that its input names, then the end of that run. Its output is the facts, as text.
struct Watcher;

#[perennial::workflow]
impl DurableFunction for Watcher {
    const NAME: &'static str = "reads_watcher";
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
        let read = ctx.state(&target).await.expect("recorded state read");
        let first = ctx.wait(ChangeOf::state(&target), DAY).await;
        let BoundedWaitAnswer::Member(Ok(seen)) = first else {
            return Ok(format!("state wait gave {first:?}"));
        };
        let next = ctx
            .wait(ChangeOf::state_after(&target, seen.token.clone()), DAY)
            .await;
        let BoundedWaitAnswer::Member(Ok(changed)) = next else {
            return Ok(format!("state_after wait gave {next:?}"));
        };
        let end = ctx.wait(ChangeOf::end(&target), DAY).await;
        let ended = match end {
            BoundedWaitAnswer::Member(Ok(RunEndAnswer::Ended(Err(StepError::NotCompleted(
                not_completed,
            ))))) => {
                format!(
                    "{:?} ended_at_after_epoch={}",
                    not_completed.reason,
                    ended_at_of(&not_completed.reason)
                )
            }
            other => format!("end wait gave {other:?}"),
        };
        Ok(format!(
            "read={} first={} skipped_first={} changed={} skipped_changed={} end={ended}",
            read.state, seen.value.state, seen.skipped, changed.value.state, changed.skipped,
        ))
    }
}

/// Whether the end reason names an instant after the epoch (the `ended_at` fact of the end).
fn ended_at_of(reason: &perennial::sets::DurableRunEndReason) -> bool {
    match reason {
        perennial::sets::DurableRunEndReason::Cancelled(cancelled) => {
            cancelled.ended_at.timestamp() > 0
        }
        perennial::sets::DurableRunEndReason::DeadlinePassed(passed) => {
            passed.ended_at.timestamp() > 0
        }
        perennial::sets::DurableRunEndReason::BuiltInFailure(failure) => {
            failure.ended_at.timestamp() > 0
        }
        perennial::sets::DurableRunEndReason::FailedOutcomeReturned(returned) => {
            returned.ended_at.timestamp() > 0
        }
    }
}

const STAGE: PublishedValue<String> = PublishedValue::new("reads_stage");

/// Publishes three stages, then sleeps.
struct Publisher;

#[perennial::workflow]
impl DurableFunction for Publisher {
    const NAME: &'static str = "reads_publisher";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).publish(STAGE)
    }
    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        ctx.publish(STAGE, "first".to_owned()).await;
        ctx.publish(STAGE, "second".to_owned()).await;
        ctx.publish(STAGE, "third".to_owned()).await;
        ctx.sleep(Duration::from_secs(3_600)).await;
        Ok(input)
    }
}

/// Waits, with no token, for the stage of the run that its input names. Its output is what the wait saw, as text.
struct StageWatcher;

#[perennial::workflow]
impl DurableFunction for StageWatcher {
    const NAME: &'static str = "reads_stage_watcher";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).other_target(Publisher::definition())
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let id: WorkflowRunId = input.parse().expect("the input names a workflow run");
        let target = Publisher::ref_of(id);
        match ctx.wait(ChangeOf::published(&target, STAGE), DAY).await {
            BoundedWaitAnswer::Member(Ok(seen)) => {
                Ok(format!("{} skipped={}", seen.value, seen.skipped))
            }
            other => Ok(format!("the wait gave {other:?}")),
        }
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .durable_function::<Sleeper>()
        .durable_function::<Watcher>()
        .durable_function::<Publisher>()
        .durable_function::<StageWatcher>()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_function_reads_the_state_and_the_cancelled_end_of_another_run() {
    let database = TestDatabase::create().await;
    let summary: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let target = started(app.start(Sleeper::call(1)).await, "start the sleeper");
            let watcher = started(
                app.start(Watcher::call(target.run.id().to_string())).await,
                "start the watcher",
            );
            runtime.run_until_idle(100).await.expect("idle after start");

            let cancelled = app
                .cancel(
                    &target.run,
                    RunningSteps::StopRunningSteps,
                    "cancel for the read",
                )
                .await;
            if !matches!(
                cancelled,
                perennial::CommandOutcome::Applied { .. }
                    | perennial::CommandOutcome::AlreadyInTargetState
            ) {
                panic!("cancel failed: {cancelled:?}");
            }
            runtime
                .run_until_idle(100)
                .await
                .expect("idle after cancel");

            match app
                .wait(&watcher.run, Duration::from_secs(5))
                .await
                .expect("the watcher completes")
            {
                WaitAnswer::Completed(summary) => Ok(summary),
                WaitAnswer::StillOpen(open) => panic!("the watcher is still open: {open:?}"),
            }
        },
    )
    .await;
    let summary = summary.expect("scope");
    assert!(summary.contains("read=OPEN ACTIVE"), "{summary}");
    assert!(summary.contains("first=OPEN ACTIVE"), "{summary}");
    assert!(summary.contains("skipped_first=0"), "{summary}");
    assert!(
        summary.contains("changed=OPEN ENDING") || summary.contains("changed=ENDED"),
        "{summary}"
    );
    assert!(
        summary.contains("end=Cancelled(") && summary.contains("CancelledByOperator"),
        "{summary}"
    );
    assert!(summary.contains("ended_at_after_epoch=true"), "{summary}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_function_reads_the_deadline_end_of_another_run() {
    let database = TestDatabase::create().await;
    let summary: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let target = started(
                app.start(
                    Sleeper::call(2)
                        .deadline(perennial::RunDeadline::After(Duration::from_secs(600))),
                )
                .await,
                "start the sleeper",
            );
            let watcher = started(
                app.start(Watcher::call(target.run.id().to_string())).await,
                "start the watcher",
            );
            runtime.run_until_idle(100).await.expect("idle after start");

            runtime
                .clock()
                .advance(Duration::from_secs(601))
                .await
                .expect("advance past the deadline");
            runtime
                .run_until_idle(100)
                .await
                .expect("idle after deadline");

            match app
                .wait(&watcher.run, Duration::from_secs(5))
                .await
                .expect("the watcher completes")
            {
                WaitAnswer::Completed(summary) => Ok(summary),
                WaitAnswer::StillOpen(open) => panic!("the watcher is still open: {open:?}"),
            }
        },
    )
    .await;
    let summary = summary.expect("scope");
    assert!(
        summary.contains("end=DeadlinePassed(") && summary.contains("WorkflowRunDeadlinePassed"),
        "{summary}"
    );
    assert!(summary.contains("ended_at_after_epoch=true"), "{summary}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_with_no_token_for_a_published_value_counts_no_skipped_change() {
    let database = TestDatabase::create().await;
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let app = runtime.app();
            let target = started(app.start(Publisher::call(1)).await, "start the publisher");
            runtime
                .run_until_idle(100)
                .await
                .expect("idle after three stages");
            let watcher = started(
                app.start(StageWatcher::call(target.run.id().to_string()))
                    .await,
                "start the watcher",
            );
            runtime
                .run_until_idle(100)
                .await
                .expect("idle after the wait");

            let in_a_client = match app
                .wait_published(&target.run, STAGE, Duration::from_secs(5))
                .await
            {
                Ok(PublishedWaitAnswer::Seen(seen)) => {
                    format!("{} skipped={}", seen.value, seen.skipped)
                }
                other => panic!("the client saw no stage: {other:?}"),
            };
            let in_a_body = match app.wait(&watcher.run, Duration::from_secs(5)).await {
                Ok(WaitAnswer::Completed(seen)) => seen,
                other => panic!("the watcher did not complete: {other:?}"),
            };
            assert_eq!(in_a_client, "third skipped=0");
            assert_eq!(in_a_body, in_a_client);
            Ok(())
        },
    )
    .await;
    answer.expect("scope");
}
