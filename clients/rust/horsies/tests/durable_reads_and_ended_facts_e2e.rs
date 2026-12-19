//! End-to-end PostgreSQL tests (`TestRuntime`) of the durable reads of another run: `WorkflowContext::state`,
//! `ChangeOf::state`, `ChangeOf::state_after` and the ended facts (`ended_at`, cancel cause, deadline cause) of
//! `ChangeOf::end`.
//!
//! Each test makes its own database named with the prefix of `HORSIES_TEST_DATABASE_PREFIX` (default `horsies_l3m_`) and drops it at the end.

use std::time::Duration;

use horsies::{
    ChangeOf, Definitions, DurableFunction, DurableFunctionSpec, Execution, FirstOf1, NoError,
    RunEndAnswer, RunStop, RunningSteps, StepError, TestRuntime, TestRuntimeReason, TestSettings,
    WaitAnswer, WorkflowContext, WorkflowRunId,
};

/// The start that committed; any other outcome fails the test with its facts.
fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: horsies::StartOutcome<R, N, M>,
    what: &str,
) -> horsies::Started<R> {
    match outcome {
        horsies::StartOutcome::Started(started) => started,
        other => panic!("{what}: {other:?}"),
    }
}

const PSQL: &str = "/Applications/Postgres.app/Contents/Versions/18/bin/psql";
const DAY: Duration = Duration::from_secs(86_400);

/// A scratch database of one test; dropped when it goes out of scope.
struct ScratchDatabase {
    admin_url: String,
    name: String,
    url: String,
}

impl ScratchDatabase {
    fn create(suffix: &str) -> ScratchDatabase {
        let admin_url = std::env::var("HORSIES_TEST_DATABASE_URL")
            .expect("HORSIES_TEST_DATABASE_URL must be set");
        let prefix = std::env::var("HORSIES_TEST_DATABASE_PREFIX")
            .unwrap_or_else(|_| "horsies_l3m_".to_owned());
        let name = format!("{prefix}{suffix}");
        let (server, _) = admin_url
            .rsplit_once('/')
            .expect("the URL ends with a database name");
        let scratch = ScratchDatabase {
            url: format!("{server}/{name}"),
            admin_url,
            name,
        };
        scratch.statement(&format!("DROP DATABASE IF EXISTS {}", scratch.name));
        scratch.statement(&format!("CREATE DATABASE {}", scratch.name));
        scratch
    }

    fn statement(&self, sql: &str) {
        let status = std::process::Command::new(PSQL)
            .args([self.admin_url.as_str(), "-v", "ON_ERROR_STOP=1", "-qc", sql])
            .status()
            .expect("psql starts");
        assert!(status.success(), "{sql} failed");
    }
}

impl Drop for ScratchDatabase {
    fn drop(&mut self) {
        self.statement(&format!("DROP DATABASE IF EXISTS {}", self.name));
    }
}

struct Sleeper;

#[horsies::workflow]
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

#[horsies::workflow]
impl DurableFunction for Watcher {
    const NAME: &'static str = "reads_watcher";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).waits_on(Sleeper::definition())
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let id: WorkflowRunId = input.parse().expect("the input names a workflow run");
        let target = Sleeper::ref_of(id);
        let read = ctx.state(&target).await.expect("recorded state read");
        let first = ctx.wait_first((ChangeOf::state(&target),), DAY).await;
        let FirstOf1::First(Ok(seen)) = first else {
            return Ok(format!("state wait gave {first:?}"));
        };
        let next = ctx
            .wait_first((ChangeOf::state_after(&target, seen.token.clone()),), DAY)
            .await;
        let FirstOf1::First(Ok(changed)) = next else {
            return Ok(format!("state_after wait gave {next:?}"));
        };
        let end = ctx.wait_first((ChangeOf::end(&target),), DAY).await;
        let ended = match end {
            FirstOf1::First(Ok(RunEndAnswer::Ended(Err(StepError::NotCompleted(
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
fn ended_at_of(reason: &horsies::DurableRunEndReason) -> bool {
    match reason {
        horsies::DurableRunEndReason::Cancelled(cancelled) => cancelled.ended_at.timestamp() > 0,
        horsies::DurableRunEndReason::DeadlinePassed(passed) => passed.ended_at.timestamp() > 0,
        horsies::DurableRunEndReason::SystemFailure(failure) => failure.ended_at.timestamp() > 0,
        horsies::DurableRunEndReason::FailedOutcomeReturned(returned) => {
            returned.ended_at.timestamp() > 0
        }
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .durable_function::<Sleeper>()
        .durable_function::<Watcher>()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_function_reads_the_state_and_the_cancelled_end_of_another_run() {
    let database = ScratchDatabase::create("reads_cancel");
    let summary: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url.clone()),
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
                horsies::CommandOutcome::Applied { .. }
                    | horsies::CommandOutcome::AlreadyInTargetState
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
    let database = ScratchDatabase::create("reads_deadline");
    let summary: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url.clone()),
        async |runtime| {
            let app = runtime.app();
            let target = started(
                app.start(
                    Sleeper::call(2)
                        .deadline(horsies::RunDeadline::After(Duration::from_secs(600))),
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
