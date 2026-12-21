//! End-to-end test of a paused durable run: a wake-up of the run while it is
//! paused starts no new step, and the resume continues at the next call.
//!
//! Each test makes its own database named with the prefix of `HORSIES_TEST_DATABASE_PREFIX` (default `horsies_emf4_`) and drops it at the end.

use std::time::Duration;

use horsies::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionSpec, Execution, NoError,
    PageRequest, PauseReason, Queue, Retention, Retry, RunFilter, RunStop, RunSummary, StepKind,
    Task, TaskSpec, TestRuntime, TestRuntimeReason, TestSettings, WaitAnswer, WorkflowContext,
    WorkflowRunStatus,
};

const PSQL: &str = "/Applications/Postgres.app/Contents/Versions/18/bin/psql";
const Q: Queue = Queue::new("pause_call_q", 1);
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
            .unwrap_or_else(|_| "horsies_emf4_".to_owned());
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

struct PausedStepTask;

#[horsies::task]
impl Task for PausedStepTask {
    const NAME: &'static str = "pause_call_task";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input * 2)
    }
}

struct PauseCallFlow;

#[horsies::workflow]
impl DurableFunction for PauseCallFlow {
    const NAME: &'static str = "pause_call_flow";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY)
            .queue(Q)
            .retention(Retention::days(1))
            .waits_on(PausedStepTask::definition())
    }
    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        ctx.sleep(Duration::from_secs(300)).await;
        match ctx.run_step(PausedStepTask::call(input)).await {
            Ok(value) => Ok(value),
            Err(_) => Ok(-1),
        }
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<PausedStepTask>()
        .durable_function::<PauseCallFlow>()
}

fn assert_applied<T: std::fmt::Debug>(outcome: horsies::CommandOutcome<T>) {
    match outcome {
        horsies::CommandOutcome::Applied { .. } => {}
        other => panic!("the command was not applied: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paused_run_starts_no_new_step_and_resumes_at_the_call() {
    let database = ScratchDatabase::create("pause_new_work");
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url.clone()),
        async |runtime| {
            let app = runtime.app();
            let started = match app.start(PauseCallFlow::call(21)).await {
                horsies::StartOutcome::Started(started) => started,
                other => panic!("start: {other:?}"),
            };
            runtime
                .run_until_idle(100)
                .await
                .expect("the sleep step records");
            let before = app
                .steps(&started.run, PageRequest::first(10))
                .await
                .expect("read the steps before the pause");
            assert_eq!(
                before
                    .items
                    .iter()
                    .map(|step| step.kind())
                    .collect::<Vec<_>>(),
                vec![StepKind::Sleep]
            );
            assert_applied(app.pause(&started.run, "hold the task step").await);
            runtime
                .clock()
                .advance(Duration::from_secs(301))
                .await
                .expect("advance past the sleep");
            runtime
                .run_until_idle(100)
                .await
                .expect("the wake-up of the paused run");
            let while_paused = app
                .steps(&started.run, PageRequest::first(10))
                .await
                .expect("read the steps while paused");
            assert_eq!(
                while_paused
                    .items
                    .iter()
                    .map(|step| step.kind())
                    .collect::<Vec<_>>(),
                vec![StepKind::Sleep],
                "a paused run started no new step"
            );
            let state = app
                .state(&started.run)
                .await
                .expect("read the paused state");
            assert!(
                matches!(state.state, WorkflowRunStatus::Paused(_)),
                "{}",
                state.state
            );
            let listed = app
                .ops()
                .list_runs(RunFilter::workflow_runs(), PageRequest::first(10))
                .await
                .expect("list the runs while paused");
            let paused_summary = listed
                .items
                .iter()
                .find_map(|row| match row {
                    RunSummary::Workflow(summary) if summary.name == "pause_call_flow" => {
                        Some(summary)
                    }
                    RunSummary::Task(_) | RunSummary::Workflow(_) => None,
                })
                .expect("the paused run is listed");
            match &paused_summary.state {
                WorkflowRunStatus::Paused(paused) => {
                    assert_eq!(paused.pause_reason, PauseReason::Operator);
                }
                other => panic!("the listed run is not paused: {other:?}"),
            }
            assert_applied(app.resume(&started.run, "go on").await);
            runtime
                .run_until_idle(100)
                .await
                .expect("the call runs after the resume");
            let after_resume = app
                .steps(&started.run, PageRequest::first(10))
                .await
                .expect("read the steps after the resume");
            assert_eq!(after_resume.items.len(), 2, "{:?}", after_resume.items);
            let task_step = after_resume
                .items
                .iter()
                .find(|step| step.kind() == StepKind::Task)
                .expect("the task step started at the resumed call");
            assert_eq!(task_step.state(), horsies::StepStateCode::Succeeded);
            match app
                .wait(&started.run, Duration::from_secs(5))
                .await
                .expect("the run completes")
            {
                WaitAnswer::Completed(output) => assert_eq!(output, 42),
                WaitAnswer::StillOpen(open) => panic!("the run is still open: {open:?}"),
            }
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime runs");
}
