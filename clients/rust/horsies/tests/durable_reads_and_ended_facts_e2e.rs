//! End-to-end PostgreSQL tests (`TestRuntime`) of the durable reads of another run: `WorkflowContext::state`,
//! `ChangeOf::state`, `ChangeOf::state_after` and the ended facts (`ended_at`, cancel cause, deadline cause) of
//! `ChangeOf::end`.

use std::time::Duration;

use horsies::{
    ChangeOf, CommandError, DurableFunction, DurableFunctionDefinitionSpec, FirstOf1, NoError,
    Queue, Retention, RunEnd, RunningSteps, TestRuntime, WorkflowContext, WorkflowExecution,
    WorkflowResult, WorkflowRunId,
};

const Q: Queue = Queue::new("reads_q", 1);
const DAY: Duration = Duration::from_secs(86_400);

struct Sleeper;
impl DurableFunction for Sleeper {
    const NAME: &'static str = "reads_sleeper";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> DurableFunctionDefinitionSpec<Self> {
        DurableFunctionDefinitionSpec::new(
            WorkflowExecution::shared_async(Q),
            Some(DAY),
            Retention::days(7),
        )
    }
    async fn run(ctx: WorkflowContext, input: i64) -> WorkflowResult<i64, NoError> {
        ctx.sleep(Duration::from_secs(3_600)).await;
        WorkflowResult::Completed(input)
    }
}

/// Reads the state of the run that its input names, then the end of that run. Its output is the facts, as text.
struct Watcher;
impl DurableFunction for Watcher {
    const NAME: &'static str = "reads_watcher";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionDefinitionSpec<Self> {
        DurableFunctionDefinitionSpec::new(
            WorkflowExecution::shared_async(Q),
            Some(DAY),
            Retention::days(7),
        )
        .waits_on(Sleeper::definition())
    }
    async fn run(ctx: WorkflowContext, input: String) -> WorkflowResult<String, NoError> {
        let id = WorkflowRunId::parse(&input).expect("the input names a workflow run");
        let target = Sleeper::ref_of(id);
        let read = ctx.state(&target).await.expect("recorded state read");
        let first = ctx.wait_first((ChangeOf::state(&target),), DAY).await;
        let FirstOf1::First(Ok(seen)) = first else {
            return WorkflowResult::Completed(format!("state wait gave {first:?}"));
        };
        let next = ctx
            .wait_first((ChangeOf::state_after(&target, seen.token.clone()),), DAY)
            .await;
        let FirstOf1::First(Ok(changed)) = next else {
            return WorkflowResult::Completed(format!("state_after wait gave {next:?}"));
        };
        let end = ctx.wait_first((ChangeOf::end(&target),), DAY).await;
        let ended = match end {
            FirstOf1::First(Ok(RunEnd::Cancelled(cancelled))) => format!(
                "Cancelled({:?}) ended_at_after_epoch={}",
                cancelled.cause,
                cancelled.ended_at.timestamp() > 0
            ),
            FirstOf1::First(Ok(RunEnd::DeadlinePassed(passed))) => format!(
                "DeadlinePassed({:?}) ended_at_after_epoch={}",
                passed.cause,
                passed.ended_at.timestamp() > 0
            ),
            other => format!("end wait gave {other:?}"),
        };
        WorkflowResult::Completed(format!(
            "read={:?} first={:?} skipped_first={} changed={:?} skipped_changed={} end={ended}",
            read.state, seen.value.state, seen.skipped, changed.value.state, changed.skipped,
        ))
    }
}

fn definitions() -> horsies::Definitions {
    horsies::Definitions::new()
        .durable_function::<Sleeper>()
        .durable_function::<Watcher>()
}

fn test_db_url() -> String {
    std::env::var("HORSIES_TEST_DATABASE_URL").expect("HORSIES_TEST_DATABASE_URL must be set")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_function_reads_the_state_and_the_cancelled_end_of_another_run() {
    let runtime = TestRuntime::create(definitions(), &test_db_url())
        .await
        .expect("create TestRuntime");
    let app = runtime.app();
    let target = app
        .start(Sleeper::call(1))
        .await
        .expect("start the sleeper");
    let watcher = app
        .start(Watcher::call(target.run.id().to_string()))
        .await
        .expect("start the watcher");
    runtime.run_until_idle(100).await.expect("idle after start");

    let cancelled = app
        .cancel(
            &target.run,
            RunningSteps::StopRunningSteps,
            "cancel for the read",
        )
        .await;
    match cancelled {
        Ok(_) => (),
        Err(CommandError::Refused(refusal)) => panic!("cancel refused: {refusal:?}"),
        Err(other) => panic!("cancel failed: {other:?}"),
    }
    runtime
        .run_until_idle(100)
        .await
        .expect("idle after cancel");

    let summary = app
        .wait(&watcher.run, Duration::from_secs(5))
        .await
        .expect("the watcher completes");
    assert!(summary.contains("read=Active"), "{summary}");
    assert!(summary.contains("first=Active"), "{summary}");
    assert!(summary.contains("skipped_first=0"), "{summary}");
    assert!(
        summary.contains("changed=Ending") || summary.contains("changed=Ended"),
        "{summary}"
    );
    assert!(
        summary.contains("end=Cancelled(CancelledByOperator) ended_at_after_epoch=true"),
        "{summary}"
    );
    runtime.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_function_reads_the_deadline_end_of_another_run() {
    let runtime = TestRuntime::create(definitions(), &test_db_url())
        .await
        .expect("create TestRuntime");
    let app = runtime.app();
    let target = app
        .start(Sleeper::call(2).deadline(Duration::from_secs(600)))
        .await
        .expect("start the sleeper");
    let watcher = app
        .start(Watcher::call(target.run.id().to_string()))
        .await
        .expect("start the watcher");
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

    let summary = app
        .wait(&watcher.run, Duration::from_secs(5))
        .await
        .expect("the watcher completes");
    assert!(
        summary.contains("end=DeadlinePassed(WorkflowRunDeadlinePassed) ended_at_after_epoch=true"),
        "{summary}"
    );
    runtime.close().await;
}
