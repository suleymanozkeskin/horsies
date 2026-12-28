//! End-to-end PostgreSQL tests (`TestRuntime`) of a call of a durable function on a task or a workflow that the
//! definitions do not list. The core refuses the call by the name of its target, so the reason of the quarantine names
//! the definitions, and not a failure of the code of the body.
//!
//! Each test makes its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

use std::time::Duration;

use perennial::{
    AttemptStop, CallerTransaction, ChildAtParentEnd, DatabaseStepSpec, DatabaseStepStop,
    DatabaseStepTask, Definitions, DurableFunction, DurableFunctionSpec, Execution, NoError, Once,
    RunDeadline, RunStop, StartOutcome, Task, TaskSpec, TestRuntime, TestSettings, WorkflowContext,
    WorkflowRunState, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

struct Listed;

#[perennial::task]
impl Task for Listed {
    const NAME: &'static str = "targets_listed";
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

/// A task that the definitions of this program do not list.
struct Unlisted;

#[perennial::task]
impl Task for Unlisted {
    const NAME: &'static str = "targets_unlisted";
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

/// A database step task that the definitions of this program do not list.
struct UnlistedDatabaseStep;

impl DatabaseStepTask for UnlistedDatabaseStep {
    const NAME: &'static str = "targets_unlisted_database_step";
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(30))
    }

    async fn run(
        _tx: &mut CallerTransaction<'_>,
        input: i64,
    ) -> Result<i64, DatabaseStepStop<NoError>> {
        Ok(input)
    }
}

/// A durable function that the definitions of this program do not list.
struct UnlistedFlow;

#[perennial::workflow]
impl DurableFunction for UnlistedFlow {
    const NAME: &'static str = "targets_unlisted_flow";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(_ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        Ok(input)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
enum Target {
    Send,
    SendWithAPriority,
    SendKeyed,
    Start,
    StartKeyed,
    RunStep,
    StartStep,
    RunInlineStep,
    RunDatabaseStep,
    RunChild,
    StartChild,
}

const TARGETS: [(Target, &str); 11] = [
    (Target::Send, "SENT_RUN_NOT_IN_DEFINITIONS"),
    (Target::SendWithAPriority, "SENT_RUN_NOT_IN_DEFINITIONS"),
    (Target::SendKeyed, "SENT_RUN_NOT_IN_DEFINITIONS"),
    (Target::Start, "SENT_RUN_NOT_IN_DEFINITIONS"),
    (Target::StartKeyed, "SENT_RUN_NOT_IN_DEFINITIONS"),
    (Target::RunStep, "STEP_NOT_IN_DEFINITIONS"),
    (Target::StartStep, "STEP_NOT_IN_DEFINITIONS"),
    (Target::RunInlineStep, "STEP_NOT_IN_DEFINITIONS"),
    (Target::RunDatabaseStep, "STEP_NOT_IN_DEFINITIONS"),
    (Target::RunChild, "STEP_NOT_IN_DEFINITIONS"),
    (Target::StartChild, "STEP_NOT_IN_DEFINITIONS"),
];

/// Makes the call that `target` names. The scan of a body does not follow a helper, so no check finds the target.
async fn call_the_target(ctx: &WorkflowContext, target: Target) {
    match target {
        Target::Send => {
            let _sent = ctx.send(Unlisted::call(1)).await;
        }
        Target::SendWithAPriority => {
            let _sent = ctx.send(Unlisted::call(1).priority(3)).await;
        }
        Target::SendKeyed => {
            let _sent = ctx
                .send_keyed(Unlisted::call(1), Once::forever("send".to_owned()))
                .await;
        }
        Target::Start => {
            let _started = ctx.start(UnlistedFlow::call(1)).await;
        }
        Target::StartKeyed => {
            let _started = ctx
                .start_keyed(UnlistedFlow::call(1), Once::forever("start".to_owned()))
                .await;
        }
        Target::RunStep => {
            let _ended = ctx.run_step(Unlisted::step_call(1)).await;
        }
        Target::StartStep => {
            let _pending = ctx.start_step(Unlisted::step_call(1)).await;
        }
        Target::RunInlineStep => {
            let _ended = ctx.run_inline_step(Unlisted::inline_call(1)).await;
        }
        Target::RunDatabaseStep => {
            let _ended = ctx.run_database_step(UnlistedDatabaseStep::call(1)).await;
        }
        Target::RunChild => {
            let _ended = ctx.run_child(UnlistedFlow::child_call(1)).await;
        }
        Target::StartChild => {
            let _pending = ctx
                .start_child(UnlistedFlow::child_call(1), ChildAtParentEnd::Cancel)
                .await;
        }
    }
}

struct CallsATarget;

#[perennial::workflow]
impl DurableFunction for CallsATarget {
    const NAME: &'static str = "targets_calls_a_target";
    const VERSION: u16 = 1;
    type Input = Target;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .other_target(Listed::definition())
    }

    async fn run(ctx: WorkflowContext, input: Target) -> Result<i64, RunStop<NoError>> {
        call_the_target(&ctx, input).await;
        Ok(1)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_on_a_target_that_the_definitions_do_not_list_quarantines_the_run_with_its_reason() {
    let database = TestDatabase::create().await;
    let answer: Result<Vec<(Target, String)>, TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .task::<Listed>()
            .durable_function::<CallsATarget>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let mut found = Vec::new();
            for (target, _) in TARGETS {
                let run = match runtime.app().start(CallsATarget::call(target)).await {
                    StartOutcome::Started(started) => started.run,
                    other => panic!("the start did not start: {other:?}"),
                };
                let _steps = runtime.run_until_idle(100).await.expect("idle");
                let reason = match runtime.app().state(&run).await.expect("a state").state {
                    WorkflowRunState::Quarantined(quarantined) => {
                        quarantined.quarantine.reason.to_string()
                    }
                    other => format!("not quarantined: {other}"),
                };
                found.push((target, reason));
            }
            Ok(found)
        },
    )
    .await;
    let expected = TARGETS.map(|(target, reason)| (target, reason.to_owned()));
    assert_eq!(answer.expect("scope"), expected);
}
