//! Feature codes on live runs: context refusals, oversized values, pause timers, deploy refusals, definition options
//! and quarantine reasons.
//!
//! The worker profiles of the module serve the same definitions:
//!
//! - `worker`: cluster stored value limit 64 KiB and the default workflow policy.
//! - `inline_worker`: wake-up time limit 3 s, slice 1 s and linger 1 s for the inline step limit probe.
//! - `cluster_worker`: cluster `batches_at_once` 7 and `lock_entries_for_other_apps` 1,000,000.
//! - `isolated_one_worker`: one isolated child process, so that a second isolated task runs on a reused child.
//! - `create_outbox_client`: the worker of the app with a separate app database, whose URL comes from the
//!   environment.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{StoredValueLimit, 
    AllOf, AppDatabase, Attempt, AttemptStop, BoundedWaitAnswer, BuiltInCode, CancelScope,
    ChangeOf, Client, Cluster, CommandApplied, Config, Database, DatabaseStepSpec,
    DatabaseStepStop, DatabaseStepTask, Definitions, DurableFunction, DurableFunctionSpec, EndHook,
    Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, InvalidConfig, MatchKeyRequired, NoError,
    PublishedValue, Queue, Reason, RelayWake, Retention, Retry, RunEndAnswer, RunEndHookInput,
    RunLimit, RunStop, SharedAsyncProcesses, SharedProcessSpec, SharedThreadProcesses, Signal,
    StartBy, StepEndHookInput, StepError, StopCause, StopRequestAnswer, Task, TaskSpec, WhenFull,
    Worker, WorkflowContext, WorkflowPolicy,
    sets::{StepEndReason, TaskRunEndReason},
};
use serde::{Deserialize, Serialize};

use crate::liveness::{MAX_DRAIN_TIME, WAKE_UP_CRASH_LIMIT};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, RETRY_DELAY, WORKFLOW_DEADLINE, apply, effect_core,
    mixed_worker, start_only, wait_at_gate,
};

pub const STORED_VALUE_LIMIT_BYTES: u64 = 64 * 1024;
pub const OVERSIZE_BYTES: usize = 64 * 1024 + 1024;
pub const GATE: &str = "surface_codes_gate";
pub const REUSED_GATE: &str = "surface_codes_reused_gate";
pub const SERIALIZE_QUEUE: Queue = Queue::new("surface_codes_serialize", 40);
pub const PAUSED_QUEUE: Queue = Queue::new("surface_codes_paused", 41);
pub const PAUSED_DEADLINE_QUEUE: Queue = Queue::new("surface_codes_deadline_paused", 42);
pub const SHARED_QUEUE: Queue = Queue::new("surface_codes_shared", 43);
pub const ISOLATED_QUEUE: Queue = Queue::new("surface_codes_isolated", 44);
pub const REUSED_QUEUE: Queue = Queue::new("surface_codes_reused", 45);
const LIMIT_WAIT: RunLimit = RunLimit::new("surface_codes_place", 1, WhenFull::Wait);
const LIMIT_A: RunLimit = RunLimit::new("surface_codes_limit_a", 3, WhenFull::Refuse);
const LIMIT_B: RunLimit = RunLimit::new("surface_codes_limit_b", 3, WhenFull::Refuse);
const GRAPH_LIMIT: RunLimit = RunLimit::new("surface_codes_graph_place", 1, WhenFull::Refuse);
pub const SCHEDULE_EVERY: Duration = Duration::from_secs(60);
pub const SCHEDULE_RETENTION: Retention = Retention::days(2);
pub const ABSENT_RETENTION: Retention = Retention::days(9);
pub const SCHEDULE_PRIORITY: u8 = 7;
pub const SCHEDULE_DEADLINE_AFTER: Duration = Duration::from_secs(30);
pub const HOOK_DEADLINE: Duration = Duration::from_secs(7);
const RETRY_TIMEOUT: Duration = Duration::from_secs(1);
const INLINE_WAKE_UP_LIMIT: Duration = Duration::from_secs(3);
const INLINE_WAKE_UP_SLICE: Duration = Duration::from_secs(1);
const INLINE_WAKE_UP_LINGER: Duration = Duration::from_secs(1);
const INLINE_TIMEOUT: Duration = Duration::from_millis(2_500);
const INLINE_WARM: Duration = Duration::from_secs(1);
const INLINE_WATCH: Duration = Duration::from_secs(10);
pub const APP_DATABASE_NAME: &str = "surface_ledger";
pub const APP_DATABASE_URL_VARIABLE: &str = "SURFACE_APP_DATABASE_URL";
pub const OUTBOX_SCHEMA: &str = "surface_outbox";
const OUTBOX_POLL_EVERY: Duration = Duration::from_millis(100);
pub const BULK: PublishedValue<String> = PublishedValue::new("surface_codes_bulk");
pub const GO: Signal<Go, Infallible, MatchKeyRequired> =
    Signal::new("surface_codes_go", 4).match_key_required();
const SEATS: u32 = 6;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Go {
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InlineIn {
    pub label: String,
    /// How long the body sleeps, or watches for a stop request.
    pub millis: u64,
    pub watch: bool,
}

pub fn label(text: impl Into<String>) -> Label {
    Label { label: text.into() }
}

fn done(text: impl Into<String>) -> Done {
    Done { label: text.into() }
}

fn stop_cause_text(cause: StopCause) -> &'static str {
    match cause {
        StopCause::TaskRunCancel => "TASK_RUN_CANCEL",
        StopCause::TaskRunCancelByRun => "TASK_RUN_CANCEL_BY_RUN",
        StopCause::WorkflowRunEnding => "WORKFLOW_RUN_ENDING",
        StopCause::StoppedByWorkflowCode => "STOPPED_BY_WORKFLOW_CODE",
        StopCause::TimeoutPassed => "TIMEOUT_PASSED",
        StopCause::WakeUpTimeLimit => "WAKE_UP_TIME_LIMIT",
        StopCause::WorkerDraining => "WORKER_DRAINING",
        StopCause::ClaimLost => "CLAIM_LOST",
    }
}

/// Waits up to `bound` for the stop request of the attempt, records its cause and ends the body with it.
async fn watch_for_stop(
    subject: &str,
    key: &str,
    bound: Duration,
    attempt: &Attempt,
) -> Result<Done, AttemptStop<NoError>> {
    let end = tokio::time::Instant::now() + bound;
    while tokio::time::Instant::now() < end {
        if let StopRequestAnswer::StopRequested(request) = attempt.stop_request() {
            let effect = format!("{key}:{}", stop_cause_text(request.cause));
            apply("stop_cause", &effect, attempt).await;
            return Err(request.into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{subject} {key}: no stop request reached the body")
}

/// A task whose body answers its input label.
macro_rules! answer_task {
    ($struct:ident, $name:literal, $spec:expr) => {
        pub struct $struct;

        #[perennial::task]
        impl Task for $struct {
            const NAME: &'static str = $name;
            type Input = Label;
            type Output = Done;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                $spec
            }

            async fn run(_attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                Ok(done(value.label))
            }
        }
    };
}

answer_task!(
    Serialized,
    "surface_codes_serialize",
    TaskSpec::new(Execution::Shared, BODY_TIMEOUT).queue(SERIALIZE_QUEUE)
);
answer_task!(
    SharedTask,
    "surface_codes_shared_task",
    TaskSpec::new(Execution::Shared, BODY_TIMEOUT).queue(SHARED_QUEUE)
);
answer_task!(
    IsolatedTask,
    "surface_codes_isolated_task",
    TaskSpec::new(Execution::Isolated, BODY_TIMEOUT).queue(ISOLATED_QUEUE)
);
answer_task!(
    LimitedTask,
    "surface_codes_limited_task",
    TaskSpec::new(Execution::Shared, BODY_TIMEOUT).run_limit(LIMIT_A)
);
answer_task!(
    OtherLimitedTask,
    "surface_codes_limited_task",
    TaskSpec::new(Execution::Shared, BODY_TIMEOUT).run_limit(LIMIT_B)
);
// The name of the database step task, declared as a queued task by the alternate build.
answer_task!(
    DatabaseStepAsTask,
    "surface_codes_database_step",
    TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
);
answer_task!(
    MissingTask,
    "surface_codes_missing_task",
    TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
);

pub struct Echo;

#[perennial::task]
impl Task for Echo {
    const NAME: &'static str = "surface_codes_echo";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        effect_core("echo", &value.label, &attempt, None).await;
        Ok(done(value.label))
    }
}

pub struct RetryTask;

#[perennial::task]
impl Task for RetryTask {
    const NAME: &'static str = "surface_codes_retry_task";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, RETRY_TIMEOUT)
            .retry(Retry::<NoError>::fixed(2, RETRY_DELAY).on_built_in(&[BuiltInCode::TaskTimeout]))
    }

    async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        if attempt.number() == 1 {
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
        Ok(done(value.label))
    }
}

pub struct ScheduleTask;

#[perennial::task]
impl Task for ScheduleTask {
    const NAME: &'static str = "surface_codes_schedule_task";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
            .retention(SCHEDULE_RETENTION)
            .publish(BULK)
    }

    async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        apply("schedule_task", &value.label, &attempt).await;
        Ok(done(value.label))
    }
}

pub struct HookTask;

#[perennial::task]
impl Task for HookTask {
    const NAME: &'static str = "surface_codes_hook_task";
    type Input = RunEndHookInput<Label, Done, NoError>;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(
        _attempt: Attempt,
        value: RunEndHookInput<Label, Done, NoError>,
    ) -> Result<Done, AttemptStop<NoError>> {
        Ok(done(value.input.label))
    }
}

pub struct MissingHookTask;

#[perennial::task]
impl Task for MissingHookTask {
    const NAME: &'static str = "surface_codes_missing_hook_task";
    type Input = StepEndHookInput<Label, Done, NoError>;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(
        _attempt: Attempt,
        value: StepEndHookInput<Label, Done, NoError>,
    ) -> Result<Done, AttemptStop<NoError>> {
        Ok(done(value.input.label))
    }
}

pub struct GateTask;

#[perennial::task]
impl Task for GateTask {
    const NAME: &'static str = "surface_codes_gate_task";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        effect_core("gate", &value.label, &attempt, Some(GATE)).await;
        Ok(done(value.label))
    }
}

pub struct DrainTask;

#[perennial::task]
impl Task for DrainTask {
    const NAME: &'static str = "surface_codes_drain_task";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        start_only("drain", &value.label, &attempt).await;
        watch_for_stop("drain", &value.label, Duration::from_secs(25), &attempt).await
    }
}

pub struct InlineProbe;

#[perennial::task]
impl Task for InlineProbe {
    const NAME: &'static str = "surface_codes_inline_probe";
    type Input = InlineIn;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, INLINE_TIMEOUT)
    }

    async fn run(attempt: Attempt, value: InlineIn) -> Result<Done, AttemptStop<NoError>> {
        let length = Duration::from_millis(value.millis);
        if !value.watch {
            tokio::time::sleep(length).await;
            return Ok(done(value.label));
        }
        watch_for_stop("inline probe", &value.label, length, &attempt).await
    }
}

pub struct DatabaseStep;

impl DatabaseStepTask for DatabaseStep {
    const NAME: &'static str = "surface_codes_database_step";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(BODY_TIMEOUT)
    }

    async fn run(
        _tx: &mut perennial::CallerTransaction<'_>,
        value: Label,
    ) -> Result<Done, DatabaseStepStop<NoError>> {
        Ok(done(value.label))
    }
}

pub struct GraphText;

#[perennial::task]
impl Task for GraphText {
    const NAME: &'static str = "surface_codes_graph_text";
    type Input = Label;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: Label) -> Result<String, AttemptStop<NoError>> {
        Ok(format!("graph:{}", value.label))
    }
}

pub struct ReusedWarm;

#[perennial::task]
impl Task for ReusedWarm {
    const NAME: &'static str = "surface_codes_reused_warm";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, BODY_TIMEOUT).queue(REUSED_QUEUE)
    }

    async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        start_only("reused_warm", &value.label, &attempt).await;
        Ok(done(value.label))
    }
}

pub struct ReusedIsolated;

#[perennial::task]
impl Task for ReusedIsolated {
    const NAME: &'static str = "surface_codes_reused_isolated";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT).queue(REUSED_QUEUE)
    }

    async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        start_only("reused_isolated", &value.label, &attempt).await;
        wait_at_gate("reused_isolated", &value.label, REUSED_GATE).await;
        Ok(done(value.label))
    }
}

/// A durable function of version 1 whose body answers its input label.
macro_rules! answer_function {
    ($struct:ident, $name:literal, $spec:expr) => {
        pub struct $struct;

        #[perennial::workflow]
        impl DurableFunction for $struct {
            const NAME: &'static str = $name;
            const VERSION: u16 = 1;
            type Input = Label;
            type Output = Done;
            type Error = NoError;

            fn spec() -> DurableFunctionSpec<Self> {
                $spec
            }

            async fn run(_ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
                Ok(done(value.label))
            }
        }
    };
}

pub struct RefusedSend;

#[perennial::workflow]
impl DurableFunction for RefusedSend {
    const NAME: &'static str = "surface_codes_refused_send";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        let call = Echo::call(value.clone())
            .delay(Duration::from_secs(5))
            .start_by(StartBy::FirstAttempt(Duration::ZERO));
        match ctx.send(call).await {
            Err(_refused) => Ok(done(value.label)),
            Ok(_sent) => panic!(
                "refused_send {}: the send with a deadline before its due time succeeded",
                value.label
            ),
        }
    }
}

pub struct RecordBig;

#[perennial::workflow]
impl DurableFunction for RecordBig {
    const NAME: &'static str = "surface_codes_record_big";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        let _refused = ctx.record(|| "x".repeat(OVERSIZE_BYTES)).await;
        Ok(done(value.label))
    }
}

pub struct PublishBig;

#[perennial::workflow]
impl DurableFunction for PublishBig {
    const NAME: &'static str = "surface_codes_publish_big";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).publish(BULK)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        ctx.publish(BULK, "x".repeat(OVERSIZE_BYTES)).await;
        Ok(done(value.label))
    }
}

pub struct PausedSleep;

#[perennial::workflow]
impl DurableFunction for PausedSleep {
    const NAME: &'static str = "surface_codes_paused_sleep";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).queue(PAUSED_QUEUE)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        ctx.sleep(Duration::from_secs(30)).await;
        Ok(done(value.label))
    }
}

pub struct PausedDeadline;

#[perennial::workflow]
impl DurableFunction for PausedDeadline {
    const NAME: &'static str = "surface_codes_paused_deadline";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(2))
            .queue(PAUSED_DEADLINE_QUEUE)
    }

    async fn run(_ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        Ok(done(value.label))
    }
}

answer_function!(
    LimitedFlow,
    "surface_codes_limited_flow",
    DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).run_limit(LIMIT_A)
);
answer_function!(
    OtherLimitedFlow,
    "surface_codes_limited_flow",
    DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).run_limit(LIMIT_B)
);
answer_function!(
    LimitedWaiter,
    "surface_codes_limited_waiter",
    DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).run_limit(LIMIT_WAIT)
);

pub struct LimitedHolder;

#[perennial::workflow]
impl DurableFunction for LimitedHolder {
    const NAME: &'static str = "surface_codes_limited_holder";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).run_limit(LIMIT_WAIT)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        ctx.sleep(Duration::from_secs(30)).await;
        Ok(done(value.label))
    }
}

pub struct LimitedGraph;

#[perennial::workflow]
impl Graph for LimitedGraph {
    const NAME: &'static str = "surface_codes_limited_graph";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, WORKFLOW_DEADLINE, label("check")).run_limit(GRAPH_LIMIT)
    }

    fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<Done> {
        let node = g.task("gate", GateTask::node_call(value));
        g.end(&node, AllOf::new().completed(&node))
    }
}

pub struct PublishedGraph;

#[perennial::workflow]
impl Graph for PublishedGraph {
    const NAME: &'static str = "surface_codes_published_graph";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = String;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, WORKFLOW_DEADLINE, label("check")).publish(BULK)
    }

    fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<String> {
        let node = g.task("pub", GraphText::node_call(value));
        g.publish_as(&node, BULK);
        g.end(&node, AllOf::new().completed(&node))
    }
}

pub struct EndHookFlow;

#[perennial::workflow]
impl DurableFunction for EndHookFlow {
    const NAME: &'static str = "surface_codes_end_hook_flow";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .end_hook(EndHook::task(HookTask::definition(), Some(HOOK_DEADLINE)))
    }

    async fn run(_ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        Ok(done(value.label))
    }
}

pub struct InlineFlow;

#[perennial::workflow]
impl DurableFunction for InlineFlow {
    const NAME: &'static str = "surface_codes_inline_flow";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        let _warm = ctx
            .run_inline_step(InlineProbe::inline_call(InlineIn {
                label: format!("{}:warm", value.label),
                millis: INLINE_WARM.as_secs() * 1_000,
                watch: false,
            }))
            .await?;
        let watched = ctx
            .run_inline_step(InlineProbe::inline_call(InlineIn {
                label: format!("{}:watch", value.label),
                millis: INLINE_WATCH.as_secs() * 1_000,
                watch: true,
            }))
            .await;
        match watched {
            Err(StepError::NotCompleted(not_completed))
                if matches!(not_completed.reason, StepEndReason::BuiltInFailure(_)) =>
            {
                Ok(done(Reason::code(&not_completed.reason).text()))
            }
            other => Ok(other?),
        }
    }
}

/// Sends the task that the definitions do not list. The scan of a body does not follow a helper, and the
/// workflow declares another target in `other_targets`, so the check does not find this one, and the send quarantines the run.
async fn send_missing_task(ctx: &WorkflowContext, value: Label) -> bool {
    ctx.send(MissingTask::call(value)).await.is_ok()
}

pub struct MissingSendFlow;

#[perennial::workflow]
impl DurableFunction for MissingSendFlow {
    const NAME: &'static str = "surface_codes_missing_send";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .other_target(Echo::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        match send_missing_task(&ctx, value.clone()).await {
            true => Ok(done(value.label)),
            false => Ok(done("refused")),
        }
    }
}

pub struct MissingHookFlow;

#[perennial::workflow]
impl DurableFunction for MissingHookFlow {
    const NAME: &'static str = "surface_codes_missing_hook";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        let step = ctx
            .run_step_with_end_hooks(
                Echo::step_call(value),
                [EndHook::task(MissingHookTask::definition(), None)],
            )
            .await?;
        Ok(step)
    }
}

pub struct MissingRetentionFlow;

#[perennial::workflow]
impl DurableFunction for MissingRetentionFlow {
    const NAME: &'static str = "surface_codes_missing_retention";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        let call = Echo::call(value.clone()).retention(ABSENT_RETENTION);
        match ctx.send(call).await {
            Ok(_sent) => Ok(done(value.label)),
            Err(_refused) => Ok(done("refused")),
        }
    }
}

/// Version 2 of the workflow of `MissingSegmentFlow`: the definitions do not list it.
pub struct SegmentTarget;

#[perennial::workflow]
impl DurableFunction for SegmentTarget {
    const NAME: &'static str = "surface_codes_segment_flow";
    const VERSION: u16 = 2;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(_ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        Ok(done(value.label))
    }
}

pub struct MissingSegmentFlow;

#[perennial::workflow]
impl DurableFunction for MissingSegmentFlow {
    const NAME: &'static str = "surface_codes_segment_flow";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        match ctx.new_segment::<SegmentTarget>(value) {
            Ok(segment) => Err(segment.into()),
            Err(refused) => panic!("missing_segment: new_segment refused: {refused:?}"),
        }
    }
}

pub struct CancelTaskByRunFlow;

#[perennial::workflow]
impl DurableFunction for CancelTaskByRunFlow {
    const NAME: &'static str = "surface_codes_cancel_task_by_run";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .signal(GO)
            .other_target(DrainTask::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        let sent = match ctx.send(DrainTask::call(value.clone())).await {
            Ok(sent) => sent,
            Err(refused) => panic!(
                "cancel_task_by_run {}: send refused: {refused}",
                value.label
            ),
        };
        match ctx
            .wait(GO.arrival_matching(&value.label), Duration::from_secs(30))
            .await
        {
            BoundedWaitAnswer::Member(_signal) => {}
            BoundedWaitAnswer::TimeReached(_) => {
                panic!("cancel_task_by_run {}: signal did not arrive", value.label)
            }
        }
        let cancelled = ctx
            .cancel(&sent.run, CancelScope::StopIfRunning, "stop by run")
            .await;
        assert!(
            matches!(cancelled, Ok(CommandApplied::Applied { .. })),
            "{cancelled:?}"
        );
        let ended = ctx
            .wait_all_until((ChangeOf::end(&sent.run),), Duration::from_secs(30))
            .await;
        match ended {
            BoundedWaitAnswer::Member((Ok(RunEndAnswer::Ended(Err(StepError::NotCompleted(
                not_completed,
            )))),))
                if matches!(not_completed.reason, TaskRunEndReason::Cancelled(_)) =>
            {
                Ok(done(Reason::code(&not_completed.reason).text()))
            }
            other => panic!(
                "cancel_task_by_run {}: unexpected task end {other:?}",
                value.label
            ),
        }
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<Echo>()
        .task::<Serialized>()
        .task::<SharedTask>()
        .task::<IsolatedTask>()
        .task::<LimitedTask>()
        .task::<RetryTask>()
        .task::<ScheduleTask>()
        .task::<HookTask>()
        .task::<GateTask>()
        .task::<DrainTask>()
        .task::<InlineProbe>()
        .database_step_task::<DatabaseStep>()
        .task::<GraphText>()
        .task::<ReusedWarm>()
        .task::<ReusedIsolated>()
        .durable_function::<RefusedSend>()
        .durable_function::<RecordBig>()
        .durable_function::<PublishBig>()
        .durable_function::<PausedSleep>()
        .durable_function::<PausedDeadline>()
        .durable_function::<LimitedFlow>()
        .durable_function::<LimitedHolder>()
        .durable_function::<LimitedWaiter>()
        .graph::<LimitedGraph>()
        .graph::<PublishedGraph>()
        .durable_function::<EndHookFlow>()
        .durable_function::<InlineFlow>()
        .durable_function::<MissingSendFlow>()
        .durable_function::<MissingHookFlow>()
        .durable_function::<MissingRetentionFlow>()
        .durable_function::<MissingSegmentFlow>()
        .durable_function::<CancelTaskByRunFlow>()
        .cluster(cluster())
}

/// The definitions of [`definitions`] with other cluster settings.
pub fn definitions_with_other_cluster_settings() -> Definitions {
    definitions().cluster(
        cluster()
            .batches_at_once(7)
            .lock_entries_for_other_apps(1_000_000),
    )
}

/// The definitions of a build that differs from `definitions`: another run limit for the limited task and flow, and
/// the name of the database step task declared as a queued task.
pub fn alternate_definitions() -> Definitions {
    Definitions::new()
        .task::<OtherLimitedTask>()
        .task::<DatabaseStepAsTask>()
        .durable_function::<OtherLimitedFlow>()
        .cluster(cluster())
}

fn cluster() -> Cluster {
    Cluster::new().stored_value_limit(StoredValueLimit::AtMostBytes(STORED_VALUE_LIMIT_BYTES))
}

/// The base profile: `isolated` isolated processes, six async and six thread seats.
fn profile(name: &str, isolated: u32) -> Worker {
    let seats = SharedProcessSpec {
        count: 1,
        seats_per_process: SEATS,
        max_drain_time: MAX_DRAIN_TIME,
    };
    mixed_worker(name, isolated)
        .shared_async(SharedAsyncProcesses::new(seats))
        .shared_thread(SharedThreadProcesses::new(seats))
}

pub fn worker() -> Worker {
    profile("surface-codes", 2)
}

pub fn inline_worker() -> Worker {
    profile("surface-codes-inline", 2).workflows(
        WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT)
            .wake_up_time_limit(INLINE_WAKE_UP_LIMIT)
            .wake_up_time_slice(INLINE_WAKE_UP_SLICE)
            .linger(INLINE_WAKE_UP_LINGER),
    )
}

pub fn cluster_worker(name: &str) -> Worker {
    profile(name, 2)
}

pub fn isolated_one_worker() -> Worker {
    profile("surface-codes-iso-one", 1)
}

pub fn app_database(url: &str) -> AppDatabase {
    AppDatabase::new(APP_DATABASE_NAME, url, RelayWake::Poll(OUTBOX_POLL_EVERY))
        .schema(OUTBOX_SCHEMA)
}

/// The config of an app with the separate app database at `app_url`, whose worker profile is `name`.
pub fn outbox_config(url: &str, app_url: &str, name: &str) -> Config {
    Config::new(Database::new(url))
        .worker(profile(name, 2))
        .app_database(app_database(app_url))
}

/// The client of the outbox worker process.
pub fn create_outbox_client(database_url: &str) -> Result<Client, InvalidConfig> {
    let app_url = std::env::var(APP_DATABASE_URL_VARIABLE)
        .unwrap_or_else(|_| panic!("{APP_DATABASE_URL_VARIABLE} is not set in this process"));
    Client::create(
        definitions(),
        outbox_config(database_url, &app_url, "surface-codes-outbox"),
    )
}
