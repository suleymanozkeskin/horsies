//! Scenario SURFACE-02: reasons, records and outcomes of the durable and operator surfaces.
//!
//! Tasks:
//! - `sr_echo(Label)` answers `Done`.
//! - `sr_decline(Label)` returns the declared error `SR_DECLINED`.
//! - `sr_gated(Label)` records its start, waits at the gate `sr_gate:<label>` and answers `Done`.
//! - `sr_raise_task(Label)` panics, so its step ends `BuiltInFailure(UnhandledException)`.
//! - `sr_cooperate(Label)` records its start and ends at the stop request that its body sees.
//! - `sr_thread_stuck(Label)` blocks a shared thread seat under a 1 s timeout.
//! - `sr_thread_neighbour(Label)` blocks for the same time beside a stuck task under a long timeout.
//! - `sr_own_command(Label)` cancels the task run that runs it and answers `OwnReport`.
//!
//! Workflows:
//! - `sr_send_missing` sends a task that the definitions do not list; `sr_end_hook_missing` declares such an end hook;
//!   `sr_step_deploy` sends with an unregistered retention class; `sr_segmenter` version 1 names version 2, which is
//!   not registered.
//! - `sr_wait_go`, `sr_wait_rank`, `sr_wait_timeout` and `sr_wait_end` wait for signals, a time or an end request.
//! - `sr_limited` versions 1 and 2 have their own run limits; `sr_move_signal` version 2 drops the signal `sr_extra`.
//! - `sr_keyed` runs the gated task; `sr_parent` runs the child `sr_child`.
//! - `sr_return_declared` returns a declared error object; `sr_return_failed` returns the failed outcome of a step;
//!   `sr_return_nested` returns that of its child.
//! - `sr_graph` builds one `sr_echo` node; `sr_always_raise` panics on every wake-up; `sr_pause_poison` runs an inline
//!   step that waits at a gate.
//!
//! `worker` is the full worker with a scheduler; the crash-one worker has one wake-up crash, the drain-clock worker a
//! long thread drain window; the outbox worker registers `sr_echo` only.

use std::convert::Infallible;
use std::time::Duration;

use chrono_tz::UTC;
use horsies::{
    AllOf, AppDatabase, Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, CancelScope, Client,
    CommandOutcome, Config, Database, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, EndHook, EndRequest, Execution, FirstOf1, FirstOf2, FirstOf8, Graph,
    GraphBuilder, GraphEnd, GraphSpec, HorsiesError, InvalidConfig, MatchKeyRequired, NoError,
    Reason, RelayWake, Retention, RunLimit, RunStop, Schedule, SchedulePattern, ScheduleSet,
    Scheduler, SharedProcessSpec, SharedThreadProcesses, Signal, SignalReceived, StepEndHookInput,
    StepOutcome, StopRequestAnswer, Task, TaskCall, TaskSpec, WhenFull, Worker, WorkflowContext,
    WorkflowPolicy, blocking,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, start_only, start_only_blocking, wait_at_gate,
};
use crate::selection::{Program, Selection};

pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(15 * 60);
pub const SIGNAL_WINDOW: Duration = Duration::from_secs(10 * 60);
pub const SHORT_WAIT: Duration = Duration::from_secs(1);
pub const END_WINDOW: Duration = Duration::from_secs(5);
pub const ISO_PROCESSES: u32 = 2;
pub const SHARED_SEATS: u32 = 4;
/// How long the blocked thread bodies block: far past the stuck detection of their 1 s timeout.
pub const THREAD_STUCK_SLEEP: Duration = Duration::from_secs(120);
/// The `max_drain_time` of the shared thread child of the drain-clock worker: above one snapshot interval.
pub const DRAIN_DEADLINE: Duration = Duration::from_secs(45);
pub const OUTBOX_NAME: &str = "surface_outbox";
pub const OUTBOX_URL_VARIABLE: &str = "HORSIES_SURFACE_OUTBOX_URL";
pub const OUTBOX_POLL: Duration = Duration::from_millis(100);
/// How often the scheduler polls due fire times: below the 1 s interval of the shortest schedule.
const SCHEDULER_CHECK_INTERVAL: Duration = Duration::from_secs(1);

pub const GO: Signal<Go, Infallible, MatchKeyRequired> =
    Signal::new("sr_go", 4).match_key_required();
pub const EXTRA: Signal<Go, Infallible, MatchKeyRequired> =
    Signal::new("sr_extra", 4).match_key_required();
pub const LIMIT_ONE: RunLimit = RunLimit::new("sr_limit_one", 2, WhenFull::Refuse);
pub const LIMIT_TWO: RunLimit = RunLimit::new("sr_limit_two", 3, WhenFull::Refuse);

pub const POSITION_NAMES: [&str; 8] = [
    "First", "Second", "Third", "Fourth", "Fifth", "Sixth", "Seventh", "Eighth",
];

#[must_use]
pub fn gate_name(label: &str) -> String {
    format!("sr_gate:{label}")
}

/// The payload of `sr_go` and of `sr_extra`.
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
pub struct WaitSeen {
    pub position: u32,
    pub outcome: String,
    pub note: String,
    pub match_key: String,
    pub window_ok: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Versioned {
    pub label: String,
    pub version: u16,
}

/// What the body of `sr_own_command` saw: the refusal of its cancel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnReport {
    pub outcome_kind: String,
    pub reason_code: String,
    pub subject_call: String,
}

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
pub enum SrDeclined {
    #[horsies(code = "SR_DECLINED")]
    Declined { label: String },
}

pub struct SrEcho;

#[horsies::task]
impl Task for SrEcho {
    const NAME: &'static str = "sr_echo";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        Ok(Done { label: value.label })
    }
}

pub struct SrDecline;

#[horsies::task]
impl Task for SrDecline {
    const NAME: &'static str = "sr_decline";
    type Input = Label;
    type Output = Done;
    type Error = SrDeclined;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: Label) -> Result<Done, AttemptStop<SrDeclined>> {
        Err(SrDeclined::Declined { label: value.label }.into())
    }
}

pub struct SrGated;

#[horsies::task]
impl Task for SrGated {
    const NAME: &'static str = "sr_gated";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        start_only("sr_gated", &value.label, &attempt).await;
        wait_at_gate("sr_gated", &value.label, &gate_name(&value.label)).await;
        Ok(Done { label: value.label })
    }
}

pub struct SrRaiseTask;

#[horsies::task]
impl Task for SrRaiseTask {
    const NAME: &'static str = "sr_raise_task";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        panic!("sr_raise_task {}: deliberate fault", value.label)
    }
}

pub struct SrCooperate;

#[horsies::task]
impl Task for SrCooperate {
    const NAME: &'static str = "sr_cooperate";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        start_only("sr_cooperate", &value.label, &attempt).await;
        // 10 s: the body window of the Python program; the drain must reach the body inside it.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while tokio::time::Instant::now() < deadline {
            if let StopRequestAnswer::StopRequested(requested) = attempt.stop_request() {
                return Err(requested.into());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(Done { label: value.label })
    }
}

pub struct SrThreadStuck;

#[horsies::task]
impl BlockingTask for SrThreadStuck {
    const NAME: &'static str = "sr_thread_stuck";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(1))
    }

    fn run(attempt: blocking::Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        start_only_blocking("sr_thread_stuck", &value.label, &attempt);
        std::thread::sleep(THREAD_STUCK_SLEEP);
        Ok(Done { label: value.label })
    }
}

pub struct SrThreadNeighbour;

#[horsies::task]
impl BlockingTask for SrThreadNeighbour {
    const NAME: &'static str = "sr_thread_neighbour";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(600))
    }

    fn run(attempt: blocking::Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        start_only_blocking("sr_thread_neighbour", &value.label, &attempt);
        std::thread::sleep(THREAD_STUCK_SLEEP);
        Ok(Done { label: value.label })
    }
}

pub struct SrOwnCommand;

#[horsies::task]
impl Task for SrOwnCommand {
    const NAME: &'static str = "sr_own_command";
    type Input = Label;
    type Output = OwnReport;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, _value: Label) -> Result<OwnReport, AttemptStop<NoError>> {
        let own = SrOwnCommand::ref_of(attempt.run().clone());
        let outcome = attempt
            .app()
            .cancel(&own, CancelScope::StopIfRunning, "own run")
            .await;
        let report = match outcome {
            CommandOutcome::NotApplied(reason) => OwnReport {
                outcome_kind: "NotApplied".to_owned(),
                reason_code: reason.code().text().to_owned(),
                subject_call: format!("{:?}", reason.subject().call),
            },
            other => OwnReport {
                outcome_kind: format!("{other:?}"),
                reason_code: "no_refusal".to_owned(),
                subject_call: "no_refusal".to_owned(),
            },
        };
        Ok(report)
    }
}

pub struct SrOtherTask;

#[horsies::task]
impl Task for SrOtherTask {
    const NAME: &'static str = "sr_other_task";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        Ok(Done { label: value.label })
    }
}

pub struct SrPauseKill;

#[horsies::task]
impl Task for SrPauseKill {
    const NAME: &'static str = "sr_pause_kill";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        start_only("sr_pause_kill", &value.label, &attempt).await;
        let gate = gate_name(&format!("sr_pause_kill:{}", value.label));
        wait_at_gate("sr_pause_kill", &value.label, &gate).await;
        Ok(Done { label: value.label })
    }
}

/// Not in the definitions: the target of the unlisted send.
pub struct SrGhostTask;

#[horsies::task]
impl Task for SrGhostTask {
    const NAME: &'static str = "sr_ghost_task";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        Ok(Done { label: value.label })
    }
}

/// Not in the definitions: the target of the unlisted end hook.
pub struct SrGhostHook;

#[horsies::task]
impl Task for SrGhostHook {
    const NAME: &'static str = "sr_ghost_hook";
    type Input = StepEndHookInput<Label, Done, NoError>;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(
        _attempt: Attempt,
        _value: StepEndHookInput<Label, Done, NoError>,
    ) -> Result<Done, AttemptStop<NoError>> {
        Ok(Done {
            label: "ghost-hook".to_owned(),
        })
    }
}

// The three calls below are made outside the workflow impls, so that the attribute does not see a target that the
// definitions do not list.
async fn send_ghost(ctx: &WorkflowContext, value: Label) {
    let sent = ctx
        .send(SrGhostTask::call(value).retention(Retention::days(7)))
        .await;
    if let Err(reason) = sent {
        panic!("ctx.send of the unlisted task answered {reason}");
    }
}

async fn run_step_with_ghost_hook(
    ctx: &WorkflowContext,
    value: Label,
) -> StepOutcome<Done, NoError> {
    let hook = EndHook::task(SrGhostHook::definition(), None);
    ctx.run_step_with_end_hooks(SrEcho::step_call(value), vec![hook])
        .await
}

fn new_segment_stop(ctx: &WorkflowContext, value: Label) -> RunStop<NoError> {
    match ctx.new_segment::<SrSegmenterNext>(value) {
        Ok(segment) => segment.into(),
        Err(refused) => panic!("ctx.new_segment answered the refusal {refused:?}"),
    }
}

pub struct SrSendMissing;

#[horsies::workflow]
impl DurableFunction for SrSendMissing {
    const NAME: &'static str = "sr_send_missing";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .other_target(SrEcho::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        send_ghost(
            &ctx,
            Label {
                label: format!("{}:ghost", value.label),
            },
        )
        .await;
        Ok(Done { label: value.label })
    }
}

pub struct SrEndHookMissing;

#[horsies::workflow]
impl DurableFunction for SrEndHookMissing {
    const NAME: &'static str = "sr_end_hook_missing";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .other_target(SrEcho::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        let done = run_step_with_ghost_hook(&ctx, value).await?;
        Ok(done)
    }
}

pub struct SrStepDeploy;

#[horsies::workflow]
impl DurableFunction for SrStepDeploy {
    const NAME: &'static str = "sr_step_deploy";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .other_target(SrEcho::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        let call = SrEcho::call(Label {
            label: format!("{}:deploy", value.label),
        })
        .retention(Retention::days(9));
        if let Err(reason) = ctx.send(call).await {
            panic!("ctx.send with the unregistered retention answered {reason}");
        }
        Ok(Done { label: value.label })
    }
}

/// Version 2 of `sr_segmenter`. It is not in the definitions.
pub struct SrSegmenterNext;

#[horsies::workflow]
impl DurableFunction for SrSegmenterNext {
    const NAME: &'static str = "sr_segmenter";
    const VERSION: u16 = 2;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(_ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        Ok(Done { label: value.label })
    }
}

pub struct SrSegmenter;

#[horsies::workflow]
impl DurableFunction for SrSegmenter {
    const NAME: &'static str = "sr_segmenter";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .other_target(SrEcho::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        let next = Label {
            label: format!("{}:seg", value.label),
        };
        Err(new_segment_stop(&ctx, next))
    }
}

/// Wait for one `sr_go` with the run label as match key.
async fn wait_for_go(ctx: &WorkflowContext, label: &str) {
    match ctx
        .wait_first((GO.arrival_matching(label),), SIGNAL_WINDOW)
        .await
    {
        FirstOf1::First(_) => {}
        FirstOf1::TimeReached(_) => panic!("{label}: no Go within the window"),
    }
}

pub struct SrWaitGo;

#[horsies::workflow]
impl DurableFunction for SrWaitGo {
    const NAME: &'static str = "sr_wait_go";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .signal(GO)
            .other_target(SrEcho::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        wait_for_go(&ctx, &value.label).await;
        Ok(Done { label: value.label })
    }
}

fn signal_seen(position: u32, received: &SignalReceived<Go, Infallible>) -> WaitSeen {
    let name = POSITION_NAMES[(position - 1) as usize];
    WaitSeen {
        position,
        outcome: name.to_owned(),
        note: received.payload.note.clone(),
        match_key: received.match_key.clone().unwrap_or_default(),
        window_ok: false,
    }
}

fn nothing_seen(outcome: &str) -> WaitSeen {
    WaitSeen {
        position: 0,
        outcome: outcome.to_owned(),
        note: String::new(),
        match_key: String::new(),
        window_ok: false,
    }
}

pub struct SrWaitRank;

#[horsies::workflow]
impl DurableFunction for SrWaitRank {
    const NAME: &'static str = "sr_wait_rank";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = WaitSeen;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(GO)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<WaitSeen, RunStop<NoError>> {
        let member = |index: u32| GO.arrival_matching(&format!("{}:{index}", value.label));
        let members = (
            member(0),
            member(1),
            member(2),
            member(3),
            member(4),
            member(5),
            member(6),
            member(7),
        );
        let seen = match ctx.wait_first(members, SIGNAL_WINDOW).await {
            FirstOf8::First(received) => signal_seen(1, &received),
            FirstOf8::Second(received) => signal_seen(2, &received),
            FirstOf8::Third(received) => signal_seen(3, &received),
            FirstOf8::Fourth(received) => signal_seen(4, &received),
            FirstOf8::Fifth(received) => signal_seen(5, &received),
            FirstOf8::Sixth(received) => signal_seen(6, &received),
            FirstOf8::Seventh(received) => signal_seen(7, &received),
            FirstOf8::Eighth(received) => signal_seen(8, &received),
            FirstOf8::TimeReached(_) => nothing_seen("TimeReached"),
        };
        Ok(seen)
    }
}

pub struct SrWaitTimeout;

#[horsies::workflow]
impl DurableFunction for SrWaitTimeout {
    const NAME: &'static str = "sr_wait_timeout";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = WaitSeen;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(GO)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<WaitSeen, RunStop<NoError>> {
        let answer = ctx
            .wait_first((GO.arrival_matching(&value.label),), SHORT_WAIT)
            .await;
        Ok(match answer {
            FirstOf1::First(received) => signal_seen(1, &received),
            FirstOf1::TimeReached(_) => nothing_seen("TimeReached"),
        })
    }
}

pub struct SrWaitEnd;

#[horsies::workflow]
impl DurableFunction for SrWaitEnd {
    const NAME: &'static str = "sr_wait_end";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = WaitSeen;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(GO)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<WaitSeen, RunStop<NoError>> {
        let members = (EndRequest::arrival(), GO.arrival_matching(&value.label));
        Ok(match ctx.wait_first(members, SIGNAL_WINDOW).await {
            FirstOf2::First(requested) => {
                let window = (requested.window_ends_at - requested.requested_at).to_std();
                WaitSeen {
                    position: 1,
                    outcome: "EndRequested".to_owned(),
                    note: requested.reason.clone(),
                    match_key: String::new(),
                    window_ok: window == Ok(END_WINDOW),
                }
            }
            FirstOf2::Second(received) => signal_seen(2, &received),
            FirstOf2::TimeReached(_) => nothing_seen("TimeReached"),
        })
    }
}

/// One version of a durable function that waits for `sr_go` and answers its own version.
macro_rules! versioned_function {
    ($struct:ident, $name:literal, $version:literal, $spec:expr) => {
        pub struct $struct;

        #[horsies::workflow]
        impl DurableFunction for $struct {
            const NAME: &'static str = $name;
            const VERSION: u16 = $version;
            type Input = Label;
            type Output = Versioned;
            type Error = NoError;

            fn spec() -> DurableFunctionSpec<Self> {
                $spec
            }

            async fn run(
                ctx: WorkflowContext,
                value: Label,
            ) -> Result<Versioned, RunStop<NoError>> {
                wait_for_go(&ctx, &value.label).await;
                Ok(Versioned {
                    label: value.label,
                    version: $version,
                })
            }
        }
    };
}

versioned_function!(
    SrLimited,
    "sr_limited",
    1,
    DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        .signal(GO)
        .run_limit(LIMIT_ONE)
        .other_target(SrEcho::definition())
);
versioned_function!(
    SrLimitedNext,
    "sr_limited",
    2,
    DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        .signal(GO)
        .run_limit(LIMIT_TWO)
        .other_target(SrEcho::definition())
);
versioned_function!(
    SrMoveSignal,
    "sr_move_signal",
    1,
    DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        .signal(GO)
        .signal(EXTRA)
        .other_target(SrEcho::definition())
);
versioned_function!(
    SrMoveSignalNext,
    "sr_move_signal",
    2,
    DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        .signal(GO)
        .other_target(SrEcho::definition())
);

pub struct Keyed;

#[horsies::workflow]
impl DurableFunction for Keyed {
    const NAME: &'static str = "sr_keyed";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .signal(GO)
            .other_target(SrGated::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        let done = ctx
            .run_step(SrGated::step_call(Label {
                label: format!("{}:step", value.label),
            }))
            .await?;
        Ok(done)
    }
}

pub struct SrChild;

#[horsies::workflow]
impl DurableFunction for SrChild {
    const NAME: &'static str = "sr_child";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(_ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        Ok(Done { label: value.label })
    }
}

pub struct SrParent;

#[horsies::workflow]
impl DurableFunction for SrParent {
    const NAME: &'static str = "sr_parent";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .other_target(SrChild::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        let done = ctx
            .run_child(SrChild::child_call(Label {
                label: format!("{}:child", value.label),
            }))
            .await?;
        Ok(done)
    }
}

pub struct SrReturnDeclared;

#[horsies::workflow]
impl DurableFunction for SrReturnDeclared {
    const NAME: &'static str = "sr_return_declared";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = SrDeclined;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(_ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<SrDeclined>> {
        Err(RunStop::ReturnedDeclaredError(SrDeclined::Declined {
            label: value.label,
        }))
    }
}

pub struct SrReturnFailed;

#[horsies::workflow]
impl DurableFunction for SrReturnFailed {
    const NAME: &'static str = "sr_return_failed";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .other_target(SrRaiseTask::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        let done = ctx.run_step(SrRaiseTask::step_call(value)).await?;
        Ok(done)
    }
}

pub struct SrReturnNested;

#[horsies::workflow]
impl DurableFunction for SrReturnNested {
    const NAME: &'static str = "sr_return_nested";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .other_target(SrReturnFailed::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        let done = ctx
            .run_child(SrReturnFailed::child_call(Label {
                label: format!("{}:inner", value.label),
            }))
            .await?;
        Ok(done)
    }
}

pub struct SrGraph;

#[horsies::workflow]
impl Graph for SrGraph {
    const NAME: &'static str = "sr_graph";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            WORKFLOW_DEADLINE,
            Label {
                label: "check".to_owned(),
            },
        )
    }

    fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<Done> {
        let node = g.task("echo", SrEcho::node_call(value));
        g.end(&node, AllOf::new().completed(&node))
    }
}

pub struct SrAlwaysRaise;

#[horsies::workflow]
impl DurableFunction for SrAlwaysRaise {
    const NAME: &'static str = "sr_always_raise";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(_ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        panic!("sr_always_raise {}: deliberate fault", value.label)
    }
}

pub struct SrPausePoison;

#[horsies::workflow]
impl DurableFunction for SrPausePoison {
    const NAME: &'static str = "sr_pause_poison";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .other_target(SrPauseKill::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        let done = ctx.run_inline_step(SrPauseKill::inline_call(value)).await?;
        Ok(done)
    }
}

pub fn definitions() -> Definitions {
    let code_schedule = Schedule::new(
        "sr_code_sched",
        SrEcho::call(Label {
            label: "scheduled".to_owned(),
        }),
        SchedulePattern::interval(Duration::from_secs(60 * 60)),
        UTC,
        1,
    );
    Definitions::new()
        .task::<SrEcho>()
        .task::<SrDecline>()
        .task::<SrGated>()
        .task::<SrRaiseTask>()
        .task::<SrCooperate>()
        .blocking_task::<SrThreadStuck>()
        .blocking_task::<SrThreadNeighbour>()
        .task::<SrOwnCommand>()
        .task::<SrOtherTask>()
        .task::<SrPauseKill>()
        .graph::<SrGraph>()
        .durable_function::<SrSendMissing>()
        .durable_function::<SrEndHookMissing>()
        .durable_function::<SrStepDeploy>()
        .durable_function::<SrSegmenter>()
        .durable_function::<SrWaitGo>()
        .durable_function::<SrWaitRank>()
        .durable_function::<SrWaitTimeout>()
        .durable_function::<SrWaitEnd>()
        .durable_function::<SrLimited>()
        .durable_function::<SrLimitedNext>()
        .durable_function::<SrMoveSignal>()
        .durable_function::<SrMoveSignalNext>()
        .durable_function::<Keyed>()
        .durable_function::<SrChild>()
        .durable_function::<SrParent>()
        .durable_function::<SrReturnDeclared>()
        .durable_function::<SrReturnFailed>()
        .durable_function::<SrReturnNested>()
        .durable_function::<SrAlwaysRaise>()
        .durable_function::<SrPausePoison>()
        .schedules(ScheduleSet::new("test").schedule(code_schedule))
}

/// `sr_echo` only: the definitions of the outbox worker and of the schema worker.
pub fn subset_definitions() -> Definitions {
    Definitions::new().task::<SrEcho>()
}

pub fn worker() -> Worker {
    mixed_worker_seats("surface-reasons", ISO_PROCESSES, SHARED_SEATS)
}

fn crash_one_worker() -> Worker {
    mixed_worker_seats("surface-reasons-crash-one", ISO_PROCESSES, SHARED_SEATS)
        .workflows(WorkflowPolicy::new(1))
}

fn drain_clock_worker() -> Worker {
    let spec = SharedProcessSpec {
        count: 1,
        seats_per_process: SHARED_SEATS,
        max_drain_time: DRAIN_DEADLINE,
    };
    mixed_worker_seats("surface-reasons-drain-clock", ISO_PROCESSES, SHARED_SEATS)
        .shared_thread(SharedThreadProcesses::new(spec))
}

/// The app database of the outbox tests at `url`.
pub fn outbox_database(url: &str) -> AppDatabase {
    AppDatabase::new(OUTBOX_NAME, url, RelayWake::Poll(OUTBOX_POLL))
}

/// The client of a worker process of the surface-reasons programs.
pub fn create_worker_client(
    selection: Selection,
    database_url: &str,
) -> Result<Client, InvalidConfig> {
    let config = Config::new(Database::new(database_url));
    let (definitions, config) = match selection.program {
        Program::SurfaceReasonsCrashOne => (definitions(), config.worker(crash_one_worker())),
        Program::SurfaceReasonsDrainClock => (definitions(), config.worker(drain_clock_worker())),
        Program::SurfaceReasonsSubset => (subset_definitions(), config.worker(worker())),
        Program::SurfaceReasonsOutbox => {
            let url = std::env::var(OUTBOX_URL_VARIABLE)
                .unwrap_or_else(|_| panic!("{OUTBOX_URL_VARIABLE} is not set in this process"));
            (
                subset_definitions(),
                config.worker(worker()).app_database(outbox_database(&url)),
            )
        }
        Program::SurfaceReasons => (
            definitions(),
            config
                .worker(worker())
                .scheduler(Scheduler::new().check_interval(SCHEDULER_CHECK_INTERVAL)),
        ),
        other => panic!("{} is not a surface-reasons program", other.name()),
    };
    Client::create(definitions, config)
}

pub fn keyed_call(label: impl Into<String>) -> DurableFunctionCall<Label, Done, NoError> {
    Keyed::call(Label {
        label: label.into(),
    })
}

/// The call of `sr_echo` with `label`.
pub fn echo_call(label: &str) -> TaskCall<Label, Done, NoError> {
    SrEcho::call(label_of(label))
}

pub fn label_of(label: &str) -> Label {
    Label {
        label: label.to_owned(),
    }
}
