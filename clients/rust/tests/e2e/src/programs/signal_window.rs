//! A member end or a timer, and a signal, that one wake-up of a durable function finds together.
//!
//! - `ChildVsSignal` starts the child function `Child` (one gated step) and waits for the first of the child and a
//!   `Nudge`; when the child wins, it waits for a `Nudge` again, so it reads a signal that the first wait left in the
//!   buffer.
//! - `StepVsSignal` does the same with the gated step `Step` in place of the child.
//! - `AllVsSignal` starts the gated step `Step` and waits for all of its steps, or early for a `Nudge`; then it goes on
//!   as `StepVsSignal`.
//! - `TimerVsSignal` waits for a `Nudge` until its input time. The buffer of `Nudge` holds one signal.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    Attempt, AttemptStop, ChildAtParentEnd, Definitions, DurableFunction, DurableFunctionSpec,
    Execution, FirstOf1, FirstOf2, NoError, RunStop, Signal, StopRequestAnswer, Task, TaskSpec,
    Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, StoppableGateAnswer};
use crate::programs::common::{
    GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, mixed_worker, start_only,
};

/// The until bound of the first wait: far above the scenario, so only the member or the signal ends it.
pub const WAIT_WINDOW: Duration = Duration::from_secs(5 * 60);

/// The until bound of the second wait. The signal is in the buffer before it opens, so it ends at once; only a signal
/// that the first wait lost lets it reach the bound.
pub const BUFFERED_NUDGE_WINDOW: Duration = Duration::from_secs(5);
pub const STAGE: &str = "win_step";
const ISOLATED_PROCESSES: u32 = 1;

pub const NUDGE: Signal<Nudge, Infallible> = Signal::new("win_nudge", 1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Nudge {
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub stage: String,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimerIn {
    pub label: String,
    pub timeout_ms: u64,
}

/// What ended the first wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Winner {
    Member,
    Signal,
    Timer,
}

/// What ended the first wait, and the text of the signal that each wait took.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowOut {
    pub winner: Winner,
    pub first_nudge: Option<String>,
    pub second_nudge: Option<String>,
}

pub fn gate_name(label: &str) -> String {
    format!("{STAGE}:{label}")
}

fn done(label: String) -> Done {
    Done {
        stage: STAGE.to_owned(),
        label,
    }
}

pub struct Step;

#[horsies::task]
impl Task for Step {
    const NAME: &'static str = "win_step";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        let label = value.label;
        start_only(STAGE, &label, &attempt).await;
        let stopped = || matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_));
        match ledger::wait_gate_or_stop(&gate_name(&label), stopped).await {
            Ok(StoppableGateAnswer::Open) => {}
            Ok(StoppableGateAnswer::Stopped(_)) => return Ok(done(label)),
            Ok(StoppableGateAnswer::TimedOut(closed)) => {
                panic!("{STAGE} {label}: the gate {} was never opened", closed.gate)
            }
            Err(error) => panic!("{STAGE} {label}: the gate: {error}"),
        }
        apply(STAGE, &label, &attempt).await;
        Ok(done(label))
    }
}

pub struct Child;

#[horsies::workflow]
impl DurableFunction for Child {
    const NAME: &'static str = "win_child";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        match ctx.run_step(Step::step_call(value)).await {
            Ok(ended) => Ok(ended),
            Err(failure) => Err(failure.into()),
        }
    }
}

/// The second wait, after a member end won the first: the signal that the first wait left in the buffer.
async fn buffered_nudge(ctx: &WorkflowContext) -> WindowOut {
    let second_nudge = match ctx
        .wait_first((NUDGE.arrival(),), BUFFERED_NUDGE_WINDOW)
        .await
    {
        FirstOf1::First(received) => Some(received.payload.value),
        FirstOf1::TimeReached(_) => None,
    };
    WindowOut {
        winner: Winner::Member,
        first_nudge: None,
        second_nudge,
    }
}

fn taken(nudge: Nudge) -> WindowOut {
    WindowOut {
        winner: Winner::Signal,
        first_nudge: Some(nudge.value),
        second_nudge: None,
    }
}

const TIMED_OUT: WindowOut = WindowOut {
    winner: Winner::Timer,
    first_nudge: None,
    second_nudge: None,
};

pub struct ChildVsSignal;

#[horsies::workflow]
impl DurableFunction for ChildVsSignal {
    const NAME: &'static str = "win_child_vs_signal";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = WindowOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .signal(NUDGE)
            .other_target(Child::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<WindowOut, RunStop<NoError>> {
        let pending = ctx
            .start_child(Child::child_call(value), ChildAtParentEnd::Cancel)
            .await;
        match ctx
            .wait_first((pending, NUDGE.arrival()), WAIT_WINDOW)
            .await
        {
            FirstOf2::First(_) => Ok(buffered_nudge(&ctx).await),
            FirstOf2::Second(received) => Ok(taken(received.payload)),
            FirstOf2::TimeReached(_) => Ok(TIMED_OUT),
        }
    }
}

pub struct StepVsSignal;

#[horsies::workflow]
impl DurableFunction for StepVsSignal {
    const NAME: &'static str = "win_step_vs_signal";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = WindowOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .signal(NUDGE)
            .other_target(Step::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<WindowOut, RunStop<NoError>> {
        let pending = ctx.start_step(Step::step_call(value)).await;
        match ctx
            .wait_first((pending, NUDGE.arrival()), WAIT_WINDOW)
            .await
        {
            FirstOf2::First(_) => Ok(buffered_nudge(&ctx).await),
            FirstOf2::Second(received) => Ok(taken(received.payload)),
            FirstOf2::TimeReached(_) => Ok(TIMED_OUT),
        }
    }
}

pub struct AllVsSignal;

#[horsies::workflow]
impl DurableFunction for AllVsSignal {
    const NAME: &'static str = "win_all_vs_signal";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = WindowOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .signal(NUDGE)
            .other_target(Step::definition())
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<WindowOut, RunStop<NoError>> {
        let pending = ctx.start_step(Step::step_call(value)).await;
        match ctx
            .wait_all_or_signal((pending,), NUDGE.arrival(), WAIT_WINDOW)
            .await
        {
            FirstOf2::First(_) => Ok(buffered_nudge(&ctx).await),
            FirstOf2::Second(received) => Ok(taken(received.payload)),
            FirstOf2::TimeReached(_) => Ok(TIMED_OUT),
        }
    }
}

pub struct TimerVsSignal;

#[horsies::workflow]
impl DurableFunction for TimerVsSignal {
    const NAME: &'static str = "win_timer_vs_signal";
    const VERSION: u16 = 1;
    type Input = TimerIn;
    type Output = WindowOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(NUDGE)
    }

    async fn run(ctx: WorkflowContext, value: TimerIn) -> Result<WindowOut, RunStop<NoError>> {
        let until = Duration::from_millis(value.timeout_ms);
        match ctx.wait_first((NUDGE.arrival(),), until).await {
            FirstOf1::First(received) => Ok(taken(received.payload)),
            FirstOf1::TimeReached(_) => Ok(TIMED_OUT),
        }
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<Step>()
        .durable_function::<Child>()
        .durable_function::<ChildVsSignal>()
        .durable_function::<StepVsSignal>()
        .durable_function::<AllVsSignal>()
        .durable_function::<TimerVsSignal>()
}

/// The worker of these definitions, with shared async seats.
pub fn worker() -> Worker {
    mixed_worker("win", ISOLATED_PROCESSES)
}
