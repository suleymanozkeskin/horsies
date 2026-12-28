//! Scenario RET-01: retention under a running worker.
//!
//! The short task and workflow classes keep one day, the keyed workflow class two days and the forever task class
//! forever. The workflow `ret01_parent` starts `ret01_hold` with `ChildAtParentEnd::KeepRunning` and ends while its
//! child waits for the signal `ret01_go`. The workflow `ret01_lone` of the short class has no child: it ends in the
//! same range as the parent. The task `ret01_keyed_task` records its start in the ledger.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BoundedWaitAnswer, ChildAtParentEnd, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, MatchKeyRequired, NoError,
    Retention, RunStop, Signal, Task, TaskCall, TaskSpec, Worker, WorkflowContext, WorkflowRunId,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{BODY_TIMEOUT, GATED_BODY_TIMEOUT, apply, start_only, wait_at_gate};

pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(60 * 24 * 60 * 60);
pub const HOLD_WINDOW: Duration = Duration::from_secs(30 * 24 * 60 * 60);
pub const SHORT: Retention = Retention::days(1);
pub const KEYED_CLASS: Retention = Retention::days(2);
pub const PROBE_CLASS: Retention = Retention::days(3);
pub const FOREVER: Retention = Retention::forever();
pub const KEY_KEEP: Duration = Duration::from_secs(20 * 24 * 60 * 60);
pub const SIGNAL_NAME: &str = "ret01_go";
pub const PROBE_GATE: &str = "ret01_probe";

pub const GO: Signal<Go, Infallible, MatchKeyRequired> =
    Signal::new(SIGNAL_NAME, 4).match_key_required();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Go {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetIn {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetOut {
    pub label: String,
}

pub struct ShortTask;

#[perennial::task]
impl Task for ShortTask {
    const NAME: &'static str = "ret01_short_task";
    type Input = RetIn;
    type Output = RetOut;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT).retention(SHORT)
    }

    async fn run(_attempt: Attempt, value: RetIn) -> Result<RetOut, AttemptStop<NoError>> {
        Ok(RetOut { label: value.label })
    }
}

pub struct ForeverTask;

#[perennial::task]
impl Task for ForeverTask {
    const NAME: &'static str = "ret01_forever_task";
    type Input = RetIn;
    type Output = RetOut;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT).retention(FOREVER)
    }

    async fn run(_attempt: Attempt, value: RetIn) -> Result<RetOut, AttemptStop<NoError>> {
        Ok(RetOut { label: value.label })
    }
}

pub struct ProbeTask;

#[perennial::task]
impl Task for ProbeTask {
    const NAME: &'static str = "ret01_probe";
    type Input = RetIn;
    type Output = RetOut;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retention(PROBE_CLASS)
    }

    async fn run(attempt: Attempt, value: RetIn) -> Result<RetOut, AttemptStop<NoError>> {
        start_only("ret01_probe", &value.label, &attempt).await;
        wait_at_gate("ret01_probe", &value.label, PROBE_GATE).await;
        apply("ret01_probe", &value.label, &attempt).await;
        Ok(RetOut { label: value.label })
    }
}

pub struct KeyedTask;

#[perennial::task]
impl Task for KeyedTask {
    const NAME: &'static str = "ret01_keyed_task";
    type Input = RetIn;
    type Output = RetOut;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT).retention(SHORT)
    }

    async fn run(attempt: Attempt, value: RetIn) -> Result<RetOut, AttemptStop<NoError>> {
        start_only("ret01_keyed_task", &value.label, &attempt).await;
        Ok(RetOut { label: value.label })
    }
}

pub struct QuickTask;

#[perennial::task]
impl Task for QuickTask {
    const NAME: &'static str = "ret01_quick_task";
    type Input = RetIn;
    type Output = RetOut;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT).retention(PROBE_CLASS)
    }

    async fn run(_attempt: Attempt, value: RetIn) -> Result<RetOut, AttemptStop<NoError>> {
        Ok(RetOut { label: value.label })
    }
}

pub struct LoneFlow;

#[perennial::workflow]
impl DurableFunction for LoneFlow {
    const NAME: &'static str = "ret01_lone";
    const VERSION: u16 = 1;
    type Input = RetIn;
    type Output = RetOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).retention(SHORT)
    }

    async fn run(_ctx: WorkflowContext, value: RetIn) -> Result<RetOut, RunStop<NoError>> {
        Ok(RetOut { label: value.label })
    }
}

pub struct KeyedFlow;

#[perennial::workflow]
impl DurableFunction for KeyedFlow {
    const NAME: &'static str = "ret01_keyed_flow";
    const VERSION: u16 = 1;
    type Input = RetIn;
    type Output = RetOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).retention(KEYED_CLASS)
    }

    async fn run(_ctx: WorkflowContext, value: RetIn) -> Result<RetOut, RunStop<NoError>> {
        Ok(RetOut { label: value.label })
    }
}

pub struct Hold;

#[perennial::workflow]
impl DurableFunction for Hold {
    const NAME: &'static str = "ret01_hold";
    const VERSION: u16 = 1;
    type Input = RetIn;
    type Output = RetOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .retention(SHORT)
            .signal(GO)
    }

    async fn run(ctx: WorkflowContext, value: RetIn) -> Result<RetOut, RunStop<NoError>> {
        match ctx
            .wait(GO.arrival_matching(&value.label), HOLD_WINDOW)
            .await
        {
            BoundedWaitAnswer::Member(_) => Ok(RetOut { label: value.label }),
            BoundedWaitAnswer::TimeReached(_) => {
                panic!("ret01_hold {}: no signal within the window", value.label)
            }
        }
    }
}

pub struct Parent;

#[perennial::workflow]
impl DurableFunction for Parent {
    const NAME: &'static str = "ret01_parent";
    const VERSION: u16 = 1;
    type Input = RetIn;
    type Output = RetOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .retention(SHORT)
            .other_target(Hold::definition())
    }

    async fn run(ctx: WorkflowContext, value: RetIn) -> Result<RetOut, RunStop<NoError>> {
        let _pending = ctx
            .start_child(
                Hold::child_call(value.clone()),
                ChildAtParentEnd::KeepRunning,
            )
            .await;
        Ok(RetOut { label: value.label })
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<ShortTask>()
        .task::<ForeverTask>()
        .task::<ProbeTask>()
        .task::<KeyedTask>()
        .task::<QuickTask>()
        .durable_function::<LoneFlow>()
        .durable_function::<KeyedFlow>()
        .durable_function::<Hold>()
        .durable_function::<Parent>()
}

pub fn worker() -> Worker {
    mixed_worker_seats("ret01-worker", 1, 4)
}

pub fn short_task_call(label: impl Into<String>) -> TaskCall<RetIn, RetOut, NoError> {
    ShortTask::call(RetIn {
        label: label.into(),
    })
}

pub fn forever_task_call(label: impl Into<String>) -> TaskCall<RetIn, RetOut, NoError> {
    ForeverTask::call(RetIn {
        label: label.into(),
    })
}

pub fn probe_task_call(label: impl Into<String>) -> TaskCall<RetIn, RetOut, NoError> {
    ProbeTask::call(RetIn {
        label: label.into(),
    })
}

pub fn keyed_task_call(label: impl Into<String>) -> TaskCall<RetIn, RetOut, NoError> {
    KeyedTask::call(RetIn {
        label: label.into(),
    })
}

pub fn quick_task_call(label: impl Into<String>) -> TaskCall<RetIn, RetOut, NoError> {
    QuickTask::call(RetIn {
        label: label.into(),
    })
}

pub fn lone_flow_call(label: impl Into<String>) -> DurableFunctionCall<RetIn, RetOut, NoError> {
    LoneFlow::call(RetIn {
        label: label.into(),
    })
}

pub fn keyed_flow_call(label: impl Into<String>) -> DurableFunctionCall<RetIn, RetOut, NoError> {
    KeyedFlow::call(RetIn {
        label: label.into(),
    })
}

pub fn parent_call(label: impl Into<String>) -> DurableFunctionCall<RetIn, RetOut, NoError> {
    Parent::call(RetIn {
        label: label.into(),
    })
}

pub type RetRef = DurableRunRef<RetIn, RetOut, NoError>;
pub type TaskRef = perennial::TaskRunRef<RetIn, RetOut, NoError>;

pub fn hold_ref(id: WorkflowRunId) -> RetRef {
    Hold::ref_of(id)
}

pub fn hold_definition() -> perennial::DefinitionRef<RetRef> {
    Hold::definition()
}
