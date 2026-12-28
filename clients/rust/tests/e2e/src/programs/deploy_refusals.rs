//! Scenario REF-01 deployment refusals: a full build, a subset worker and a worker whose workflow version conflicts.
//!
//! The full build has `ref01_known_task`, `ref01_absent_task`, `ref01_known_flow` version 1 and `ref01_absent_flow`
//! version 1. The subset worker registers only `ref01_known_task` and `ref01_known_flow` version 1. The conflict
//! worker declares `ref01_known_flow` version 1 with another deadline.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    Execution, NoError, Queue, Retention, RunLimit, RunStop, SchedulePattern, Task, TaskCall,
    TaskSpec, WhenFull, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::BODY_TIMEOUT;

pub const QUEUE_NAME: &str = "ref01_queue";
pub const ABSENT_QUEUE_NAME: &str = "ref01_absent_queue";
pub const QUEUE: Queue = Queue::new(QUEUE_NAME, 5);
pub const ABSENT_QUEUE: Queue = Queue::new(ABSENT_QUEUE_NAME, 5);
pub const LIMIT_NAME: &str = "ref01_limit";
pub const LIMIT: RunLimit = RunLimit::new(LIMIT_NAME, 2, WhenFull::Refuse);
pub const ABSENT_LIMIT: &str = "ref01_absent_limit";
pub const ABSENT_SCHEDULE: &str = "ref01_absent_schedule";
pub const ABSENT_TASK_NAME: &str = "ref01_absent_task";
pub const KNOWN_TASK_NAME: &str = "ref01_known_task";
pub const KNOWN_WORKFLOW_NAME: &str = "ref01_known_flow";
pub const ABSENT_WORKFLOW_NAME: &str = "ref01_absent_flow";
pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(5 * 60);
pub const CONFLICT_DEADLINE: Duration = Duration::from_secs(7 * 60);
pub const REGISTERED_RETENTION: Retention = Retention::days(7);
pub const ABSENT_RETENTION: Retention = Retention::days(9);
pub const SCHEDULE_NAME: &str = "ref01_data_schedule";

pub fn pattern() -> SchedulePattern {
    SchedulePattern::interval(Duration::from_secs(60))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefIn {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefOut {
    pub label: String,
}

pub struct KnownTask;

#[perennial::task]
impl Task for KnownTask {
    const NAME: &'static str = KNOWN_TASK_NAME;
    type Input = RefIn;
    type Output = RefOut;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
            .queue(QUEUE)
            .retention(REGISTERED_RETENTION)
            .run_limit(LIMIT)
    }

    async fn run(_attempt: Attempt, value: RefIn) -> Result<RefOut, AttemptStop<NoError>> {
        Ok(RefOut { label: value.label })
    }
}

pub struct AbsentTask;

#[perennial::task]
impl Task for AbsentTask {
    const NAME: &'static str = ABSENT_TASK_NAME;
    type Input = RefIn;
    type Output = RefOut;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
            .queue(QUEUE)
            .retention(REGISTERED_RETENTION)
            .run_limit(LIMIT)
    }

    async fn run(_attempt: Attempt, value: RefIn) -> Result<RefOut, AttemptStop<NoError>> {
        Ok(RefOut { label: value.label })
    }
}

pub struct KnownFlow;

#[perennial::workflow]
impl DurableFunction for KnownFlow {
    const NAME: &'static str = KNOWN_WORKFLOW_NAME;
    const VERSION: u16 = 1;
    type Input = RefIn;
    type Output = RefOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .retention(REGISTERED_RETENTION)
    }

    async fn run(_ctx: WorkflowContext, value: RefIn) -> Result<RefOut, RunStop<NoError>> {
        Ok(RefOut { label: value.label })
    }
}

pub struct AbsentFlow;

#[perennial::workflow]
impl DurableFunction for AbsentFlow {
    const NAME: &'static str = ABSENT_WORKFLOW_NAME;
    const VERSION: u16 = 1;
    type Input = RefIn;
    type Output = RefOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .retention(REGISTERED_RETENTION)
    }

    async fn run(_ctx: WorkflowContext, value: RefIn) -> Result<RefOut, RunStop<NoError>> {
        Ok(RefOut { label: value.label })
    }
}

pub struct ConflictFlow;

#[perennial::workflow]
impl DurableFunction for ConflictFlow {
    const NAME: &'static str = KNOWN_WORKFLOW_NAME;
    const VERSION: u16 = 1;
    type Input = RefIn;
    type Output = RefOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, CONFLICT_DEADLINE)
            .retention(REGISTERED_RETENTION)
    }

    async fn run(_ctx: WorkflowContext, value: RefIn) -> Result<RefOut, RunStop<NoError>> {
        Ok(RefOut { label: value.label })
    }
}

pub fn full_definitions() -> Definitions {
    Definitions::new()
        .task::<KnownTask>()
        .task::<AbsentTask>()
        .durable_function::<KnownFlow>()
        .durable_function::<AbsentFlow>()
}

pub fn subset_definitions() -> Definitions {
    Definitions::new()
        .task::<KnownTask>()
        .durable_function::<KnownFlow>()
}

pub fn conflict_definitions() -> Definitions {
    Definitions::new().durable_function::<ConflictFlow>()
}

pub fn worker() -> Worker {
    mixed_worker_seats("ref01-worker", 1, 2)
}

pub fn known_task_call(label: impl Into<String>) -> TaskCall<RefIn, RefOut, NoError> {
    KnownTask::call(RefIn {
        label: label.into(),
    })
}

pub fn absent_task_call(label: impl Into<String>) -> TaskCall<RefIn, RefOut, NoError> {
    AbsentTask::call(RefIn {
        label: label.into(),
    })
}

pub fn known_flow_call(label: impl Into<String>) -> DurableFunctionCall<RefIn, RefOut, NoError> {
    KnownFlow::call(RefIn {
        label: label.into(),
    })
}

pub fn absent_flow_call(label: impl Into<String>) -> DurableFunctionCall<RefIn, RefOut, NoError> {
    AbsentFlow::call(RefIn {
        label: label.into(),
    })
}
