//! Scenario RET-01: one record for each retention period under a running worker.
//!
//! The task `ret01p_default` names no retention, so it takes the default of its definitions. The task
//! `ret01p_month_task` and the workflow `ret01p_month_flow` keep 30 days. The task `ret01p_forever` keeps its record
//! forever. The tasks of 2 and 25 days are short of the default and of the month: when the range of one of them is
//! dropped, a drop pass ran at a time at which the longer record is inside its period.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    Execution, NoError, Retention, RunStop, Task, TaskCall, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::BODY_TIMEOUT;

pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(60 * 24 * 60 * 60);
pub const BEFORE_DEFAULT: Retention = Retention::days(2);
pub const MONTH: Retention = Retention::days(30);
pub const BEFORE_MONTH: Retention = Retention::days(25);
pub const FOREVER: Retention = Retention::forever();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeriodIn {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeriodOut {
    pub label: String,
}

macro_rules! period_task {
    ($task:ident, $name:literal $(, $retention:expr)?) => {
        pub struct $task;

        #[perennial::task]
        impl Task for $task {
            const NAME: &'static str = $name;
            type Input = PeriodIn;
            type Output = PeriodOut;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new(Execution::Shared, BODY_TIMEOUT)$(.retention($retention))?
            }

            async fn run(
                _attempt: Attempt,
                value: PeriodIn,
            ) -> Result<PeriodOut, AttemptStop<NoError>> {
                Ok(PeriodOut { label: value.label })
            }
        }
    };
}

period_task!(DefaultTask, "ret01p_default");
period_task!(TwoDayTask, "ret01p_two_day", BEFORE_DEFAULT);
period_task!(MonthTask, "ret01p_month_task", MONTH);
period_task!(TwentyFiveDayTask, "ret01p_twenty_five_day", BEFORE_MONTH);
period_task!(ForeverTask, "ret01p_forever", FOREVER);

pub struct MonthFlow;

#[perennial::workflow]
impl DurableFunction for MonthFlow {
    const NAME: &'static str = "ret01p_month_flow";
    const VERSION: u16 = 1;
    type Input = PeriodIn;
    type Output = PeriodOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).retention(MONTH)
    }

    async fn run(_ctx: WorkflowContext, value: PeriodIn) -> Result<PeriodOut, RunStop<NoError>> {
        Ok(PeriodOut { label: value.label })
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<DefaultTask>()
        .task::<TwoDayTask>()
        .task::<MonthTask>()
        .task::<TwentyFiveDayTask>()
        .task::<ForeverTask>()
        .durable_function::<MonthFlow>()
}

pub fn worker() -> Worker {
    mixed_worker_seats("ret01p-worker", 1, 4)
}

pub type PeriodCall = TaskCall<PeriodIn, PeriodOut, NoError>;
pub type PeriodRef = perennial::TaskRunRef<PeriodIn, PeriodOut, NoError>;

fn input(label: &str) -> PeriodIn {
    PeriodIn {
        label: label.to_owned(),
    }
}

pub fn default_call() -> PeriodCall {
    DefaultTask::call(input("default"))
}

pub fn two_day_call() -> PeriodCall {
    TwoDayTask::call(input("two"))
}

pub fn month_call() -> PeriodCall {
    MonthTask::call(input("month"))
}

pub fn twenty_five_day_call() -> PeriodCall {
    TwentyFiveDayTask::call(input("twenty-five"))
}

pub fn forever_call() -> PeriodCall {
    ForeverTask::call(input("forever"))
}

pub fn month_flow_call() -> DurableFunctionCall<PeriodIn, PeriodOut, NoError> {
    MonthFlow::call(input("flow"))
}
