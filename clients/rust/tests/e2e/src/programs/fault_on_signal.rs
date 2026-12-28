//! A durable function whose code fails when a signal arrives, so the test decides when its run is quarantined.
//!
//! `fault_on_signal(Label)` waits for the signal `surface_fail` and panics.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    BoundedWaitAnswer, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    Execution, NoError, RunStop, Signal, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::WORKFLOW_DEADLINE;

/// The bound of the wait for the signal: far above the scenario, so only the signal ends it.
pub const SIGNAL_WINDOW: Duration = Duration::from_secs(5 * 60);
/// The smallest count of the worker profile: no work of the program is isolated.
pub const ISOLATED_PROCESSES: u32 = 1;
/// Room for the wake-ups of the one open run.
pub const SEATS_PER_SHARED_PROCESS: u32 = 4;
pub const FAIL: Signal<FailPayload, Infallible> = Signal::new("surface_fail", 1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailPayload {
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

pub struct FaultOnSignal;
#[perennial::workflow]
impl DurableFunction for FaultOnSignal {
    const NAME: &'static str = "surface_fault_on_signal";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Label;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(FAIL)
    }

    async fn run(ctx: WorkflowContext, input: Label) -> Result<Label, RunStop<NoError>> {
        match ctx.wait(FAIL.arrival(), SIGNAL_WINDOW).await {
            BoundedWaitAnswer::Member(_received) => {
                panic!("fault_on_signal {}: deliberate fault", input.label)
            }
            BoundedWaitAnswer::TimeReached(_reached) => Ok(input),
        }
    }
}

pub fn definitions() -> Definitions {
    Definitions::new().durable_function::<FaultOnSignal>()
}

pub fn worker() -> Worker {
    mixed_worker_seats(
        "surface-fault-on-signal",
        ISOLATED_PROCESSES,
        SEATS_PER_SHARED_PROCESS,
    )
}

pub fn fault_on_signal_call(label: &str) -> DurableFunctionCall<Label, Label, NoError> {
    FaultOnSignal::call(Label {
        label: label.to_owned(),
    })
}
