//! Scenario FLT-09: one task that stands at the gate `bound:<label>` and has no retry, so the loss of its worker
//! ends it.

use perennial::{
    Attempt, AttemptStop, Definitions, Execution, NoError, Task, TaskRunRef, TaskSpec, Worker,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{GATED_BODY_TIMEOUT, effect_core};

pub const BOUND_STAGE: &str = "bound";
pub const ISOLATED_PROCESSES: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub stage: String,
    pub label: String,
}

pub fn bound_gate(label: &str) -> String {
    format!("{BOUND_STAGE}:{label}")
}

pub mod isolated {
    use super::*;

    pub struct Hold;
    #[perennial::task]
    impl Task for Hold {
        const NAME: &'static str = "flt09_hold";
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT)
        }

        async fn run(attempt: Attempt, input: Label) -> Result<Done, AttemptStop<NoError>> {
            let gate = bound_gate(&input.label);
            effect_core(BOUND_STAGE, &input.label, &attempt, Some(&gate)).await;
            Ok(Done {
                stage: BOUND_STAGE.to_owned(),
                label: input.label,
            })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new().task::<Hold>()
    }
    pub fn hold_call(label: Label) -> perennial::TaskCall<Label, Done, NoError> {
        Hold::call(label)
    }
}

pub fn definitions() -> Definitions {
    isolated::definitions()
}
pub fn worker() -> Worker {
    mixed_worker_seats("flt09", ISOLATED_PROCESSES, 2)
}
pub fn hold_call(label: Label) -> perennial::TaskCall<Label, Done, NoError> {
    isolated::hold_call(label)
}
pub type HoldTaskRef = TaskRunRef<Label, Done, NoError>;
pub fn hold_ref(id: perennial::TaskRunId) -> HoldTaskRef {
    isolated::Hold::ref_of(id)
}
