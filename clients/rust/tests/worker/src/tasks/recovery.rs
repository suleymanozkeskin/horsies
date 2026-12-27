//! Recovery-queue tasks for `Instance::RecoveryQueues` (v0.9.0).

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Execution, NoError, Retention, Task,
    TaskSpec, blocking,
};
use serde::{Deserialize, Serialize};

use crate::instance::{RECOVERY_DEFAULT_QUEUE, RECOVERY_QUEUE};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryStepInput {
    pub label: String,
    pub sleep_ms: u64,
}

pub struct RecoveryHealthcheck;
#[perennial::task]
impl Task for RecoveryHealthcheck {
    const NAME: &'static str = "e2e_recovery_healthcheck";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(RECOVERY_DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok("ready".to_owned())
    }
}

pub struct RecoveryWfStep;
#[perennial::task]
impl BlockingTask for RecoveryWfStep {
    const NAME: &'static str = "e2e_recovery_wf_step";
    type Input = RecoveryStepInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
            .queue(RECOVERY_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    fn run(
        _attempt: blocking::Attempt,
        input: RecoveryStepInput,
    ) -> Result<String, AttemptStop<NoError>> {
        if input.sleep_ms > 0 {
            std::thread::sleep(Duration::from_millis(input.sleep_ms));
        }
        Ok(format!("done_{}", input.label))
    }
}
