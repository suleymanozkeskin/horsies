//! Recovery-queue tasks for `Instance::RecoveryQueues` (v0.9.0).

use std::time::Duration;

use horsies::{
    blocking, Attempt, BlockingTask, Execution, NoError, OnStopRequest, Queue, Retention, Retry,
    Task, TaskDefinitionSpec,
};
use serde::{Deserialize, Serialize};

use crate::instance::{RECOVERY_DEFAULT_QUEUE, RECOVERY_QUEUE};

fn isolated_on(queue: Queue) -> Execution<horsies::AnyBody> {
    Execution::isolated(queue, Duration::from_secs(2), OnStopRequest::KillAfterGrace)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryStepInput {
    pub label: String,
    pub sleep_ms: u64,
}

pub struct RecoveryHealthcheck;
impl Task for RecoveryHealthcheck {
    const NAME: &'static str = "e2e_recovery_healthcheck";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_on(RECOVERY_DEFAULT_QUEUE),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, NoError> {
        Ok("ready".to_owned())
    }
}

pub struct RecoveryWfStep;
impl BlockingTask for RecoveryWfStep {
    const NAME: &'static str = "e2e_recovery_wf_step";
    type Input = RecoveryStepInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self, horsies::BlockingBody> {
        TaskDefinitionSpec::new_blocking(
            isolated_on(RECOVERY_QUEUE),
            Duration::from_secs(60),
            Retry::none(),
            Retention::days(7),
        )
    }
    fn run(_attempt: blocking::Attempt, input: RecoveryStepInput) -> Result<String, NoError> {
        if input.sleep_ms > 0 {
            std::thread::sleep(Duration::from_millis(input.sleep_ms));
        }
        Ok(format!("done_{}", input.label))
    }
}
