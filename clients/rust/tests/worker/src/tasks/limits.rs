//! A run limit keyed by an input field, made by a send and by a durable step (v0.9.0): one key value takes one limit
//! key on both paths.

use std::time::Duration;

use horsies::{
    Attempt, AttemptStop, DurableFunction, DurableFunctionSpec, Execution, NoError, Retention,
    RunLimit, RunStop, StepError, StopRequestAnswer, Task, TaskSpec, WhenFull, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;
use crate::tasks::cancel::{CANCEL_WAIT, STATE_POLL};

/// One open run per value of the input field `tenant`; a full key makes the next run wait.
pub const TENANT_LIMIT: RunLimit = RunLimit::new("e2e_one_key_tenant", 1, WhenFull::Wait);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KeyedInput {
    pub tenant: String,
    pub reference: String,
    /// The run holds its place until a stop request reaches it (bounded by [`CANCEL_WAIT`]).
    pub hold: bool,
}

fn tenant_of(input: &KeyedInput) -> String {
    input.tenant.clone()
}

/// A task under [`TENANT_LIMIT`]; it answers its reference.
pub struct KeyedWork;
#[horsies::task]
impl Task for KeyedWork {
    const NAME: &'static str = "e2e_one_key_work";
    type Input = KeyedInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(300))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
            .run_limit(TENANT_LIMIT.per_key("tenant", tenant_of))
    }
    async fn run(attempt: Attempt, input: KeyedInput) -> Result<String, AttemptStop<NoError>> {
        if input.hold {
            let deadline = tokio::time::Instant::now() + CANCEL_WAIT;
            while tokio::time::Instant::now() < deadline {
                if let StopRequestAnswer::StopRequested(_) = attempt.stop_request() {
                    break;
                }
                tokio::time::sleep(STATE_POLL).await;
            }
        }
        Ok(input.reference)
    }
}

/// A durable function that runs [`KeyedWork`] as a step with its own input; it answers the step's reference.
pub struct KeyedStepFlow;
#[horsies::workflow]
impl DurableFunction for KeyedStepFlow {
    const NAME: &'static str = "e2e_one_key_flow";
    const VERSION: u16 = 1;
    type Input = KeyedInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Isolated, Duration::from_secs(300))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    async fn run(ctx: WorkflowContext, input: KeyedInput) -> Result<String, RunStop<NoError>> {
        match ctx.run_step(KeyedWork::step_call(input)).await {
            Ok(reference) => Ok(reference),
            Err(StepError::Failed(error)) => match error {},
            Err(StepError::NotCompleted(failure)) => Err(failure.into()),
        }
    }
}
