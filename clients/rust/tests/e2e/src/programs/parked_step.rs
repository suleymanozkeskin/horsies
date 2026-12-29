//! Scenario CTL-05 parked steps: a claimed step and a retry-due step across a pause and resume.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, Execution, IsolatedProcesses, NoError, PerennialError, Retry, RunStop,
    SharedAsyncProcesses, SharedProcessSpec, SharedThreadProcesses, StepError, Task, TaskCall,
    TaskRunRef, TaskSpec, Worker, WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only, wait_at_gate,
};

pub const RETRY_DELAY: Duration = Duration::from_secs(3);
pub const BLOCKER_GATE: &str = "parked_blocker";
pub const SHARED_SEATS: u32 = 4;
pub const PREFETCH_BUFFER: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimIn {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepDone {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum ParkedError {
    #[perennial(code = "PARKED_BUSY")]
    Busy { key: String },
}

fn retry_policy() -> Retry<ParkedError> {
    Retry::fixed(2, RETRY_DELAY).on(ParkedError::PARKED_BUSY)
}

pub mod async_program {
    use super::*;

    pub struct Blocker;

    #[perennial::task]
    impl Task for Blocker {
        const NAME: &'static str = "parked_blocker";
        type Input = ClaimIn;
        type Output = StepDone;
        type Error = NoError;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT)
        }

        async fn run(attempt: Attempt, value: ClaimIn) -> Result<StepDone, AttemptStop<NoError>> {
            start_only("blocker", &value.key, &attempt).await;
            wait_at_gate("blocker", &value.key, BLOCKER_GATE).await;
            apply("blocker", &value.key, &attempt).await;
            Ok(StepDone { key: value.key })
        }
    }

    pub struct Step;

    #[perennial::task]
    impl Task for Step {
        const NAME: &'static str = "parked_step";
        type Input = ClaimIn;
        type Output = StepDone;
        type Error = NoError;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Isolated, BODY_TIMEOUT)
        }

        async fn run(attempt: Attempt, value: ClaimIn) -> Result<StepDone, AttemptStop<NoError>> {
            start_only("step", &value.key, &attempt).await;
            apply("step", &value.key, &attempt).await;
            Ok(StepDone { key: value.key })
        }
    }

    pub struct RetryStep;

    #[perennial::task]
    impl Task for RetryStep {
        const NAME: &'static str = "parked_retry_step";
        type Input = ClaimIn;
        type Output = StepDone;
        type Error = ParkedError;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Isolated, BODY_TIMEOUT).retry(retry_policy())
        }

        async fn run(
            attempt: Attempt,
            value: ClaimIn,
        ) -> Result<StepDone, AttemptStop<ParkedError>> {
            start_only("retry_step", &value.key, &attempt).await;
            if attempt.number() == 1 {
                return Err(AttemptStop::Failed(ParkedError::Busy { key: value.key }));
            }
            apply("retry_step", &value.key, &attempt).await;
            Ok(StepDone { key: value.key })
        }
    }

    pub struct ParkedRun;

    #[perennial::workflow]
    impl DurableFunction for ParkedRun {
        const NAME: &'static str = "parked_run";
        const VERSION: u16 = 1;
        type Input = ClaimIn;
        type Output = StepDone;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                .other_target(Step::definition())
        }

        async fn run(ctx: WorkflowContext, value: ClaimIn) -> Result<StepDone, RunStop<NoError>> {
            let pending = ctx.start_step(Step::step_call(value)).await;
            let outcomes = ctx.wait_all_list(vec![pending]).await;
            match outcomes.into_iter().next() {
                Some(Ok(done)) => Ok(done),
                Some(Err(failure)) => Err(failure.into()),
                None => panic!("parked_run: no outcome from wait_all_list"),
            }
        }
    }

    pub struct ParkedDueRetry;

    #[perennial::workflow]
    impl DurableFunction for ParkedDueRetry {
        const NAME: &'static str = "parked_due_retry";
        const VERSION: u16 = 1;
        type Input = ClaimIn;
        type Output = StepDone;
        type Error = ParkedError;

        fn spec() -> DurableFunctionSpec<Self> {
            DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                .other_target(RetryStep::definition())
        }

        async fn run(
            ctx: WorkflowContext,
            value: ClaimIn,
        ) -> Result<StepDone, RunStop<ParkedError>> {
            match ctx.run_step(RetryStep::step_call(value)).await {
                Ok(done) => Ok(done),
                Err(StepError::NotCompleted(failure)) => Err(failure.into()),
                Err(StepError::Failed(error)) => Err(RunStop::ReturnedDeclaredError(error)),
            }
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .task::<Blocker>()
            .task::<Step>()
            .task::<RetryStep>()
            .durable_function::<ParkedRun>()
            .durable_function::<ParkedDueRetry>()
    }

    pub fn parked_call(value: ClaimIn) -> DurableFunctionCall<ClaimIn, StepDone, NoError> {
        ParkedRun::call(value)
    }

    pub fn due_retry_call(value: ClaimIn) -> DurableFunctionCall<ClaimIn, StepDone, ParkedError> {
        ParkedDueRetry::call(value)
    }
}

pub fn definitions() -> Definitions {
    async_program::definitions()
}

pub fn worker(name: &str, prefetch: bool) -> Worker {
    let seats = SharedProcessSpec {
        count: 1,
        seats_per_process: SHARED_SEATS,
        max_drain_time: MAX_DRAIN_TIME,
    };
    let worker = Worker::new(name)
        .isolated(IsolatedProcesses::new(1))
        .shared_async(SharedAsyncProcesses::new(seats))
        .shared_thread(SharedThreadProcesses::new(seats))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT);
    if prefetch {
        worker.prefetch_buffer(PREFETCH_BUFFER)
    } else {
        worker
    }
}

pub fn blocker_call(value: ClaimIn) -> TaskCall<ClaimIn, StepDone, NoError> {
    async_program::Blocker::call(value)
}

pub fn step_call(value: ClaimIn) -> TaskCall<ClaimIn, StepDone, NoError> {
    async_program::Step::call(value)
}

pub fn parked_call(value: ClaimIn) -> DurableFunctionCall<ClaimIn, StepDone, NoError> {
    async_program::parked_call(value)
}

pub fn due_retry_call(value: ClaimIn) -> DurableFunctionCall<ClaimIn, StepDone, ParkedError> {
    async_program::due_retry_call(value)
}

pub type ParkedRunRef = DurableRunRef<ClaimIn, StepDone, NoError>;
pub type DueRetryRef = DurableRunRef<ClaimIn, StepDone, ParkedError>;

pub fn parked_ref(id: perennial::WorkflowRunId) -> ParkedRunRef {
    async_program::ParkedRun::ref_of(id)
}

pub fn blocker_ref(id: perennial::TaskRunId) -> TaskRunRef<ClaimIn, StepDone, NoError> {
    async_program::Blocker::ref_of(id)
}

pub fn step_ref(id: perennial::TaskRunId) -> TaskRunRef<ClaimIn, StepDone, NoError> {
    async_program::Step::ref_of(id)
}

pub fn retry_step_ref(id: perennial::TaskRunId) -> TaskRunRef<ClaimIn, StepDone, ParkedError> {
    async_program::RetryStep::ref_of(id)
}

pub fn blocker_definition() -> perennial::DefinitionRef<TaskRunRef<ClaimIn, StepDone, NoError>> {
    async_program::Blocker::definition()
}

pub fn step_definition() -> perennial::DefinitionRef<TaskRunRef<ClaimIn, StepDone, NoError>> {
    async_program::Step::definition()
}

pub fn retry_step_definition()
-> perennial::DefinitionRef<TaskRunRef<ClaimIn, StepDone, ParkedError>> {
    async_program::RetryStep::definition()
}

pub fn parked_definition() -> perennial::DefinitionRef<ParkedRunRef> {
    async_program::ParkedRun::definition()
}

pub fn due_retry_definition() -> perennial::DefinitionRef<DueRetryRef> {
    async_program::ParkedDueRetry::definition()
}

pub fn outcome_text<T, E: PerennialError, N: perennial::Reason>(
    outcome: &Result<T, StepError<E, N>>,
) -> String {
    match outcome {
        Ok(_) => "COMPLETED".to_owned(),
        Err(StepError::Failed(error)) => error.code().to_owned(),
        Err(StepError::NotCompleted(failure)) => {
            perennial::Reason::code(&failure.reason).text().to_owned()
        }
    }
}
