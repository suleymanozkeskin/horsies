//! Scenario WRK-02: a durable function served by the worker entry under a worker kill and a SIGTERM drain.
//!
//! The durable function `run` runs two queued steps: `hold` records its start, waits at the gate `hold:<key>` and
//! returns, and `step` records its start and applies the effect `step` under the key. `hold` retries on the
//! process-loss codes, so a worker killed or drained while `hold` stands at the gate loses that attempt and completes
//! it on the next start of the program.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, Execution, IsolatedProcesses, NoError, Retry, RunStop, SharedAsyncProcesses,
    SharedProcessSpec, SharedThreadProcesses, StepError, Task, TaskRunRef, TaskSpec, Worker,
    WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, GateAnswer};
use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, effect_core, start_only,
};
use crate::selection::Mode;

/// The shutdown wait limit of the program's workers: shorter than the gate wait, so a drain ends the held attempt.
pub const SHUTDOWN_WAIT_LIMIT: Duration = Duration::from_secs(2);
pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 4;
pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(15 * 60);
pub const HOLD_ATTEMPTS: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunIn {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub key: String,
}

pub fn hold_gate(key: &str) -> String {
    format!("hold:{key}")
}

fn hold_retry() -> Retry<NoError> {
    Retry::fixed(HOLD_ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct Hold;
            #[perennial::task]
            impl Task for Hold {
                const NAME: &'static str = "wrk02_hold";
                type Input = RunIn;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(hold_retry())
                }

                async fn run(attempt: Attempt, input: RunIn) -> Result<Done, AttemptStop<NoError>> {
                    start_only("hold", &input.key, &attempt).await;
                    match ledger::wait_gate(&hold_gate(&input.key)).await {
                        Ok(GateAnswer::Open) => {}
                        Ok(GateAnswer::TimedOut(closed)) => {
                            panic!(
                                "hold {}: the gate {} was never opened",
                                input.key, closed.gate
                            )
                        }
                        Err(error) => panic!("hold {}: the ledger failed: {error}", input.key),
                    }
                    Ok(Done { key: input.key })
                }
            }

            pub struct Step;
            #[perennial::task]
            impl Task for Step {
                const NAME: &'static str = "wrk02_step";
                type Input = RunIn;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(attempt: Attempt, input: RunIn) -> Result<Done, AttemptStop<NoError>> {
                    effect_core("step", &input.key, &attempt, None).await;
                    Ok(Done { key: input.key })
                }
            }

            pub struct Run;
            #[perennial::workflow]
            impl DurableFunction for Run {
                const NAME: &'static str = "wrk02_run";
                const VERSION: u16 = 1;
                type Input = RunIn;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(ctx: WorkflowContext, input: RunIn) -> Result<Done, RunStop<NoError>> {
                    match ctx.run_step(Hold::step_call(input.clone())).await {
                        Ok(_) => {}
                        Err(StepError::Failed(never)) => match never {},
                        Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
                    }
                    match ctx.run_step(Step::step_call(input)).await {
                        Ok(done) => Ok(done),
                        Err(StepError::Failed(never)) => match never {},
                        Err(StepError::NotCompleted(failure)) => Err(failure.into()),
                    }
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Hold>()
                    .task::<Step>()
                    .durable_function::<Run>()
            }

            pub fn run_call(input: RunIn) -> DurableFunctionCall<RunIn, Done, NoError> {
                Run::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => panic!("WRK-02 runs on isolated and shared async seats"),
    }
}

fn worker_profile(name: &str) -> Worker {
    let spec = SharedProcessSpec {
        count: 1,
        seats_per_process: SEATS_PER_SHARED_PROCESS,
        max_drain_time: MAX_DRAIN_TIME,
    };
    Worker::new(name)
        .isolated(IsolatedProcesses::new(ISOLATED_PROCESSES))
        .shared_async(SharedAsyncProcesses::new(spec))
        .shared_thread(SharedThreadProcesses::new(spec))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => worker_profile(&format!("wrk02-{}", mode.name())),
        Mode::SharedThread => panic!("WRK-02 runs on isolated and shared async seats"),
    }
}

pub fn run_call(mode: Mode, input: RunIn) -> DurableFunctionCall<RunIn, Done, NoError> {
    match mode {
        Mode::Isolated => isolated::run_call(input),
        Mode::SharedAsync => shared_async::run_call(input),
        Mode::SharedThread => panic!("WRK-02 runs on isolated and shared async seats"),
    }
}

pub type RunRef = DurableRunRef<RunIn, Done, NoError>;
pub type HoldRef = TaskRunRef<RunIn, Done, NoError>;
pub type StepRef = TaskRunRef<RunIn, Done, NoError>;

pub fn run_ref(id: perennial::WorkflowRunId) -> RunRef {
    isolated::Run::ref_of(id)
}

pub fn hold_ref(id: perennial::TaskRunId) -> HoldRef {
    isolated::Hold::ref_of(id)
}

pub fn step_ref(id: perennial::TaskRunId) -> StepRef {
    isolated::Step::ref_of(id)
}
