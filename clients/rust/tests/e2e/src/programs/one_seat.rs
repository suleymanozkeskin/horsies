//! Scenario MOD-04: durable runs on a worker with one seat of their mode.
//!
//! The worker has exactly one seat of the mode under test (one isolated child, or one shared child with one seat). The
//! durable function `chain3` runs three queued steps in a row; each step works 1 s and has a timeout of 2 s. A wake-up
//! that waits for its step lingers on its seat for `LINGER` (30 s, far above a step): the step can start only because
//! the lingering wake-up gives its seat to it (linger preemption). Two runs of `chain3` compete for the one seat.

use std::time::Duration;

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, Execution, IsolatedProcesses, NoError, RunStop, SharedAsyncProcesses,
    SharedThreadProcesses, StepError, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
    WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::MAX_DRAIN_TIME;
use crate::mod_helpers::{scenario_liveness, shared_spec};
use crate::programs::common::{
    WORKFLOW_DEADLINE, apply, apply_blocking, start_only, start_only_blocking,
};
use crate::selection::Mode;

pub const STEPS_PER_RUN: u32 = 3;
pub const STEP_WORK: Duration = Duration::from_secs(1);
pub const STEP_TIMEOUT: Duration = Duration::from_secs(2);
/// How long an idle wake-up keeps its seat waiting for a quick completion: far above the time of a step.
pub const LINGER: Duration = Duration::from_secs(30);
pub const WAKE_UP_TIME_LIMIT: Duration = Duration::from_secs(60);
pub const WAKE_UP_TIME_SLICE: Duration = Duration::from_secs(10);
pub const WAKE_UP_CRASH_LIMIT: u32 = 3;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainIn {
    pub run: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Chained {
    pub run: String,
    pub steps: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepIn {
    pub run: String,
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stepped {
    pub run: String,
    pub number: u32,
}

pub fn step_key(run: &str, number: u32) -> String {
    format!("{run}:{number}")
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct Work;

            #[perennial::task]
            impl Task for Work {
                const NAME: &'static str = "mod04_work";
                type Input = StepIn;
                type Output = Stepped;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, STEP_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: StepIn,
                ) -> Result<Stepped, AttemptStop<NoError>> {
                    let key = step_key(&value.run, value.number);
                    start_only("step", &key, &attempt).await;
                    tokio::time::sleep(STEP_WORK).await;
                    apply("step", &key, &attempt).await;
                    Ok(Stepped {
                        run: value.run,
                        number: value.number,
                    })
                }
            }

            pub struct Chain3;

            #[perennial::workflow]
            impl DurableFunction for Chain3 {
                const NAME: &'static str = "mod04_chain3";
                const VERSION: u16 = 1;
                type Input = ChainIn;
                type Output = Chained;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: ChainIn,
                ) -> Result<Chained, RunStop<NoError>> {
                    for number in 1..=STEPS_PER_RUN {
                        match ctx
                            .run_step(Work::step_call(StepIn {
                                run: value.run.clone(),
                                number,
                            }))
                            .await
                        {
                            Ok(_) => {}
                            Err(StepError::Failed(never)) => match never {},
                            Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
                        }
                    }
                    Ok(Chained {
                        run: value.run,
                        steps: STEPS_PER_RUN,
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Work>()
                    .durable_function::<Chain3>()
            }

            pub fn chain3_call(input: ChainIn) -> DurableFunctionCall<ChainIn, Chained, NoError> {
                Chain3::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

/// The blocking program: the same task and durable function on the thread seats.
pub mod shared_thread {
    use super::*;

    pub struct Work;

    #[perennial::task]
    impl BlockingTask for Work {
        const NAME: &'static str = "mod04_work";
        type Input = StepIn;
        type Output = Stepped;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, STEP_TIMEOUT)
        }

        fn run(attempt: blocking::Attempt, value: StepIn) -> Result<Stepped, AttemptStop<NoError>> {
            let key = step_key(&value.run, value.number);
            start_only_blocking("step", &key, &attempt);
            std::thread::sleep(STEP_WORK);
            apply_blocking("step", &key, &attempt);
            Ok(Stepped {
                run: value.run,
                number: value.number,
            })
        }
    }

    pub struct Chain3;

    #[perennial::workflow]
    impl BlockingDurableFunction for Chain3 {
        const NAME: &'static str = "mod04_chain3";
        const VERSION: u16 = 1;
        type Input = ChainIn;
        type Output = Chained;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: ChainIn,
        ) -> Result<Chained, RunStop<NoError>> {
            for number in 1..=STEPS_PER_RUN {
                match ctx.run_step(Work::step_call(StepIn {
                    run: value.run.clone(),
                    number,
                })) {
                    Ok(_) => {}
                    Err(StepError::Failed(never)) => match never {},
                    Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
                }
            }
            Ok(Chained {
                run: value.run,
                steps: STEPS_PER_RUN,
            })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<Work>()
            .blocking_durable_function::<Chain3>()
    }

    pub fn chain3_call(input: ChainIn) -> DurableFunctionCall<ChainIn, Chained, NoError> {
        Chain3::call(input)
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => shared_thread::definitions(),
    }
}

fn worker_policy() -> WorkflowPolicy {
    WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT)
        .wake_up_time_limit(WAKE_UP_TIME_LIMIT)
        .wake_up_time_slice(WAKE_UP_TIME_SLICE)
        .linger(LINGER)
}

/// A worker with exactly one seat, of the kind that `mode` names.
pub fn worker(mode: Mode) -> Worker {
    let worker = match mode {
        Mode::Isolated => Worker::new("mod04-isolated")
            .isolated(IsolatedProcesses::new(1))
            .workflows(worker_policy()),
        Mode::SharedAsync => Worker::new("mod04-shared-async")
            .shared_async(SharedAsyncProcesses::new(shared_spec(1, 1, MAX_DRAIN_TIME)))
            .workflows(worker_policy()),
        Mode::SharedThread => Worker::new("mod04-shared-thread")
            .shared_thread(SharedThreadProcesses::new(shared_spec(
                1,
                1,
                MAX_DRAIN_TIME,
            )))
            .workflows(worker_policy()),
    };
    scenario_liveness(worker)
}

pub fn chain3_call(mode: Mode, input: ChainIn) -> DurableFunctionCall<ChainIn, Chained, NoError> {
    match mode {
        Mode::Isolated => isolated::chain3_call(input),
        Mode::SharedAsync => shared_async::chain3_call(input),
        Mode::SharedThread => shared_thread::chain3_call(input),
    }
}

pub type ChainRef = DurableRunRef<ChainIn, Chained, NoError>;
pub type WorkTaskRef = TaskRunRef<StepIn, Stepped, NoError>;

pub fn chain_ref(id: perennial::WorkflowRunId) -> ChainRef {
    isolated::Chain3::ref_of(id)
}

pub fn work_ref(id: perennial::TaskRunId) -> WorkTaskRef {
    isolated::Work::ref_of(id)
}
