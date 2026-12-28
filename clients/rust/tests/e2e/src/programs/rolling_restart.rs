//! Scenario FLT-05: a rolling restart under a durable run.
//!
//! Durable `onboarding_batch` runs eight task steps one after the other:
//! `k1`, `k2` (quick), `h-drain` (held at the gate `hold:h-drain`), `k4`, `k5` (quick), `h-long` (held at the gate
//! `hold:h-long`), `k7`, `k8` (quick). A quick step records its start and applies its effect. A held step does so after
//! its gate opens. Every step retries once on the process-loss codes.

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, Execution, NoError, Retry, RunStop, Task, TaskCall, TaskRunRef, TaskSpec,
    Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE,
    effect_core_blocking,
};
use crate::selection::Mode;

pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 4;
pub const STEP_ATTEMPTS: u32 = 2;
pub const QUICK_KEYS: [&str; 6] = ["k1", "k2", "k4", "k5", "k7", "k8"];
pub const DRAIN_KEY: &str = "h-drain";
pub const LONG_KEY: &str = "h-long";
pub const STEP_ORDER: [&str; 8] = ["k1", "k2", "h-drain", "k4", "k5", "h-long", "k7", "k8"];
pub const HELD_KEYS: [&str; 2] = [DRAIN_KEY, LONG_KEY];

pub fn hold_gate(key: &str) -> String {
    format!("hold:{key}")
}
pub fn is_held(key: &str) -> bool {
    HELD_KEYS.contains(&key)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchIn {
    pub batch_id: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepIn {
    pub batch_id: String,
    pub key: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepDone {
    pub key: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchDone {
    pub batch_id: String,
    pub keys: Vec<String>,
}

fn step_retry() -> Retry<NoError> {
    Retry::fixed(STEP_ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            async_effect_task!(
                Quick,
                name = "flt05_quick",
                input = StepIn,
                output = StepDone,
                body = "quick",
                key = |input: &StepIn| input.key.clone(),
                result = |input: StepIn| StepDone { key: input.key },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT).retry(step_retry()),
            );

            pub struct Held;
            #[perennial::task]
            impl Task for Held {
                const NAME: &'static str = "flt05_held";
                type Input = StepIn;
                type Output = StepDone;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(step_retry())
                }

                async fn run(
                    attempt: Attempt,
                    input: StepIn,
                ) -> Result<StepDone, AttemptStop<NoError>> {
                    let gate = hold_gate(&input.key);
                    crate::programs::common::effect_core("held", &input.key, &attempt, Some(&gate))
                        .await;
                    Ok(StepDone { key: input.key })
                }
            }

            pub struct OnboardingBatch;
            #[perennial::workflow]
            impl DurableFunction for OnboardingBatch {
                const NAME: &'static str = "flt05_onboarding_batch";
                const VERSION: u16 = 1;
                type Input = BatchIn;
                type Output = BatchDone;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: BatchIn,
                ) -> Result<BatchDone, RunStop<NoError>> {
                    let mut done: Vec<String> = Vec::new();
                    for key in STEP_ORDER {
                        let input = StepIn {
                            batch_id: value.batch_id.clone(),
                            key: key.to_owned(),
                        };
                        let outcome = if is_held(key) {
                            ctx.run_step(Held::step_call(input)).await
                        } else {
                            ctx.run_step(Quick::step_call(input)).await
                        };
                        match outcome {
                            Ok(step) => done.push(step.key),
                            Err(failure) => return Err(failure.into()),
                        }
                    }
                    Ok(BatchDone {
                        batch_id: value.batch_id,
                        keys: done,
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Quick>()
                    .task::<Held>()
                    .durable_function::<OnboardingBatch>()
            }
            pub fn batch_call(input: BatchIn) -> DurableFunctionCall<BatchIn, BatchDone, NoError> {
                OnboardingBatch::call(input)
            }
            pub fn quick_call(input: StepIn) -> TaskCall<StepIn, StepDone, NoError> {
                Quick::call(input)
            }
            pub fn held_call(input: StepIn) -> TaskCall<StepIn, StepDone, NoError> {
                Held::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub mod shared_thread {
    use super::*;

    blocking_effect_task!(
        Quick,
        name = "flt05_quick",
        input = StepIn,
        output = StepDone,
        body = "quick",
        key = |input: &StepIn| input.key.clone(),
        result = |input: StepIn| StepDone { key: input.key },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(step_retry()),
    );

    pub struct Held;
    #[perennial::task]
    impl BlockingTask for Held {
        const NAME: &'static str = "flt05_held";
        type Input = StepIn;
        type Output = StepDone;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(step_retry())
        }

        fn run(
            attempt: blocking::Attempt,
            input: StepIn,
        ) -> Result<StepDone, AttemptStop<NoError>> {
            let gate = hold_gate(&input.key);
            effect_core_blocking("held", &input.key, &attempt, Some(&gate));
            Ok(StepDone { key: input.key })
        }
    }

    pub struct OnboardingBatch;
    #[perennial::workflow]
    impl BlockingDurableFunction for OnboardingBatch {
        const NAME: &'static str = "flt05_onboarding_batch";
        const VERSION: u16 = 1;
        type Input = BatchIn;
        type Output = BatchDone;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: BatchIn,
        ) -> Result<BatchDone, RunStop<NoError>> {
            let mut done: Vec<String> = Vec::new();
            for key in STEP_ORDER {
                let input = StepIn {
                    batch_id: value.batch_id.clone(),
                    key: key.to_owned(),
                };
                let outcome = if is_held(key) {
                    ctx.run_step(Held::step_call(input))
                } else {
                    ctx.run_step(Quick::step_call(input))
                };
                match outcome {
                    Ok(step) => done.push(step.key),
                    Err(failure) => return Err(failure.into()),
                }
            }
            Ok(BatchDone {
                batch_id: value.batch_id,
                keys: done,
            })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<Quick>()
            .blocking_task::<Held>()
            .blocking_durable_function::<OnboardingBatch>()
    }
    pub fn batch_call(input: BatchIn) -> DurableFunctionCall<BatchIn, BatchDone, NoError> {
        OnboardingBatch::call(input)
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => shared_thread::definitions(),
    }
}
pub fn worker(mode: Mode) -> Worker {
    mixed_worker_seats(
        &format!("flt05-{}", mode.name()),
        ISOLATED_PROCESSES,
        SEATS_PER_SHARED_PROCESS,
    )
}
pub fn batch_call(mode: Mode, input: BatchIn) -> DurableFunctionCall<BatchIn, BatchDone, NoError> {
    match mode {
        Mode::Isolated => isolated::batch_call(input),
        Mode::SharedAsync => shared_async::batch_call(input),
        Mode::SharedThread => shared_thread::batch_call(input),
    }
}

pub type BatchRef = DurableRunRef<BatchIn, BatchDone, NoError>;
pub type StepTaskRef = TaskRunRef<StepIn, StepDone, NoError>;
pub fn batch_ref(id: perennial::WorkflowRunId) -> BatchRef {
    isolated::OnboardingBatch::ref_of(id)
}
pub fn quick_ref(id: perennial::TaskRunId) -> StepTaskRef {
    isolated::Quick::ref_of(id)
}
pub fn held_ref(id: perennial::TaskRunId) -> StepTaskRef {
    isolated::Held::ref_of(id)
}

/// The typed ref of the step with `key` and task run `id`.
pub fn step_ref(key: &str, id: perennial::TaskRunId) -> StepTaskRef {
    if is_held(key) {
        held_ref(id)
    } else {
        quick_ref(id)
    }
}
