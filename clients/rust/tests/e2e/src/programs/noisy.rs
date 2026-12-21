//! Scenario MOD-02: noisy neighbours of a shared child process.
//!
//! The durable function `watch` starts the queued step `held_step` and then runs the inline step `held_inline`: the
//! wake-up holds its seat in the shared child while the inline step stands at a gate, and the queued step holds another
//! seat of the same child at the same gate. The task `culprit` then spoils the child (a blocked event loop on the async
//! seat, a thread that never ends on the thread seat).

use std::time::Duration;

use horsies::blocking;
use horsies::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, BuiltInCode, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, IsolatedProcesses, NoError, Reason, Retry,
    RunStop, SharedAsyncProcesses, SharedThreadProcesses, StepEndReason, StepError, StepOutcome,
    Task, TaskCall, TaskRunRef, TaskSpec, Worker, WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::mod_helpers::{scenario_liveness, shared_spec};
use crate::programs::common::{
    GATED_BODY_TIMEOUT, RETRY_DELAY, WORKFLOW_DEADLINE, apply, apply_blocking, effect_core,
    effect_core_blocking, start_only, start_only_blocking,
};
use crate::selection::Mode;

pub const HOLD_GATE: &str = "noisy-hold";
/// How long the first attempt of the culprit blocks its child.
pub const BLOCK_SECONDS: f64 = 30.0;
/// The timeout that the thread culprit ignores (the catalog's 1 s).
pub const THREAD_CULPRIT_TIMEOUT: Duration = Duration::from_secs(1);
/// The timeout of the async culprit: above `BLOCK_SECONDS`.
pub const ASYNC_CULPRIT_TIMEOUT: Duration = Duration::from_secs(60);
/// The drain bound of the shared children (the catalog's 3 s).
pub const MAX_DRAIN_TIME_SPEC: Duration = Duration::from_secs(3);
/// One counted crash quarantines a run: a neighbour kill must not count.
pub const WAKE_UP_CRASH_LIMIT: u32 = 1;
/// The timeout of the inline step: below the wake-up time limit of the worker (60 s, the default).
pub const INLINE_STEP_TIMEOUT: Duration = Duration::from_secs(30);
pub const SEATS_PER_SHARED_PROCESS: u32 = 6;
pub const ISOLATED_PROCESSES: u32 = 2;
pub const NOISY_RETRY_ATTEMPTS: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hold {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Held {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Spoil {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Spoiled {
    pub key: String,
}

/// The inline step ended with a built-in code (its wake-up was killed with its child): the code's text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InlineLost {
    pub code: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum InlineOutcome {
    Held(Held),
    Lost(InlineLost),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watched {
    pub key: String,
    pub step: Held,
    pub inline: InlineOutcome,
}

fn neighbour_retry() -> Retry<NoError> {
    Retry::fixed(NOISY_RETRY_ATTEMPTS, RETRY_DELAY).on_built_in(&[
        BuiltInCode::NeighbourBlockedLoop,
        BuiltInCode::NeighbourStuck,
    ])
}

fn culprit_retry() -> Retry<NoError> {
    Retry::fixed(NOISY_RETRY_ATTEMPTS, RETRY_DELAY).on_built_in(&[
        BuiltInCode::TaskBlockedEventLoop,
        BuiltInCode::TaskStuck,
        BuiltInCode::TaskTimeout,
    ])
}

/// The inline step has no retry policy: a kill of its wake-up ends it with the code of the kill, and the body goes on
/// with that fact.
fn inline_result(outcome: StepOutcome<Held, NoError>) -> InlineOutcome {
    match outcome {
        Ok(held) => InlineOutcome::Held(held),
        Err(StepError::Failed(never)) => match never {},
        Err(StepError::NotCompleted(failure)) => {
            if matches!(&failure.reason, StepEndReason::SystemFailure(_)) {
                InlineOutcome::Lost(InlineLost {
                    code: failure.reason.code().text().to_owned(),
                })
            } else {
                panic!(
                    "the inline step ended with an unexpected outcome: {:?}",
                    failure.reason
                )
            }
        }
    }
}

macro_rules! async_program {
    ($module:ident) => {
        pub mod $module {
            use super::*;

            pub struct HeldStep;

            #[horsies::task]
            impl Task for HeldStep {
                const NAME: &'static str = "mod02_held_step";
                type Input = Hold;
                type Output = Held;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(neighbour_retry())
                }

                async fn run(attempt: Attempt, value: Hold) -> Result<Held, AttemptStop<NoError>> {
                    effect_core("step", &value.key, &attempt, Some(HOLD_GATE)).await;
                    Ok(Held { key: value.key })
                }
            }

            pub struct HeldInline;

            #[horsies::task]
            impl Task for HeldInline {
                const NAME: &'static str = "mod02_held_inline";
                type Input = Hold;
                type Output = Held;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, INLINE_STEP_TIMEOUT)
                }

                async fn run(attempt: Attempt, value: Hold) -> Result<Held, AttemptStop<NoError>> {
                    effect_core("inline", &value.key, &attempt, Some(HOLD_GATE)).await;
                    Ok(Held { key: value.key })
                }
            }

            pub struct Culprit;

            #[horsies::task]
            impl Task for Culprit {
                const NAME: &'static str = "mod02_culprit";
                type Input = Spoil;
                type Output = Spoiled;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, ASYNC_CULPRIT_TIMEOUT).retry(culprit_retry())
                }

                async fn run(
                    attempt: Attempt,
                    value: Spoil,
                ) -> Result<Spoiled, AttemptStop<NoError>> {
                    start_only("culprit", &value.key, &attempt).await;
                    if attempt.number() == 1 {
                        // Blocks the event loop of the shared child on purpose.
                        std::thread::sleep(Duration::from_secs_f64(BLOCK_SECONDS));
                    }
                    apply("culprit", &value.key, &attempt).await;
                    Ok(Spoiled { key: value.key })
                }
            }

            pub struct Watch;

            #[horsies::workflow]
            impl DurableFunction for Watch {
                const NAME: &'static str = "mod02_watch";
                const VERSION: u16 = 1;
                type Input = Hold;
                type Output = Watched;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Hold,
                ) -> Result<Watched, RunStop<NoError>> {
                    let pending = ctx.start_step(HeldStep::call(value.clone())).await;
                    let inline = inline_result(
                        ctx.run_inline_step(HeldInline::inline_call(value.clone()))
                            .await,
                    );
                    let outcomes = ctx.wait_all_list(vec![pending]).await;
                    let stepped = outcomes.into_iter().next().expect("one outcome");
                    match stepped {
                        Ok(step) => Ok(Watched {
                            key: value.key,
                            step,
                            inline,
                        }),
                        Err(StepError::Failed(never)) => match never {},
                        Err(StepError::NotCompleted(failure)) => Err(failure.into()),
                    }
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<HeldStep>()
                    .task::<HeldInline>()
                    .task::<Culprit>()
                    .durable_function::<Watch>()
            }

            pub fn watch_call(input: Hold) -> DurableFunctionCall<Hold, Watched, NoError> {
                Watch::call(input)
            }

            pub fn culprit_call(input: Spoil) -> TaskCall<Spoil, Spoiled, NoError> {
                Culprit::call(input)
            }
        }
    };
}

async_program!(shared_async);

/// The blocking program: the same tasks and durable function on the thread seats.
pub mod shared_thread {
    use super::*;

    pub struct HeldStep;

    #[horsies::task]
    impl BlockingTask for HeldStep {
        const NAME: &'static str = "mod02_held_step";
        type Input = Hold;
        type Output = Held;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(neighbour_retry())
        }

        fn run(attempt: blocking::Attempt, value: Hold) -> Result<Held, AttemptStop<NoError>> {
            effect_core_blocking("step", &value.key, &attempt, Some(HOLD_GATE));
            Ok(Held { key: value.key })
        }
    }

    pub struct HeldInline;

    #[horsies::task]
    impl BlockingTask for HeldInline {
        const NAME: &'static str = "mod02_held_inline";
        type Input = Hold;
        type Output = Held;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, INLINE_STEP_TIMEOUT)
        }

        fn run(attempt: blocking::Attempt, value: Hold) -> Result<Held, AttemptStop<NoError>> {
            effect_core_blocking("inline", &value.key, &attempt, Some(HOLD_GATE));
            Ok(Held { key: value.key })
        }
    }

    pub struct Culprit;

    #[horsies::task]
    impl BlockingTask for Culprit {
        const NAME: &'static str = "mod02_culprit";
        type Input = Spoil;
        type Output = Spoiled;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, THREAD_CULPRIT_TIMEOUT).retry(culprit_retry())
        }

        fn run(attempt: blocking::Attempt, value: Spoil) -> Result<Spoiled, AttemptStop<NoError>> {
            start_only_blocking("culprit", &value.key, &attempt);
            if attempt.number() == 1 {
                // A thread seat cannot be stopped: this ignores the timeout.
                std::thread::sleep(Duration::from_secs_f64(BLOCK_SECONDS));
            }
            apply_blocking("culprit", &value.key, &attempt);
            Ok(Spoiled { key: value.key })
        }
    }

    pub struct Watch;

    #[horsies::workflow]
    impl BlockingDurableFunction for Watch {
        const NAME: &'static str = "mod02_watch";
        const VERSION: u16 = 1;
        type Input = Hold;
        type Output = Watched;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(ctx: blocking::WorkflowContext, value: Hold) -> Result<Watched, RunStop<NoError>> {
            let pending = ctx.start_step(HeldStep::call(value.clone()));
            let inline = inline_result(ctx.run_inline_step(HeldInline::inline_call(value.clone())));
            let outcomes = ctx.wait_all_list(vec![pending]);
            let stepped = outcomes.into_iter().next().expect("one outcome");
            match stepped {
                Ok(step) => Ok(Watched {
                    key: value.key,
                    step,
                    inline,
                }),
                Err(StepError::Failed(never)) => match never {},
                Err(StepError::NotCompleted(failure)) => Err(failure.into()),
            }
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<HeldStep>()
            .blocking_task::<HeldInline>()
            .blocking_task::<Culprit>()
            .blocking_durable_function::<Watch>()
    }

    pub fn watch_call(input: Hold) -> DurableFunctionCall<Hold, Watched, NoError> {
        Watch::call(input)
    }

    pub fn culprit_call(input: Spoil) -> TaskCall<Spoil, Spoiled, NoError> {
        Culprit::call(input)
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => shared_thread::definitions(),
        Mode::Isolated => {
            panic!("MOD-02 runs on shared seats only: an isolated body has no neighbour")
        }
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync | Mode::SharedThread => scenario_liveness(
            Worker::new(format!("mod02-{}", mode.name()))
                .isolated(IsolatedProcesses::new(ISOLATED_PROCESSES))
                .shared_async(SharedAsyncProcesses::new(shared_spec(
                    1,
                    SEATS_PER_SHARED_PROCESS,
                    MAX_DRAIN_TIME_SPEC,
                )))
                .shared_thread(SharedThreadProcesses::new(shared_spec(
                    1,
                    SEATS_PER_SHARED_PROCESS,
                    MAX_DRAIN_TIME_SPEC,
                )))
                .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT)),
        ),
        Mode::Isolated => {
            panic!("MOD-02 runs on shared seats only: an isolated body has no neighbour")
        }
    }
}

pub fn watch_call(mode: Mode, input: Hold) -> DurableFunctionCall<Hold, Watched, NoError> {
    match mode {
        Mode::SharedAsync => shared_async::watch_call(input),
        Mode::SharedThread => shared_thread::watch_call(input),
        Mode::Isolated => {
            panic!("MOD-02 runs on shared seats only: an isolated body has no neighbour")
        }
    }
}

pub fn culprit_call(mode: Mode, input: Spoil) -> TaskCall<Spoil, Spoiled, NoError> {
    match mode {
        Mode::SharedAsync => shared_async::culprit_call(input),
        Mode::SharedThread => shared_thread::culprit_call(input),
        Mode::Isolated => {
            panic!("MOD-02 runs on shared seats only: an isolated body has no neighbour")
        }
    }
}

pub type WatchRef = DurableRunRef<Hold, Watched, NoError>;
pub type HeldStepRef = TaskRunRef<Hold, Held, NoError>;
pub type CulpritRef = TaskRunRef<Spoil, Spoiled, NoError>;

pub fn watch_ref(id: horsies::WorkflowRunId) -> WatchRef {
    shared_async::Watch::ref_of(id)
}

pub fn held_step_ref(id: horsies::TaskRunId) -> HeldStepRef {
    shared_async::HeldStep::ref_of(id)
}

pub fn culprit_ref(id: horsies::TaskRunId) -> CulpritRef {
    shared_async::Culprit::ref_of(id)
}
