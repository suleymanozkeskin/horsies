//! Scenario MOD-04, the linger and the suspend: a wake-up that waits for its queued steps beside a free seat.
//!
//! - `run_held_step` runs the queued step `held_step`. The step waits on its own queue `mod04_held_steps`, and its body
//!   stands at the gate `mod04_held_step:<run>`: a scenario holds the step at the queue (a pause) or in its body (the
//!   gate).
//! - `run_quick_steps` runs `QUICK_STEPS` queued steps one after the other. Each body works `QUICK_WORK`.
//!
//! The worker has two seats of the mode, so a step runs beside its lingering wake-up and never asks for its seat.
//!
//! The workers keep the default liveness of Perennial. A statement of a worker may wait one `beat_interval` for a lock
//! (30 s, core/db/src/db/deadline.rs), and a silent worker is declared dead only after the death span of 185 s
//! (core/worker/src/worker/liveness.rs: self_stop_after 120 s + beat_interval 30 s + child kill wait 5 s + liveness_margin
//! 30 s). Both are far above the holds and the bounds of the scenario.

use std::time::Duration;

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, Execution, IsolatedProcesses, NoError, Queue, RunDeadline, RunStop,
    SharedAsyncProcesses, SharedThreadProcesses, Task, TaskRunRef, TaskSpec, Worker,
    WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{MAX_DRAIN_TIME, SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT};
use crate::mod_helpers::shared_spec;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, apply, apply_blocking, effect_core, effect_core_blocking,
    start_only, start_only_blocking,
};
use crate::selection::Mode;

pub const QUICK_STEPS: u32 = 3;

/// The work of a quick step. A step begins only after the commit that made it, and its wake-up goes straight to the
/// wait after that commit; so each end comes during a wait.
pub const QUICK_WORK: Duration = Duration::from_millis(500);

/// The time that a scenario has to lock a row while the wake-up lingers. The step body begins 0.15 to 0.25 s after its
/// wake-up (Python client, 16 cores, three test processes at once), and one poll of the harness is 0.2 s.
pub const SHORT_LINGER: Duration = Duration::from_secs(8);

/// Far above the time from one step end to the next, 0.7 to 0.9 s (Python client, 16 cores, three test processes at
/// once).
pub const LONG_LINGER: Duration = Duration::from_secs(20);

/// A wake-up lingers only inside its time slice. The three quick steps have ended 2.2 to 2.4 s after its begin (Python
/// client, 16 cores, three test processes at once). The slice and the longest linger stay below the wake-up time limit
/// of 60 s (`WakeUpSliceAndLingerNotBelowTimeLimit`).
pub const TIME_SLICE: Duration = Duration::from_secs(30);

/// One seat for the wake-up and one for its step.
pub const SEATS: u32 = 2;

pub const HELD_STEPS: Queue = Queue::new("mod04_held_steps", 50);

pub fn held_gate(run: &str) -> String {
    format!("mod04_held_step:{run}")
}

pub fn quick_key(run: &str, number: u32) -> String {
    format!("{run}:{number}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunIn {
    pub run: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ran {
    pub run: String,
    pub steps: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepIn {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stepped {
    pub key: String,
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct HeldStep;

            #[perennial::task]
            impl Task for HeldStep {
                const NAME: &'static str = "mod04_held_step";
                type Input = StepIn;
                type Output = Stepped;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).queue(HELD_STEPS)
                }

                async fn run(
                    attempt: Attempt,
                    value: StepIn,
                ) -> Result<Stepped, AttemptStop<NoError>> {
                    let gate = held_gate(&value.key);
                    effect_core("held_step", &value.key, &attempt, Some(&gate)).await;
                    Ok(Stepped { key: value.key })
                }
            }

            pub struct QuickStep;

            #[perennial::task]
            impl Task for QuickStep {
                const NAME: &'static str = "mod04_quick_step";
                type Input = StepIn;
                type Output = Stepped;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: StepIn,
                ) -> Result<Stepped, AttemptStop<NoError>> {
                    start_only("quick_step", &value.key, &attempt).await;
                    tokio::time::sleep(QUICK_WORK).await;
                    apply("quick_step", &value.key, &attempt).await;
                    Ok(Stepped { key: value.key })
                }
            }

            pub struct RunHeldStep;

            #[perennial::workflow]
            impl DurableFunction for RunHeldStep {
                const NAME: &'static str = "mod04_run_held_step";
                const VERSION: u16 = 1;
                type Input = RunIn;
                type Output = Ran;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, RunDeadline::NoDeadline)
                }

                async fn run(ctx: WorkflowContext, value: RunIn) -> Result<Ran, RunStop<NoError>> {
                    let step = StepIn {
                        key: value.run.clone(),
                    };
                    match ctx.run_step(HeldStep::step_call(step)).await {
                        Ok(_stepped) => Ok(Ran {
                            run: value.run,
                            steps: 1,
                        }),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct RunQuickSteps;

            #[perennial::workflow]
            impl DurableFunction for RunQuickSteps {
                const NAME: &'static str = "mod04_run_quick_steps";
                const VERSION: u16 = 1;
                type Input = RunIn;
                type Output = Ran;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, RunDeadline::NoDeadline)
                }

                async fn run(ctx: WorkflowContext, value: RunIn) -> Result<Ran, RunStop<NoError>> {
                    for number in 1..=QUICK_STEPS {
                        let step = StepIn {
                            key: quick_key(&value.run, number),
                        };
                        match ctx.run_step(QuickStep::step_call(step)).await {
                            Ok(_stepped) => {}
                            Err(failure) => return Err(failure.into()),
                        }
                    }
                    Ok(Ran {
                        run: value.run,
                        steps: QUICK_STEPS,
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<HeldStep>()
                    .task::<QuickStep>()
                    .durable_function::<RunHeldStep>()
                    .durable_function::<RunQuickSteps>()
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

/// The blocking program: the same tasks and durable functions on the thread seats.
pub mod shared_thread {
    use super::*;

    pub struct HeldStep;

    #[perennial::task]
    impl BlockingTask for HeldStep {
        const NAME: &'static str = "mod04_held_step";
        type Input = StepIn;
        type Output = Stepped;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).queue(HELD_STEPS)
        }

        fn run(attempt: blocking::Attempt, value: StepIn) -> Result<Stepped, AttemptStop<NoError>> {
            let gate = held_gate(&value.key);
            effect_core_blocking("held_step", &value.key, &attempt, Some(&gate));
            Ok(Stepped { key: value.key })
        }
    }

    pub struct QuickStep;

    #[perennial::task]
    impl BlockingTask for QuickStep {
        const NAME: &'static str = "mod04_quick_step";
        type Input = StepIn;
        type Output = Stepped;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        fn run(attempt: blocking::Attempt, value: StepIn) -> Result<Stepped, AttemptStop<NoError>> {
            start_only_blocking("quick_step", &value.key, &attempt);
            std::thread::sleep(QUICK_WORK);
            apply_blocking("quick_step", &value.key, &attempt);
            Ok(Stepped { key: value.key })
        }
    }

    pub struct RunHeldStep;

    #[perennial::workflow]
    impl BlockingDurableFunction for RunHeldStep {
        const NAME: &'static str = "mod04_run_held_step";
        const VERSION: u16 = 1;
        type Input = RunIn;
        type Output = Ran;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
        }

        fn run(ctx: blocking::WorkflowContext, value: RunIn) -> Result<Ran, RunStop<NoError>> {
            let step = StepIn {
                key: value.run.clone(),
            };
            match ctx.run_step(HeldStep::step_call(step)) {
                Ok(_stepped) => Ok(Ran {
                    run: value.run,
                    steps: 1,
                }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct RunQuickSteps;

    #[perennial::workflow]
    impl BlockingDurableFunction for RunQuickSteps {
        const NAME: &'static str = "mod04_run_quick_steps";
        const VERSION: u16 = 1;
        type Input = RunIn;
        type Output = Ran;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
        }

        fn run(ctx: blocking::WorkflowContext, value: RunIn) -> Result<Ran, RunStop<NoError>> {
            for number in 1..=QUICK_STEPS {
                let step = StepIn {
                    key: quick_key(&value.run, number),
                };
                match ctx.run_step(QuickStep::step_call(step)) {
                    Ok(_stepped) => {}
                    Err(failure) => return Err(failure.into()),
                }
            }
            Ok(Ran {
                run: value.run,
                steps: QUICK_STEPS,
            })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<HeldStep>()
            .blocking_task::<QuickStep>()
            .blocking_durable_function::<RunHeldStep>()
            .blocking_durable_function::<RunQuickSteps>()
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => shared_thread::definitions(),
    }
}

/// A worker with `SEATS` seats of `mode` and the default liveness.
pub fn worker(mode: Mode, linger: Duration) -> Worker {
    let worker = Worker::new(format!("mod04-two-seats-{}", mode.name().replace('_', "-")))
        .workflows(
            WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT)
                .wake_up_time_slice(TIME_SLICE)
                .linger(linger),
        )
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT);
    let seats = shared_spec(1, SEATS, MAX_DRAIN_TIME);
    match mode {
        Mode::Isolated => worker.isolated(IsolatedProcesses::new(SEATS)),
        Mode::SharedAsync => worker.shared_async(SharedAsyncProcesses::new(seats)),
        Mode::SharedThread => worker.shared_thread(SharedThreadProcesses::new(seats)),
    }
}

pub fn run_held_step_call(mode: Mode, input: RunIn) -> DurableFunctionCall<RunIn, Ran, NoError> {
    match mode {
        Mode::Isolated => isolated::RunHeldStep::call(input),
        Mode::SharedAsync => shared_async::RunHeldStep::call(input),
        Mode::SharedThread => shared_thread::RunHeldStep::call(input),
    }
}

pub fn run_quick_steps_call(mode: Mode, input: RunIn) -> DurableFunctionCall<RunIn, Ran, NoError> {
    match mode {
        Mode::Isolated => isolated::RunQuickSteps::call(input),
        Mode::SharedAsync => shared_async::RunQuickSteps::call(input),
        Mode::SharedThread => shared_thread::RunQuickSteps::call(input),
    }
}

pub type RanRef = DurableRunRef<RunIn, Ran, NoError>;
pub type StepRef = TaskRunRef<StepIn, Stepped, NoError>;

pub fn held_step_ref(id: perennial::TaskRunId) -> StepRef {
    isolated::HeldStep::ref_of(id)
}

pub fn quick_step_ref(id: perennial::TaskRunId) -> StepRef {
    isolated::QuickStep::ref_of(id)
}
