//! Scenario VER-02 ending poison: a run cancelled while its wake-up crashes in its inline step.
//!
//! A worker whose `wake_up_crash_limit` is 1 serves the durable function `ver02_ending_poison`. The body runs the
//! inline step `ver02_ending_poison_step`, which records its start, waits at the gate `ending_poison`, then kills its
//! own process with SIGKILL. That crash does not count for a run that a cancel ends. The run end hook `ver02_ending_hook` starts only at the final end.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    EndHook, Execution, IsolatedProcesses, NoError, RunEndHookInput, RunStop, SharedAsyncProcesses,
    SharedProcessSpec, SharedThreadProcesses, Signal, StepError, Task, TaskSpec, Worker,
    WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
};
use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only, wait_at_gate};
use crate::selection::Mode;

pub const INLINE_TIMEOUT: Duration = Duration::from_secs(45);
pub const ENDING_CRASH_LIMIT: u32 = 1;
pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 4;
pub const GATE: &str = "ending_poison";
/// A worker with this variable set to `1` runs the fixed build: the inline step returns and kills nothing.
pub const FIX_VARIABLE: &str = "PERENNIAL_E2E_ENDING_POISON_FIX";
pub const LABEL: &str = "ending";

pub const ENDING_NOTE: Signal<EndingNote, Infallible> = Signal::new("ver02_ending_note", 1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndingNote {
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub label: String,
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct PoisonStep;

            #[perennial::task]
            impl Task for PoisonStep {
                const NAME: &'static str = "ver02_ending_poison_step";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, INLINE_TIMEOUT)
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    start_only("ending_poison", &value.label, &attempt).await;
                    wait_at_gate("ending_poison", &value.label, GATE).await;
                    if std::env::var(FIX_VARIABLE).is_ok_and(|fix| fix == "1") {
                        return Ok(Done { label: value.label });
                    }
                    let pid = i32::try_from(std::process::id())
                        .unwrap_or_else(|cause| panic!("the process id fits: {cause}"));
                    // SAFETY: `kill` reads its two integer arguments only; the process id is this process.
                    let _sent = unsafe { libc::kill(pid, libc::SIGKILL) };
                    panic!("ending_poison: the process outlived its own SIGKILL");
                }
            }

            pub struct Hook;

            #[perennial::task]
            impl Task for Hook {
                const NAME: &'static str = "ver02_ending_hook";
                type Input = RunEndHookInput<Label, Done, NoError>;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: RunEndHookInput<Label, Done, NoError>,
                ) -> Result<Done, AttemptStop<NoError>> {
                    let label = value.input.label;
                    start_only("ending_hook", &label, &attempt).await;
                    apply("ending_hook", &label, &attempt).await;
                    Ok(Done { label })
                }
            }

            pub struct EndingPoison;

            #[perennial::workflow]
            impl DurableFunction for EndingPoison {
                const NAME: &'static str = "ver02_ending_poison";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .end_hook(EndHook::task(Hook::definition(), None))
                        .signal(ENDING_NOTE)
                }

                async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
                    match ctx.run_inline_step(PoisonStep::inline_call(value)).await {
                        Ok(done) => Ok(done),
                        Err(StepError::Failed(never)) => match never {},
                        Err(StepError::NotCompleted(failure)) => Err(failure.into()),
                    }
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<PoisonStep>()
                    .task::<Hook>()
                    .durable_function::<EndingPoison>()
            }

            pub fn poison_call(input: Label) -> DurableFunctionCall<Label, Done, NoError> {
                EndingPoison::call(input)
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
        Mode::SharedThread => {
            panic!("ending poison runs on async bodies (isolated and shared_async)")
        }
    }
}

fn shared_spec() -> SharedProcessSpec {
    SharedProcessSpec {
        count: 1,
        seats_per_process: SEATS_PER_SHARED_PROCESS,
        max_drain_time: MAX_DRAIN_TIME,
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => {}
        Mode::SharedThread => {
            panic!("ending poison runs on async bodies (isolated and shared_async)")
        }
    }
    Worker::new(format!("ending-poison-{}", mode.name()))
        .isolated(IsolatedProcesses::new(ISOLATED_PROCESSES))
        .shared_async(SharedAsyncProcesses::new(shared_spec()))
        .shared_thread(SharedThreadProcesses::new(shared_spec()))
        .workflows(WorkflowPolicy::new(ENDING_CRASH_LIMIT))
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

pub fn poison_call(mode: Mode, input: Label) -> DurableFunctionCall<Label, Done, NoError> {
    match mode {
        Mode::Isolated => isolated::poison_call(input),
        Mode::SharedAsync => shared_async::poison_call(input),
        Mode::SharedThread => {
            panic!("ending poison runs on async bodies (isolated and shared_async)")
        }
    }
}

pub type HookRef = perennial::TaskRunRef<RunEndHookInput<Label, Done, NoError>, Done, NoError>;

/// The ref of a run of the end hook, on any seat kind: the name and the types are the same.
pub fn hook_ref(id: perennial::TaskRunId) -> HookRef {
    isolated::Hook::ref_of(id)
}
