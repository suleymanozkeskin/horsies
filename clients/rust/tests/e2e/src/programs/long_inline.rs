//! Scenario MOD-03: an inline step that the wake-up time limit stops.
//!
//! The worker's `wake_up_time_limit` is 3 s. `long_inline` runs the inline step `nap` twice in one wake-up. The first
//! nap (1 s) ends. The second nap (5 s, own timeout 2.5 s) is still running when the wake-up reaches 3 s. The wake-up
//! ends by its time limit; the next wake-up records the second nap as ended with
//! `INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT`, and the body goes on with that fact.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, Execution, IsolatedProcesses, NoError, Reason, RunStop, SharedAsyncProcesses,
    StepError, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext, WorkflowPolicy,
    sets::StepEndReason,
};
use serde::{Deserialize, Serialize};

use crate::liveness::MAX_DRAIN_TIME;
use crate::mod_helpers::{scenario_liveness, shared_spec};
use crate::programs::common::{WORKFLOW_DEADLINE, apply, start_only};
use crate::selection::Mode;

/// The limit of the scenario (the catalog's 3 s).
pub const WAKE_UP_TIME_LIMIT: Duration = Duration::from_secs(3);
pub const WAKE_UP_TIME_SLICE: Duration = Duration::from_secs(1);
pub const WAKE_UP_LINGER: Duration = Duration::from_secs(1);
/// The inline task's own timeout: below `WAKE_UP_TIME_LIMIT`.
pub const NAP_TIMEOUT: Duration = Duration::from_millis(2_500);
pub const WARM_SECONDS: f64 = 1.0;
pub const LONG_SECONDS: f64 = 5.0;
pub const WAKE_UP_CRASH_LIMIT: u32 = 3;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LongIn {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NapIn {
    pub key: String,
    pub label: String,
    pub seconds: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Napped {
    pub key: String,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LongReport {
    pub key: String,
    pub warm: Napped,
    /// The built-in code (its text) that the second nap ended with.
    pub long_nap_code: String,
}

pub fn nap_key(key: &str, label: &str) -> String {
    format!("{key}:{label}")
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct Nap;

            #[perennial::task]
            impl Task for Nap {
                const NAME: &'static str = "mod03_nap";
                type Input = NapIn;
                type Output = Napped;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, NAP_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: NapIn,
                ) -> Result<Napped, AttemptStop<NoError>> {
                    let key = nap_key(&value.key, &value.label);
                    start_only("nap", &key, &attempt).await;
                    tokio::time::sleep(Duration::from_secs_f64(value.seconds)).await;
                    apply("nap", &key, &attempt).await;
                    Ok(Napped {
                        key: value.key,
                        label: value.label,
                    })
                }
            }

            pub struct LongInline;

            #[perennial::workflow]
            impl DurableFunction for LongInline {
                const NAME: &'static str = "mod03_long_inline";
                const VERSION: u16 = 1;
                type Input = LongIn;
                type Output = LongReport;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: LongIn,
                ) -> Result<LongReport, RunStop<NoError>> {
                    let warm = match ctx
                        .run_inline_step(Nap::inline_call(NapIn {
                            key: value.key.clone(),
                            label: "warm".to_owned(),
                            seconds: WARM_SECONDS,
                        }))
                        .await
                    {
                        Ok(warm) => warm,
                        Err(StepError::Failed(never)) => match never {},
                        Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
                    };
                    match ctx
                        .run_inline_step(Nap::inline_call(NapIn {
                            key: value.key.clone(),
                            label: "long".to_owned(),
                            seconds: LONG_SECONDS,
                        }))
                        .await
                    {
                        Ok(_) => Ok(LongReport {
                            key: value.key,
                            warm,
                            long_nap_code: "COMPLETED".to_owned(),
                        }),
                        Err(StepError::Failed(never)) => match never {},
                        Err(StepError::NotCompleted(stopped)) => {
                            if matches!(&stopped.reason, StepEndReason::BuiltInFailure(_)) {
                                let code = stopped.reason.code().text().to_owned();
                                Ok(LongReport {
                                    key: value.key,
                                    warm,
                                    long_nap_code: code,
                                })
                            } else {
                                Err(stopped.into())
                            }
                        }
                    }
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Nap>()
                    .durable_function::<LongInline>()
            }

            pub fn long_inline_call(
                input: LongIn,
            ) -> DurableFunctionCall<LongIn, LongReport, NoError> {
                LongInline::call(input)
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
        Mode::SharedThread => panic!("MOD-03 runs on isolated and shared async seats"),
    }
}

fn worker_policy() -> WorkflowPolicy {
    WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT)
        .wake_up_time_limit(WAKE_UP_TIME_LIMIT)
        .wake_up_time_slice(WAKE_UP_TIME_SLICE)
        .linger(WAKE_UP_LINGER)
}

pub fn worker(mode: Mode) -> Worker {
    let worker = match mode {
        Mode::Isolated => Worker::new(format!("mod03-{}", mode.name()))
            .isolated(IsolatedProcesses::new(2))
            .workflows(worker_policy()),
        Mode::SharedAsync => Worker::new(format!("mod03-{}", mode.name()))
            .isolated(IsolatedProcesses::new(2))
            .shared_async(SharedAsyncProcesses::new(shared_spec(1, 4, MAX_DRAIN_TIME)))
            .workflows(worker_policy()),
        Mode::SharedThread => panic!("MOD-03 runs on isolated and shared async seats"),
    };
    scenario_liveness(worker)
}

pub fn long_inline_call(
    mode: Mode,
    input: LongIn,
) -> DurableFunctionCall<LongIn, LongReport, NoError> {
    match mode {
        Mode::Isolated => isolated::long_inline_call(input),
        Mode::SharedAsync => shared_async::long_inline_call(input),
        Mode::SharedThread => panic!("MOD-03 runs on isolated and shared async seats"),
    }
}

pub type LongInlineRef = DurableRunRef<LongIn, LongReport, NoError>;
pub type NapTaskRef = TaskRunRef<NapIn, Napped, NoError>;

pub fn long_inline_ref(id: perennial::WorkflowRunId) -> LongInlineRef {
    isolated::LongInline::ref_of(id)
}

pub fn nap_ref(id: perennial::TaskRunId) -> NapTaskRef {
    isolated::Nap::ref_of(id)
}
