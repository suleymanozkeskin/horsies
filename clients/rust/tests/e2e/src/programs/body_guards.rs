//! Scenario VER-02 body guards: concurrent journal calls, a swallowed suspend and an undeclared step target.
//!
//! - `concurrent`: the body starts `ctx.now()` and `ctx.new_id()` at the same time through a helper method so the body
//!   scan sees no concurrency call; the second context call meets the in-flight latch and the run quarantines.
//! - `swallow`: the body suppresses the suspend of `ctx.sleep` and returns; the core sees a body that returned after
//!   its suspend was armed and quarantines `DURABLE_SUSPEND_SWALLOWED`.
//! - `undeclared`: the body calls `ctx.run_step` through a helper method of the context extension trait so the body
//!   scan lists no task in the version's step definitions; the call quarantines `STEP_NOT_IN_DEFINITIONS` before a
//!   step row is written.

use std::future::Future;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    Execution, NoError, RunStop, StepError, StepOutcome, Task, TaskSpec, Timestamp,
    WorkflowContext,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE};
use crate::selection::Mode;

pub const SUSPEND_SLEEP: Duration = Duration::from_secs(1);
pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 4;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuardIn {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuardDone {
    pub label: String,
}

pub type GuardRef = perennial::DurableRunRef<GuardIn, GuardDone, NoError>;

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            trait GuardCalls {
                fn concurrent_calls(&self) -> impl Future<Output = (Timestamp, Uuid)> + Send;
                fn suppressed_sleep(&self) -> impl Future<Output = ()> + Send;
                fn run_step_through_alias(
                    &self,
                    value: GuardIn,
                ) -> impl Future<Output = StepOutcome<GuardDone, NoError>> + Send;
            }

            impl GuardCalls for WorkflowContext {
                fn concurrent_calls(&self) -> impl Future<Output = (Timestamp, Uuid)> + Send {
                    async move { tokio::join!(self.now(), self.new_id()) }
                }

                fn suppressed_sleep(&self) -> impl Future<Output = ()> + Send {
                    async move {
                        let sleep = self.sleep(SUSPEND_SLEEP);
                        tokio::pin!(sleep);
                        let mut woken = false;
                        std::future::poll_fn(move |cx| {
                            if woken {
                                return std::task::Poll::Ready(());
                            }
                            match sleep.as_mut().poll(cx) {
                                std::task::Poll::Ready(()) => std::task::Poll::Ready(()),
                                std::task::Poll::Pending => {
                                    woken = true;
                                    std::task::Poll::Pending
                                }
                            }
                        })
                        .await;
                    }
                }

                fn run_step_through_alias(
                    &self,
                    value: GuardIn,
                ) -> impl Future<Output = StepOutcome<GuardDone, NoError>> + Send {
                    async move { self.run_step(GuardStep::step_call(value)).await }
                }
            }

            async_effect_task!(
                GuardStep,
                name = "ver02_guard_step",
                input = GuardIn,
                output = GuardDone,
                body = "guard_step",
                key = |input: &GuardIn| input.label.clone(),
                result = |input: GuardIn| GuardDone { label: input.label },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct GuardConcurrent;

            #[perennial::workflow]
            impl DurableFunction for GuardConcurrent {
                const NAME: &'static str = "ver02_guard_concurrent";
                const VERSION: u16 = 1;
                type Input = GuardIn;
                type Output = GuardDone;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: GuardIn,
                ) -> Result<GuardDone, RunStop<NoError>> {
                    let (_now, _id) = ctx.concurrent_calls().await;
                    Ok(GuardDone { label: value.label })
                }
            }

            pub struct GuardSwallow;

            #[perennial::workflow]
            impl DurableFunction for GuardSwallow {
                const NAME: &'static str = "ver02_guard_swallow";
                const VERSION: u16 = 1;
                type Input = GuardIn;
                type Output = GuardDone;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: GuardIn,
                ) -> Result<GuardDone, RunStop<NoError>> {
                    ctx.suppressed_sleep().await;
                    Ok(GuardDone { label: value.label })
                }
            }

            pub struct GuardUndeclared;

            #[perennial::workflow]
            impl DurableFunction for GuardUndeclared {
                const NAME: &'static str = "ver02_guard_undeclared";
                const VERSION: u16 = 1;
                type Input = GuardIn;
                type Output = GuardDone;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: GuardIn,
                ) -> Result<GuardDone, RunStop<NoError>> {
                    match ctx.run_step_through_alias(value).await {
                        Ok(done) => Ok(done),
                        Err(StepError::Failed(never)) => match never {},
                        Err(StepError::NotCompleted(failure)) => Err(failure.into()),
                    }
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<GuardStep>()
                    .durable_function::<GuardConcurrent>()
                    .durable_function::<GuardSwallow>()
                    .durable_function::<GuardUndeclared>()
            }

            pub fn concurrent_call(
                input: GuardIn,
            ) -> DurableFunctionCall<GuardIn, GuardDone, NoError> {
                GuardConcurrent::call(input)
            }

            pub fn swallow_call(
                input: GuardIn,
            ) -> DurableFunctionCall<GuardIn, GuardDone, NoError> {
                GuardSwallow::call(input)
            }

            pub fn undeclared_call(
                input: GuardIn,
            ) -> DurableFunctionCall<GuardIn, GuardDone, NoError> {
                GuardUndeclared::call(input)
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
        Mode::SharedThread => panic!("body guards run on async bodies (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> perennial::Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => mixed_worker_seats(
            &format!("body-guards-{}", mode.name()),
            ISOLATED_PROCESSES,
            SEATS_PER_SHARED_PROCESS,
        ),
        Mode::SharedThread => panic!("body guards run on async bodies (isolated and shared_async)"),
    }
}

pub fn concurrent_call(
    mode: Mode,
    input: GuardIn,
) -> DurableFunctionCall<GuardIn, GuardDone, NoError> {
    match mode {
        Mode::Isolated => isolated::concurrent_call(input),
        Mode::SharedAsync => shared_async::concurrent_call(input),
        Mode::SharedThread => panic!("body guards run on async bodies (isolated and shared_async)"),
    }
}

pub fn swallow_call(
    mode: Mode,
    input: GuardIn,
) -> DurableFunctionCall<GuardIn, GuardDone, NoError> {
    match mode {
        Mode::Isolated => isolated::swallow_call(input),
        Mode::SharedAsync => shared_async::swallow_call(input),
        Mode::SharedThread => panic!("body guards run on async bodies (isolated and shared_async)"),
    }
}

pub fn undeclared_call(
    mode: Mode,
    input: GuardIn,
) -> DurableFunctionCall<GuardIn, GuardDone, NoError> {
    match mode {
        Mode::Isolated => isolated::undeclared_call(input),
        Mode::SharedAsync => shared_async::undeclared_call(input),
        Mode::SharedThread => panic!("body guards run on async bodies (isolated and shared_async)"),
    }
}
