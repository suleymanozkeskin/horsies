//! Scenario FLT-06: a poison wake-up and its neighbour.

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, Execution, NoError, RunStop, StepError, Task, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    BODY_TIMEOUT, effect_core, effect_core_blocking, start_only, start_only_blocking,
};
use crate::selection::Mode;

pub const INLINE_HOLD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(50);
pub const INLINE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
pub const POISON_TRIES: usize = 8;
pub const NEIGHBOUR_TRIES: usize = 4;
pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 4;
pub const NEIGHBOUR_GATE: &str = "neighbour";
pub const POISON_LABEL: &str = "poison";
pub const NEIGHBOUR_LABEL: &str = "neighbour";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub label: String,
}

fn kill_own_process() -> ! {
    let own = libc::pid_t::try_from(std::process::id()).expect("a process id fits pid_t");
    // SAFETY: `kill` reads its two integer arguments only; the process kills itself.
    let result = unsafe { libc::kill(own, libc::SIGKILL) };
    panic!("kill_self: the process outlived its own SIGKILL (kill returned {result})");
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct KillSelf;
            #[perennial::task]
            impl Task for KillSelf {
                const NAME: &'static str = "flt06_kill_self";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, INLINE_TIMEOUT)
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    start_only("poison", &value.label, &attempt).await;
                    kill_own_process()
                }
            }

            pub struct HoldInline;
            #[perennial::task]
            impl Task for HoldInline {
                const NAME: &'static str = "flt06_hold_inline";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, INLINE_HOLD_TIMEOUT)
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    effect_core("neighbour", &value.label, &attempt, Some(NEIGHBOUR_GATE)).await;
                    Ok(Done { label: value.label })
                }
            }

            async_effect_task!(
                Finish,
                name = "flt06_finish",
                input = Label,
                output = Done,
                body = "finish",
                key = |input: &Label| input.label.clone(),
                result = |input: Label| Done { label: input.label },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct Poison;
            #[perennial::workflow]
            impl DurableFunction for Poison {
                const NAME: &'static str = "flt06_poison";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, crate::programs::common::WORKFLOW_DEADLINE)
                }

                async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
                    let mut failure: Option<StepError<NoError>> = None;
                    for _ in 0..POISON_TRIES {
                        match ctx
                            .run_inline_step(KillSelf::inline_call(value.clone()))
                            .await
                        {
                            Ok(done) => return Ok(done),
                            Err(not_completed) => failure = Some(not_completed),
                        }
                    }
                    Err(failure.expect("the poison loop ran at least once").into())
                }
            }

            pub struct Neighbour;
            #[perennial::workflow]
            impl DurableFunction for Neighbour {
                const NAME: &'static str = "flt06_neighbour";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, crate::programs::common::WORKFLOW_DEADLINE)
                }

                async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
                    let mut held: Option<Result<Done, StepError<NoError>>> = None;
                    for _ in 0..NEIGHBOUR_TRIES {
                        match ctx
                            .run_inline_step(HoldInline::inline_call(value.clone()))
                            .await
                        {
                            Ok(done) => {
                                held = Some(Ok(done));
                                break;
                            }
                            Err(lost) => held = Some(Err(lost)),
                        }
                    }
                    match held.expect("the neighbour loop ran at least once") {
                        Ok(_) => match ctx.run_step(Finish::step_call(value)).await {
                            Ok(done) => Ok(done),
                            Err(failure) => Err(failure.into()),
                        },
                        Err(lost) => Err(lost.into()),
                    }
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<KillSelf>()
                    .task::<HoldInline>()
                    .task::<Finish>()
                    .durable_function::<Poison>()
                    .durable_function::<Neighbour>()
            }
            pub fn poison_call(value: Label) -> DurableFunctionCall<Label, Done, NoError> {
                Poison::call(value)
            }
            pub fn neighbour_call(value: Label) -> DurableFunctionCall<Label, Done, NoError> {
                Neighbour::call(value)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub mod shared_thread {
    use super::*;

    pub struct KillSelf;
    #[perennial::task]
    impl BlockingTask for KillSelf {
        const NAME: &'static str = "flt06_kill_self";
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, INLINE_TIMEOUT)
        }

        fn run(attempt: blocking::Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
            start_only_blocking("poison", &value.label, &attempt);
            kill_own_process()
        }
    }

    pub struct HoldInline;
    #[perennial::task]
    impl BlockingTask for HoldInline {
        const NAME: &'static str = "flt06_hold_inline";
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, INLINE_HOLD_TIMEOUT)
        }

        fn run(attempt: blocking::Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
            effect_core_blocking("neighbour", &value.label, &attempt, Some(NEIGHBOUR_GATE));
            Ok(Done { label: value.label })
        }
    }

    blocking_effect_task!(
        Finish,
        name = "flt06_finish",
        input = Label,
        output = Done,
        body = "finish",
        key = |input: &Label| input.label.clone(),
        result = |input: Label| Done { label: input.label },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    pub struct Poison;
    #[perennial::workflow]
    impl BlockingDurableFunction for Poison {
        const NAME: &'static str = "flt06_poison";
        const VERSION: u16 = 1;
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(
                Execution::Shared,
                crate::programs::common::WORKFLOW_DEADLINE,
            )
        }

        fn run(ctx: blocking::WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
            let mut failure: Option<StepError<NoError>> = None;
            for _ in 0..POISON_TRIES {
                match ctx.run_inline_step(KillSelf::inline_call(value.clone())) {
                    Ok(done) => return Ok(done),
                    Err(not_completed) => failure = Some(not_completed),
                }
            }
            Err(failure.expect("the poison loop ran at least once").into())
        }
    }

    pub struct Neighbour;
    #[perennial::workflow]
    impl BlockingDurableFunction for Neighbour {
        const NAME: &'static str = "flt06_neighbour";
        const VERSION: u16 = 1;
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(
                Execution::Shared,
                crate::programs::common::WORKFLOW_DEADLINE,
            )
        }

        fn run(ctx: blocking::WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
            let mut held: Option<Result<Done, StepError<NoError>>> = None;
            for _ in 0..NEIGHBOUR_TRIES {
                match ctx.run_inline_step(HoldInline::inline_call(value.clone())) {
                    Ok(done) => {
                        held = Some(Ok(done));
                        break;
                    }
                    Err(lost) => held = Some(Err(lost)),
                }
            }
            match held.expect("the neighbour loop ran at least once") {
                Ok(_) => match ctx.run_step(Finish::step_call(value)) {
                    Ok(done) => Ok(done),
                    Err(failure) => Err(failure.into()),
                },
                Err(lost) => Err(lost.into()),
            }
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<KillSelf>()
            .blocking_task::<HoldInline>()
            .blocking_task::<Finish>()
            .blocking_durable_function::<Poison>()
            .blocking_durable_function::<Neighbour>()
    }
    pub fn poison_call(value: Label) -> DurableFunctionCall<Label, Done, NoError> {
        Poison::call(value)
    }
    pub fn neighbour_call(value: Label) -> DurableFunctionCall<Label, Done, NoError> {
        Neighbour::call(value)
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
        &format!("flt06-{}", mode.name()),
        ISOLATED_PROCESSES,
        SEATS_PER_SHARED_PROCESS,
    )
}
pub fn poison_call(mode: Mode, value: Label) -> DurableFunctionCall<Label, Done, NoError> {
    match mode {
        Mode::Isolated => isolated::poison_call(value),
        Mode::SharedAsync => shared_async::poison_call(value),
        Mode::SharedThread => shared_thread::poison_call(value),
    }
}
pub fn neighbour_call(mode: Mode, value: Label) -> DurableFunctionCall<Label, Done, NoError> {
    match mode {
        Mode::Isolated => isolated::neighbour_call(value),
        Mode::SharedAsync => shared_async::neighbour_call(value),
        Mode::SharedThread => shared_thread::neighbour_call(value),
    }
}

pub type RunRef = DurableRunRef<Label, Done, NoError>;
pub fn poison_ref(id: perennial::WorkflowRunId) -> RunRef {
    isolated::Poison::ref_of(id)
}
pub fn neighbour_ref(id: perennial::WorkflowRunId) -> RunRef {
    isolated::Neighbour::ref_of(id)
}
