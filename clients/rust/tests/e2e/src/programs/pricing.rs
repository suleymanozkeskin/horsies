//! Scenario VER-03: a pricing engine in three versions, and a family that starts it as a child.
//!
//! Durable `ver03_price_run`, three versions:
//! - version 1: step `quote`, wait for `Go`, step `finalize`;
//! - version 2: the same journal up to the wait, then `finalize` and a new step `audit`;
//! - version 3: another first step (`screen`), then `quote`, the wait and `finalize`.
//!
//! Every version answers `Priced(label, code_version)`, with the version of the code that ended the run.
//! Durable `ver03_price_family` (version 1) waits for `Begin`, then runs `ver03_price_run` as a child and answers
//! the child's `Priced`. The family of a build calls the newest version that the build registers.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, Execution, FirstOf1, MatchKeyRequired, NoError, RunStop, Signal, Task, TaskCall,
    TaskRunRef, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::BODY_TIMEOUT;
use crate::selection::{Build, Mode};

pub const ALL_VERSIONS: [u16; 3] = [1, 2, 3];
pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(15 * 60);
pub const GO_WINDOW: Duration = Duration::from_secs(10 * 60);
pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 6;
pub const PRICE_RUN_NAME: &str = "ver03_price_run";
pub const PRICE_FAMILY_NAME: &str = "ver03_price_family";
pub const TASK_NAMES: [&str; 4] = [
    "ver03_quote",
    "ver03_finalize",
    "ver03_audit",
    "ver03_screen",
];

pub const GO: Signal<Go, Infallible, MatchKeyRequired> =
    Signal::new("ver03_go", 2).match_key_required();
pub const BEGIN: Signal<Begin, Infallible, MatchKeyRequired> =
    Signal::new("ver03_begin", 2).match_key_required();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Go {
    pub by: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Begin {
    pub by: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Step {
    pub label: String,
    pub step: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Priced {
    pub label: String,
    pub code_version: u16,
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            async_effect_task!(
                Quote,
                name = "ver03_quote",
                input = Label,
                output = Step,
                body = "quote",
                key = |input: &Label| input.label.clone(),
                result = |input: Label| Step {
                    label: input.label,
                    step: "quote".to_owned()
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                Finalize,
                name = "ver03_finalize",
                input = Label,
                output = Step,
                body = "finalize",
                key = |input: &Label| input.label.clone(),
                result = |input: Label| Step {
                    label: input.label,
                    step: "finalize".to_owned()
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                Audit,
                name = "ver03_audit",
                input = Label,
                output = Step,
                body = "audit",
                key = |input: &Label| input.label.clone(),
                result = |input: Label| Step {
                    label: input.label,
                    step: "audit".to_owned()
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                Screen,
                name = "ver03_screen",
                input = Label,
                output = Step,
                body = "screen",
                key = |input: &Label| input.label.clone(),
                result = |input: Label| Step {
                    label: input.label,
                    step: "screen".to_owned()
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct PriceRun1;

            #[horsies::workflow]
            impl DurableFunction for PriceRun1 {
                const NAME: &'static str = PRICE_RUN_NAME;
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Priced;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(GO)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Label,
                ) -> Result<Priced, RunStop<NoError>> {
                    let label = value.label.clone();
                    ctx.run_step(Quote::step_call(value.clone())).await?;
                    match ctx
                        .wait_first((GO.arrival_matching(&label),), GO_WINDOW)
                        .await
                    {
                        FirstOf1::First(_) => {}
                        FirstOf1::TimeReached(_) => {
                            panic!("{label}: no Go within the window")
                        }
                    }
                    ctx.run_step(Finalize::step_call(value)).await?;
                    Ok(Priced {
                        label,
                        code_version: 1,
                    })
                }
            }

            pub struct PriceRun2;

            #[horsies::workflow]
            impl DurableFunction for PriceRun2 {
                const NAME: &'static str = PRICE_RUN_NAME;
                const VERSION: u16 = 2;
                type Input = Label;
                type Output = Priced;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(GO)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Label,
                ) -> Result<Priced, RunStop<NoError>> {
                    let label = value.label.clone();
                    ctx.run_step(Quote::step_call(value.clone())).await?;
                    match ctx
                        .wait_first((GO.arrival_matching(&label),), GO_WINDOW)
                        .await
                    {
                        FirstOf1::First(_) => {}
                        FirstOf1::TimeReached(_) => {
                            panic!("{label}: no Go within the window")
                        }
                    }
                    ctx.run_step(Finalize::step_call(value.clone())).await?;
                    ctx.run_step(Audit::step_call(value)).await?;
                    Ok(Priced {
                        label,
                        code_version: 2,
                    })
                }
            }

            pub struct PriceRun3;

            #[horsies::workflow]
            impl DurableFunction for PriceRun3 {
                const NAME: &'static str = PRICE_RUN_NAME;
                const VERSION: u16 = 3;
                type Input = Label;
                type Output = Priced;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(GO)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Label,
                ) -> Result<Priced, RunStop<NoError>> {
                    let label = value.label.clone();
                    ctx.run_step(Screen::step_call(value.clone())).await?;
                    ctx.run_step(Quote::step_call(value.clone())).await?;
                    match ctx
                        .wait_first((GO.arrival_matching(&label),), GO_WINDOW)
                        .await
                    {
                        FirstOf1::First(_) => {}
                        FirstOf1::TimeReached(_) => {
                            panic!("{label}: no Go within the window")
                        }
                    }
                    ctx.run_step(Finalize::step_call(value)).await?;
                    Ok(Priced {
                        label,
                        code_version: 3,
                    })
                }
            }

            pub struct PriceFamily1;

            #[horsies::workflow]
            impl DurableFunction for PriceFamily1 {
                const NAME: &'static str = PRICE_FAMILY_NAME;
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Priced;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(BEGIN)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Label,
                ) -> Result<Priced, RunStop<NoError>> {
                    match ctx
                        .wait_first((BEGIN.arrival_matching(&value.label),), GO_WINDOW)
                        .await
                    {
                        FirstOf1::First(_) => {}
                        FirstOf1::TimeReached(_) => {
                            panic!("{}: no Begin within the window", value.label)
                        }
                    }
                    let priced = ctx
                        .run_child(PriceRun1::child_call(Label {
                            label: format!("{}-child", value.label),
                        }))
                        .await?;
                    Ok(priced)
                }
            }

            pub struct PriceFamily12;

            #[horsies::workflow]
            impl DurableFunction for PriceFamily12 {
                const NAME: &'static str = PRICE_FAMILY_NAME;
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Priced;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(BEGIN)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Label,
                ) -> Result<Priced, RunStop<NoError>> {
                    match ctx
                        .wait_first((BEGIN.arrival_matching(&value.label),), GO_WINDOW)
                        .await
                    {
                        FirstOf1::First(_) => {}
                        FirstOf1::TimeReached(_) => {
                            panic!("{}: no Begin within the window", value.label)
                        }
                    }
                    let priced = ctx
                        .run_child(PriceRun2::child_call(Label {
                            label: format!("{}-child", value.label),
                        }))
                        .await?;
                    Ok(priced)
                }
            }

            pub struct PriceFamily123;

            #[horsies::workflow]
            impl DurableFunction for PriceFamily123 {
                const NAME: &'static str = PRICE_FAMILY_NAME;
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Priced;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(BEGIN)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Label,
                ) -> Result<Priced, RunStop<NoError>> {
                    match ctx
                        .wait_first((BEGIN.arrival_matching(&value.label),), GO_WINDOW)
                        .await
                    {
                        FirstOf1::First(_) => {}
                        FirstOf1::TimeReached(_) => {
                            panic!("{}: no Begin within the window", value.label)
                        }
                    }
                    let priced = ctx
                        .run_child(PriceRun3::child_call(Label {
                            label: format!("{}-child", value.label),
                        }))
                        .await?;
                    Ok(priced)
                }
            }

            fn base_tasks() -> Definitions {
                Definitions::new()
                    .task::<Quote>()
                    .task::<Finalize>()
                    .task::<Audit>()
                    .task::<Screen>()
            }

            pub fn definitions(build: Build) -> Definitions {
                match build {
                    Build::PricingVersions1 => base_tasks()
                        .durable_function::<PriceRun1>()
                        .durable_function::<PriceFamily1>(),
                    Build::PricingVersions12 => base_tasks()
                        .durable_function::<PriceRun1>()
                        .durable_function::<PriceRun2>()
                        .durable_function::<PriceFamily12>(),
                    Build::PricingVersions123 => base_tasks()
                        .durable_function::<PriceRun1>()
                        .durable_function::<PriceRun2>()
                        .durable_function::<PriceRun3>()
                        .durable_function::<PriceFamily123>(),
                    other => panic!("VER-03 has no pricing build {other:?}"),
                }
            }

            pub fn price_run_call(
                version: u16,
                input: Label,
            ) -> DurableFunctionCall<Label, Priced, NoError> {
                match version {
                    1 => PriceRun1::call(input),
                    2 => PriceRun2::call(input),
                    3 => PriceRun3::call(input),
                    other => panic!("VER-03 has no price version {other}"),
                }
            }

            pub fn price_family_call(input: Label) -> DurableFunctionCall<Label, Priced, NoError> {
                PriceFamily123::call(input)
            }

            pub fn price_run_ref(
                version: u16,
                id: horsies::WorkflowRunId,
            ) -> DurableRunRef<Label, Priced, NoError> {
                match version {
                    1 => PriceRun1::ref_of(id),
                    2 => PriceRun2::ref_of(id),
                    3 => PriceRun3::ref_of(id),
                    other => panic!("VER-03 has no price version {other}"),
                }
            }

            pub fn price_family_ref(
                id: horsies::WorkflowRunId,
            ) -> DurableRunRef<Label, Priced, NoError> {
                PriceFamily123::ref_of(id)
            }

            pub fn quote_call(input: Label) -> TaskCall<Label, Step, NoError> {
                Quote::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub fn definitions(mode: Mode, build: Build) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(build),
        Mode::SharedAsync => shared_async::definitions(build),
        Mode::SharedThread => panic!("VER-03 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => mixed_worker_seats(
            &format!("ver03-{}", mode.name()),
            ISOLATED_PROCESSES,
            SEATS_PER_SHARED_PROCESS,
        ),
        Mode::SharedThread => panic!("VER-03 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn price_run_call(
    mode: Mode,
    version: u16,
    input: Label,
) -> DurableFunctionCall<Label, Priced, NoError> {
    match mode {
        Mode::Isolated => isolated::price_run_call(version, input),
        Mode::SharedAsync => shared_async::price_run_call(version, input),
        Mode::SharedThread => panic!("VER-03 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn price_family_call(mode: Mode, input: Label) -> DurableFunctionCall<Label, Priced, NoError> {
    match mode {
        Mode::Isolated => isolated::price_family_call(input),
        Mode::SharedAsync => shared_async::price_family_call(input),
        Mode::SharedThread => panic!("VER-03 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn quote_call(mode: Mode, input: Label) -> TaskCall<Label, Step, NoError> {
    match mode {
        Mode::Isolated => isolated::quote_call(input),
        Mode::SharedAsync => shared_async::quote_call(input),
        Mode::SharedThread => panic!("VER-03 runs on async bodies (isolated and shared_async)"),
    }
}

pub type PriceRunRef = DurableRunRef<Label, Priced, NoError>;
pub type PriceFamilyRef = DurableRunRef<Label, Priced, NoError>;
pub type StepTaskRef = TaskRunRef<Label, Step, NoError>;

pub fn price_run_ref(mode: Mode, version: u16, id: horsies::WorkflowRunId) -> PriceRunRef {
    match mode {
        Mode::Isolated => isolated::price_run_ref(version, id),
        Mode::SharedAsync => shared_async::price_run_ref(version, id),
        Mode::SharedThread => panic!("VER-03 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn price_family_ref(id: horsies::WorkflowRunId) -> PriceFamilyRef {
    isolated::price_family_ref(id)
}

pub fn quote_definition() -> horsies::DefinitionRef<StepTaskRef> {
    isolated::Quote::definition()
}

pub fn finalize_definition() -> horsies::DefinitionRef<StepTaskRef> {
    isolated::Finalize::definition()
}

pub fn audit_definition() -> horsies::DefinitionRef<StepTaskRef> {
    isolated::Audit::definition()
}

pub fn quote_ref(id: horsies::TaskRunId) -> StepTaskRef {
    isolated::Quote::ref_of(id)
}

pub fn finalize_ref(id: horsies::TaskRunId) -> StepTaskRef {
    isolated::Finalize::ref_of(id)
}

pub fn audit_ref(id: horsies::TaskRunId) -> StepTaskRef {
    isolated::Audit::ref_of(id)
}

#[allow(dead_code)]
fn task_contract<D: Task>(_marker: Attempt, _stop: AttemptStop<NoError>) {}
