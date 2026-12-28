//! Scenario VER-02: a claims flow and four deploys of it.
//!
//! Four builds of one durable function (`ver02_claim_flow`, version 1):
//! - build `ClaimFirst`: `intake`, `assess`, `review`, wait for a `Decision`, `pay`;
//! - build `ClaimReordered`: `review` before `assess` (a reorder of steps 2 and 3), the rest as `ClaimFirst`;
//! - build `ClaimFixed`: the order of `ClaimFirst` again (the fix);
//! - build `ClaimChangedInput`: the order of `ClaimFirst`, with another input for `assess` (a changed step input).
//!
//! All builds name the same five tasks (`ver02_assess_note` runs only in build `ClaimCompatibleOutput`), so they have
//! the same wait edges. `intake` runs on the queue
//! `ver02_intake` so that the scenario can hold one run in front of it.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BoundedWaitAnswer, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, MatchKeyRequired, NoError, Queue, RunStop,
    Signal, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::BODY_TIMEOUT;
use crate::selection::{Build, Mode};

pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(15 * 60);
pub const DECISION_WINDOW: Duration = Duration::from_secs(10 * 60);
pub const ISOLATED_PROCESSES: u32 = 3;
pub const SEATS_PER_SHARED_PROCESS: u32 = 6;
pub const INTAKE_QUEUE_NAME: &str = "ver02_intake";
pub const INTAKE_QUEUE: Queue = Queue::new(INTAKE_QUEUE_NAME, 5);
pub const ASSESSMENT_RULES: &str = "rules-1";
pub const CHANGED_ASSESSMENT_RULES: &str = "rules-2";
pub const WORKFLOW_NAME: &str = "ver02_claim_flow";

pub const DECISION: Signal<Decision, Infallible, MatchKeyRequired> =
    Signal::new("ver02_decision", 2).match_key_required();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Decision {
    pub adjuster: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claim {
    pub claim_id: String,
}

/// The input of build `ClaimBadRunInput` for the flow, and of build `ClaimBadStepInput` for `intake`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntClaim {
    pub claim_id: i64,
}

/// The output of `assess` in build `ClaimCompatibleOutput`: a stored output of the other builds has no `note`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotedDone {
    pub claim_id: String,
    #[serde(default = "default_note")]
    pub note: String,
}

pub const DEFAULT_NOTE: &str = "default-note";

fn default_note() -> String {
    DEFAULT_NOTE.to_owned()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Assessment {
    pub claim_id: String,
    pub rules: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub claim_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangedDone {
    pub claim_id: String,
    pub extra: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Paid {
    pub claim_id: String,
    pub adjuster: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PayIn {
    pub claim_id: String,
    pub adjuster: String,
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            async_effect_task!(
                Intake,
                name = "ver02_intake",
                input = Claim,
                output = Done,
                body = "intake",
                key = |input: &Claim| input.claim_id.clone(),
                result = |input: Claim| Done {
                    claim_id: input.claim_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT).queue(INTAKE_QUEUE),
            );

            async_effect_task!(
                Assess,
                name = "ver02_assess",
                input = Assessment,
                output = Done,
                body = "assess",
                key = |input: &Assessment| input.claim_id.clone(),
                result = |input: Assessment| Done {
                    claim_id: input.claim_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                AssessChanged,
                name = "ver02_assess",
                input = Assessment,
                output = ChangedDone,
                body = "assess",
                key = |input: &Assessment| input.claim_id.clone(),
                result = |input: Assessment| ChangedDone {
                    claim_id: input.claim_id,
                    extra: 1
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                Review,
                name = "ver02_review",
                input = Claim,
                output = Done,
                body = "review",
                key = |input: &Claim| input.claim_id.clone(),
                result = |input: Claim| Done {
                    claim_id: input.claim_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                Pay,
                name = "ver02_pay",
                input = PayIn,
                output = Paid,
                body = "pay",
                key = |input: &PayIn| input.claim_id.clone(),
                result = |input: PayIn| Paid {
                    claim_id: input.claim_id,
                    adjuster: input.adjuster
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                IntakeNumbered,
                name = "ver02_intake",
                input = IntClaim,
                output = Done,
                body = "intake",
                key = |input: &IntClaim| input.claim_id.to_string(),
                result = |input: IntClaim| Done {
                    claim_id: input.claim_id.to_string()
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT).queue(INTAKE_QUEUE),
            );

            async_effect_task!(
                AssessNoted,
                name = "ver02_assess",
                input = Assessment,
                output = NotedDone,
                body = "assess",
                key = |input: &Assessment| input.claim_id.clone(),
                result = |input: Assessment| NotedDone {
                    claim_id: input.claim_id,
                    note: DEFAULT_NOTE.to_owned()
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                AssessNote,
                name = "ver02_assess_note",
                input = Assessment,
                output = Done,
                body = "assess_note",
                key = |input: &Assessment| format!("{}|{}", input.claim_id, input.rules),
                result = |input: Assessment| Done {
                    claim_id: input.claim_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct ClaimFlowCompatibleOutput;

            #[perennial::workflow]
            impl DurableFunction for ClaimFlowCompatibleOutput {
                const NAME: &'static str = WORKFLOW_NAME;
                const VERSION: u16 = 1;
                type Input = Claim;
                type Output = Paid;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(DECISION)
                        .other_target(AssessNote::definition())
                }

                async fn run(ctx: WorkflowContext, value: Claim) -> Result<Paid, RunStop<NoError>> {
                    let claim_id = value.claim_id.clone();
                    ctx.run_step(Intake::step_call(value.clone())).await?;
                    let assessed = ctx
                        .run_step(AssessNoted::step_call(Assessment {
                            claim_id: claim_id.clone(),
                            rules: ASSESSMENT_RULES.to_owned(),
                        }))
                        .await?;
                    ctx.run_step(Review::step_call(value)).await?;
                    let adjuster = match ctx
                        .wait(DECISION.arrival_matching(&claim_id), DECISION_WINDOW)
                        .await
                    {
                        BoundedWaitAnswer::Member(received) => received.payload.adjuster,
                        BoundedWaitAnswer::TimeReached(_) => {
                            panic!("claim {claim_id}: no decision within the window")
                        }
                    };
                    ctx.run_step(AssessNote::step_call(Assessment {
                        claim_id: claim_id.clone(),
                        rules: assessed.note,
                    }))
                    .await?;
                    let paid = ctx
                        .run_step(Pay::step_call(PayIn { claim_id, adjuster }))
                        .await?;
                    Ok(paid)
                }
            }

            pub struct ClaimFlowFirst;

            #[perennial::workflow]
            impl DurableFunction for ClaimFlowFirst {
                const NAME: &'static str = WORKFLOW_NAME;
                const VERSION: u16 = 1;
                type Input = Claim;
                type Output = Paid;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(DECISION)
                        .other_target(AssessNote::definition())
                }

                async fn run(ctx: WorkflowContext, value: Claim) -> Result<Paid, RunStop<NoError>> {
                    let claim_id = value.claim_id.clone();
                    ctx.run_step(Intake::step_call(value.clone())).await?;
                    ctx.run_step(Assess::step_call(Assessment {
                        claim_id: claim_id.clone(),
                        rules: ASSESSMENT_RULES.to_owned(),
                    }))
                    .await?;
                    ctx.run_step(Review::step_call(value)).await?;
                    let adjuster = match ctx
                        .wait(DECISION.arrival_matching(&claim_id), DECISION_WINDOW)
                        .await
                    {
                        BoundedWaitAnswer::Member(received) => received.payload.adjuster,
                        BoundedWaitAnswer::TimeReached(_) => {
                            panic!("claim {claim_id}: no decision within the window")
                        }
                    };
                    let paid = ctx
                        .run_step(Pay::step_call(PayIn { claim_id, adjuster }))
                        .await?;
                    Ok(paid)
                }
            }

            pub struct ClaimFlowReordered;

            #[perennial::workflow]
            impl DurableFunction for ClaimFlowReordered {
                const NAME: &'static str = WORKFLOW_NAME;
                const VERSION: u16 = 1;
                type Input = Claim;
                type Output = Paid;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(DECISION)
                        .other_target(AssessNote::definition())
                }

                async fn run(ctx: WorkflowContext, value: Claim) -> Result<Paid, RunStop<NoError>> {
                    let claim_id = value.claim_id.clone();
                    ctx.run_step(Intake::step_call(value.clone())).await?;
                    ctx.run_step(Review::step_call(value)).await?;
                    ctx.run_step(Assess::step_call(Assessment {
                        claim_id: claim_id.clone(),
                        rules: ASSESSMENT_RULES.to_owned(),
                    }))
                    .await?;
                    let adjuster = match ctx
                        .wait(DECISION.arrival_matching(&claim_id), DECISION_WINDOW)
                        .await
                    {
                        BoundedWaitAnswer::Member(received) => received.payload.adjuster,
                        BoundedWaitAnswer::TimeReached(_) => {
                            panic!("claim {claim_id}: no decision within the window")
                        }
                    };
                    let paid = ctx
                        .run_step(Pay::step_call(PayIn { claim_id, adjuster }))
                        .await?;
                    Ok(paid)
                }
            }

            pub struct ClaimFlowFixed;

            #[perennial::workflow]
            impl DurableFunction for ClaimFlowFixed {
                const NAME: &'static str = WORKFLOW_NAME;
                const VERSION: u16 = 1;
                type Input = Claim;
                type Output = Paid;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(DECISION)
                        .other_target(AssessNote::definition())
                }

                async fn run(ctx: WorkflowContext, value: Claim) -> Result<Paid, RunStop<NoError>> {
                    let claim_id = value.claim_id.clone();
                    ctx.run_step(Intake::step_call(value.clone())).await?;
                    ctx.run_step(Assess::step_call(Assessment {
                        claim_id: claim_id.clone(),
                        rules: ASSESSMENT_RULES.to_owned(),
                    }))
                    .await?;
                    ctx.run_step(Review::step_call(value)).await?;
                    let adjuster = match ctx
                        .wait(DECISION.arrival_matching(&claim_id), DECISION_WINDOW)
                        .await
                    {
                        BoundedWaitAnswer::Member(received) => received.payload.adjuster,
                        BoundedWaitAnswer::TimeReached(_) => {
                            panic!("claim {claim_id}: no decision within the window")
                        }
                    };
                    let paid = ctx
                        .run_step(Pay::step_call(PayIn { claim_id, adjuster }))
                        .await?;
                    Ok(paid)
                }
            }

            pub struct ClaimFlowChangedInput;

            #[perennial::workflow]
            impl DurableFunction for ClaimFlowChangedInput {
                const NAME: &'static str = WORKFLOW_NAME;
                const VERSION: u16 = 1;
                type Input = Claim;
                type Output = Paid;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(DECISION)
                        .other_target(AssessNote::definition())
                }

                async fn run(ctx: WorkflowContext, value: Claim) -> Result<Paid, RunStop<NoError>> {
                    let claim_id = value.claim_id.clone();
                    ctx.run_step(Intake::step_call(value.clone())).await?;
                    ctx.run_step(Assess::step_call(Assessment {
                        claim_id: claim_id.clone(),
                        rules: CHANGED_ASSESSMENT_RULES.to_owned(),
                    }))
                    .await?;
                    ctx.run_step(Review::step_call(value)).await?;
                    let adjuster = match ctx
                        .wait(DECISION.arrival_matching(&claim_id), DECISION_WINDOW)
                        .await
                    {
                        BoundedWaitAnswer::Member(received) => received.payload.adjuster,
                        BoundedWaitAnswer::TimeReached(_) => {
                            panic!("claim {claim_id}: no decision within the window")
                        }
                    };
                    let paid = ctx
                        .run_step(Pay::step_call(PayIn { claim_id, adjuster }))
                        .await?;
                    Ok(paid)
                }
            }

            pub struct ClaimFlowChangedOutput;

            #[perennial::workflow]
            impl DurableFunction for ClaimFlowChangedOutput {
                const NAME: &'static str = WORKFLOW_NAME;
                const VERSION: u16 = 1;
                type Input = Claim;
                type Output = Paid;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(DECISION)
                        .other_target(AssessNote::definition())
                }

                async fn run(ctx: WorkflowContext, value: Claim) -> Result<Paid, RunStop<NoError>> {
                    let claim_id = value.claim_id.clone();
                    ctx.run_step(Intake::step_call(value.clone())).await?;
                    ctx.run_step(AssessChanged::step_call(Assessment {
                        claim_id: claim_id.clone(),
                        rules: ASSESSMENT_RULES.to_owned(),
                    }))
                    .await?;
                    ctx.run_step(Review::step_call(value)).await?;
                    let adjuster = match ctx
                        .wait(DECISION.arrival_matching(&claim_id), DECISION_WINDOW)
                        .await
                    {
                        BoundedWaitAnswer::Member(received) => received.payload.adjuster,
                        BoundedWaitAnswer::TimeReached(_) => {
                            panic!("claim {claim_id}: no decision within the window")
                        }
                    };
                    let paid = ctx
                        .run_step(Pay::step_call(PayIn { claim_id, adjuster }))
                        .await?;
                    Ok(paid)
                }
            }

            pub struct ClaimFlowEarlyReturn;

            #[perennial::workflow]
            impl DurableFunction for ClaimFlowEarlyReturn {
                const NAME: &'static str = WORKFLOW_NAME;
                const VERSION: u16 = 1;
                type Input = Claim;
                type Output = Paid;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(DECISION)
                        .other_target(AssessNote::definition())
                }

                async fn run(ctx: WorkflowContext, value: Claim) -> Result<Paid, RunStop<NoError>> {
                    let claim_id = value.claim_id.clone();
                    ctx.run_step(Intake::step_call(value.clone())).await?;
                    if claim_id.is_empty() {
                        let _ = ctx
                            .run_step(Assess::step_call(Assessment {
                                claim_id: claim_id.clone(),
                                rules: ASSESSMENT_RULES.to_owned(),
                            }))
                            .await;
                        let _ = ctx.run_step(Review::step_call(value)).await;
                        let _ = ctx
                            .run_step(Pay::step_call(PayIn {
                                claim_id: claim_id.clone(),
                                adjuster: String::new(),
                            }))
                            .await;
                    }
                    Ok(Paid {
                        claim_id,
                        adjuster: "returned-early".to_owned(),
                    })
                }
            }

            pub struct ClaimFlowIntInput;

            #[perennial::workflow]
            impl DurableFunction for ClaimFlowIntInput {
                const NAME: &'static str = WORKFLOW_NAME;
                const VERSION: u16 = 1;
                type Input = IntClaim;
                type Output = Paid;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(DECISION)
                        .other_target(AssessNote::definition())
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: IntClaim,
                ) -> Result<Paid, RunStop<NoError>> {
                    // The calls name the four tasks, so this build has the same wait edges as the others.
                    if value.claim_id < 0 {
                        let claim_id = value.claim_id.to_string();
                        let claim = Claim {
                            claim_id: claim_id.clone(),
                        };
                        ctx.run_step(Intake::step_call(claim.clone())).await?;
                        ctx.run_step(Assess::step_call(Assessment {
                            claim_id: claim_id.clone(),
                            rules: ASSESSMENT_RULES.to_owned(),
                        }))
                        .await?;
                        ctx.run_step(Review::step_call(claim)).await?;
                        ctx.run_step(Pay::step_call(PayIn {
                            claim_id,
                            adjuster: String::new(),
                        }))
                        .await?;
                    }
                    panic!("this body must not run on a stored string claim id")
                }
            }

            pub fn definitions(build: Build) -> Definitions {
                match build {
                    Build::ClaimChangedOutput => Definitions::new()
                        .task::<Intake>()
                        .task::<AssessChanged>()
                        .task::<Review>()
                        .task::<Pay>()
                        .task::<AssessNote>()
                        .durable_function::<ClaimFlowChangedOutput>(),
                    Build::ClaimCompatibleOutput => Definitions::new()
                        .task::<Intake>()
                        .task::<AssessNoted>()
                        .task::<Review>()
                        .task::<Pay>()
                        .task::<AssessNote>()
                        .durable_function::<ClaimFlowCompatibleOutput>(),
                    // Only the task: this build runs the attempt of `intake` and no wake-up of the claim flow.
                    Build::ClaimBadStepInput => Definitions::new().task::<IntakeNumbered>(),
                    other => {
                        let base = Definitions::new()
                            .task::<Intake>()
                            .task::<Assess>()
                            .task::<Review>()
                            .task::<Pay>()
                            .task::<AssessNote>();
                        match other {
                            Build::ClaimFirst => base.durable_function::<ClaimFlowFirst>(),
                            Build::ClaimReordered => base.durable_function::<ClaimFlowReordered>(),
                            Build::ClaimFixed => base.durable_function::<ClaimFlowFixed>(),
                            Build::ClaimChangedInput => {
                                base.durable_function::<ClaimFlowChangedInput>()
                            }
                            Build::ClaimEarlyReturn => {
                                base.durable_function::<ClaimFlowEarlyReturn>()
                            }
                            Build::ClaimBadRunInput => base.durable_function::<ClaimFlowIntInput>(),
                            other => panic!("VER-02 has no claim build {other:?}"),
                        }
                    }
                }
            }

            pub fn claim_flow_call(
                build: Build,
                input: Claim,
            ) -> DurableFunctionCall<Claim, Paid, NoError> {
                match build {
                    Build::ClaimFirst => ClaimFlowFirst::call(input),
                    Build::ClaimReordered => ClaimFlowReordered::call(input),
                    Build::ClaimFixed => ClaimFlowFixed::call(input),
                    Build::ClaimChangedInput => ClaimFlowChangedInput::call(input),
                    Build::ClaimEarlyReturn => ClaimFlowEarlyReturn::call(input),
                    Build::ClaimChangedOutput => ClaimFlowChangedOutput::call(input),
                    Build::ClaimCompatibleOutput => ClaimFlowCompatibleOutput::call(input),
                    other => panic!("VER-02 has no claim build {other:?}"),
                }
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
        Mode::SharedThread => panic!("VER-02 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => mixed_worker_seats(
            &format!("ver02-{}", mode.name()),
            ISOLATED_PROCESSES,
            SEATS_PER_SHARED_PROCESS,
        ),
        Mode::SharedThread => panic!("VER-02 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn claim_flow_call(
    mode: Mode,
    build: Build,
    input: Claim,
) -> DurableFunctionCall<Claim, Paid, NoError> {
    match mode {
        Mode::Isolated => isolated::claim_flow_call(build, input),
        Mode::SharedAsync => shared_async::claim_flow_call(build, input),
        Mode::SharedThread => panic!("VER-02 runs on async bodies (isolated and shared_async)"),
    }
}

pub type ClaimRunRef = DurableRunRef<Claim, Paid, NoError>;
pub type IntakeTaskRef = TaskRunRef<Claim, Done, NoError>;
pub type AssessTaskRef = TaskRunRef<Assessment, Done, NoError>;
pub type ReviewTaskRef = TaskRunRef<Claim, Done, NoError>;
pub type PayTaskRef = TaskRunRef<PayIn, Paid, NoError>;

pub fn claim_flow_ref(id: perennial::WorkflowRunId) -> ClaimRunRef {
    isolated::ClaimFlowFirst::ref_of(id)
}

pub fn claim_flow_definition() -> perennial::DefinitionRef<ClaimRunRef> {
    isolated::ClaimFlowFirst::definition()
}

pub fn intake_ref(id: perennial::TaskRunId) -> IntakeTaskRef {
    isolated::Intake::ref_of(id)
}

pub fn intake_definition() -> perennial::DefinitionRef<IntakeTaskRef> {
    isolated::Intake::definition()
}

pub fn assess_ref(id: perennial::TaskRunId) -> AssessTaskRef {
    isolated::Assess::ref_of(id)
}

pub fn assess_definition() -> perennial::DefinitionRef<AssessTaskRef> {
    isolated::Assess::definition()
}

pub fn review_ref(id: perennial::TaskRunId) -> ReviewTaskRef {
    isolated::Review::ref_of(id)
}

pub fn review_definition() -> perennial::DefinitionRef<ReviewTaskRef> {
    isolated::Review::definition()
}

pub fn pay_ref(id: perennial::TaskRunId) -> PayTaskRef {
    isolated::Pay::ref_of(id)
}

pub fn pay_definition() -> perennial::DefinitionRef<PayTaskRef> {
    isolated::Pay::definition()
}
