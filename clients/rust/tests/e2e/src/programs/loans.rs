//! Scenario VER-01: a loan application and a deploy that patches it.
//!
//! Two builds of one program:
//! - build `LoansUnpatched`: durable `loan_application` version 1: `run_step` credit check, wait for an `Approval`,
//!   `run_step` disburse;
//! - build `LoansPatched`: the same name and version, with `Patch("ver01_fraud_check")` declared: when
//!   `patch_applies` holds, a second check (kind `fraud`) runs between the credit check and the wait.
//!
//! Both checks are one task, `ver01_check`: the step targets of a version are the tasks that its body names.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BoundedWaitAnswer, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, MatchKeyRequired, NoError, Patch,
    PerennialError, RunStop, Signal, StepError, Task, TaskRunRef, TaskSpec, Worker,
    WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{BODY_TIMEOUT, apply, start_only};
use crate::selection::{Build, Mode};

pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(15 * 60);
pub const APPROVAL_WINDOW: Duration = Duration::from_secs(10 * 60);
pub const ISOLATED_PROCESSES: u32 = 3;
pub const SEATS_PER_SHARED_PROCESS: u32 = 6;
pub const FRAUD_PATCH: Patch = Patch::new("ver01_fraud_check");
pub const CREDIT: &str = "credit";
pub const FRAUD: &str = "fraud";
pub const WORKFLOW_NAME: &str = "ver01_loan_application";

pub const APPROVAL: Signal<Approval, Infallible, MatchKeyRequired> =
    Signal::new("ver01_approval", 2).match_key_required();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Approval {
    pub approver: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Loan {
    pub loan_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckIn {
    pub loan_id: String,
    pub kind: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checked {
    pub loan_id: String,
    pub kind: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Disbursed {
    pub loan_id: String,
    pub approver: String,
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct Check;

            #[perennial::task]
            impl Task for Check {
                const NAME: &'static str = "ver01_check";
                type Input = CheckIn;
                type Output = Checked;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: CheckIn,
                ) -> Result<Checked, AttemptStop<NoError>> {
                    start_only(&input.kind, &input.loan_id, &attempt).await;
                    apply(&input.kind, &input.loan_id, &attempt).await;
                    Ok(Checked {
                        loan_id: input.loan_id,
                        kind: input.kind,
                    })
                }
            }

            async_effect_task!(
                Disburse,
                name = "ver01_disburse",
                input = Loan,
                output = Disbursed,
                body = "disburse",
                key = |input: &Loan| input.loan_id.clone(),
                result = |input: Loan| Disbursed {
                    loan_id: input.loan_id,
                    approver: "approved".to_owned()
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct LoanApplicationUnpatched;

            #[perennial::workflow]
            impl DurableFunction for LoanApplicationUnpatched {
                const NAME: &'static str = WORKFLOW_NAME;
                const VERSION: u16 = 1;
                type Input = Loan;
                type Output = Disbursed;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(APPROVAL)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Loan,
                ) -> Result<Disbursed, RunStop<NoError>> {
                    let loan_id = value.loan_id.clone();
                    ctx.run_step(Check::step_call(CheckIn {
                        loan_id: loan_id.clone(),
                        kind: CREDIT.to_owned(),
                    }))
                    .await?;
                    let approver = match ctx
                        .wait(APPROVAL.arrival_matching(&loan_id), APPROVAL_WINDOW)
                        .await
                    {
                        BoundedWaitAnswer::Member(received) => received.payload.approver,
                        BoundedWaitAnswer::TimeReached(_) => {
                            panic!("loan {loan_id}: no approval within the window")
                        }
                    };
                    let done = ctx.run_step(Disburse::step_call(Loan { loan_id })).await?;
                    Ok(Disbursed {
                        loan_id: done.loan_id,
                        approver,
                    })
                }
            }

            pub struct LoanApplicationPatched;

            #[perennial::workflow]
            impl DurableFunction for LoanApplicationPatched {
                const NAME: &'static str = WORKFLOW_NAME;
                const VERSION: u16 = 1;
                type Input = Loan;
                type Output = Disbursed;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(APPROVAL)
                        .patch(FRAUD_PATCH)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Loan,
                ) -> Result<Disbursed, RunStop<NoError>> {
                    let loan_id = value.loan_id.clone();
                    ctx.run_step(Check::step_call(CheckIn {
                        loan_id: loan_id.clone(),
                        kind: CREDIT.to_owned(),
                    }))
                    .await?;
                    if ctx.patch_applies(FRAUD_PATCH).await {
                        ctx.run_step(Check::step_call(CheckIn {
                            loan_id: loan_id.clone(),
                            kind: FRAUD.to_owned(),
                        }))
                        .await?;
                    }
                    let approver = match ctx
                        .wait(APPROVAL.arrival_matching(&loan_id), APPROVAL_WINDOW)
                        .await
                    {
                        BoundedWaitAnswer::Member(received) => received.payload.approver,
                        BoundedWaitAnswer::TimeReached(_) => {
                            panic!("loan {loan_id}: no approval within the window")
                        }
                    };
                    let done = ctx.run_step(Disburse::step_call(Loan { loan_id })).await?;
                    Ok(Disbursed {
                        loan_id: done.loan_id,
                        approver,
                    })
                }
            }

            pub fn definitions(build: Build) -> Definitions {
                match build {
                    Build::LoansUnpatched => Definitions::new()
                        .task::<Check>()
                        .task::<Disburse>()
                        .durable_function::<LoanApplicationUnpatched>(),
                    Build::LoansPatched => Definitions::new()
                        .task::<Check>()
                        .task::<Disburse>()
                        .durable_function::<LoanApplicationPatched>(),
                    other => panic!("VER-01 has no loan build {other:?}"),
                }
            }

            pub fn loan_application_call(
                build: Build,
                input: Loan,
            ) -> DurableFunctionCall<Loan, Disbursed, NoError> {
                match build {
                    Build::LoansUnpatched => LoanApplicationUnpatched::call(input),
                    Build::LoansPatched => LoanApplicationPatched::call(input),
                    other => panic!("VER-01 has no loan build {other:?}"),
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
        Mode::SharedThread => panic!("VER-01 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => mixed_worker_seats(
            &format!("ver01-{}", mode.name()),
            ISOLATED_PROCESSES,
            SEATS_PER_SHARED_PROCESS,
        ),
        Mode::SharedThread => panic!("VER-01 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn loan_application_call(
    mode: Mode,
    build: Build,
    input: Loan,
) -> DurableFunctionCall<Loan, Disbursed, NoError> {
    match mode {
        Mode::Isolated => isolated::loan_application_call(build, input),
        Mode::SharedAsync => shared_async::loan_application_call(build, input),
        Mode::SharedThread => panic!("VER-01 runs on async bodies (isolated and shared_async)"),
    }
}

pub type LoanRunRef = DurableRunRef<Loan, Disbursed, NoError>;
pub type CheckTaskRef = TaskRunRef<CheckIn, Checked, NoError>;
pub type DisburseTaskRef = TaskRunRef<Loan, Disbursed, NoError>;

pub fn loan_application_ref(id: perennial::WorkflowRunId) -> LoanRunRef {
    isolated::LoanApplicationUnpatched::ref_of(id)
}

pub fn loan_application_definition() -> perennial::DefinitionRef<LoanRunRef> {
    isolated::LoanApplicationUnpatched::definition()
}

pub fn check_ref(id: perennial::TaskRunId) -> CheckTaskRef {
    isolated::Check::ref_of(id)
}

pub fn check_definition() -> perennial::DefinitionRef<CheckTaskRef> {
    isolated::Check::definition()
}

pub fn disburse_ref(id: perennial::TaskRunId) -> DisburseTaskRef {
    isolated::Disburse::ref_of(id)
}

pub fn disburse_definition() -> perennial::DefinitionRef<DisburseTaskRef> {
    isolated::Disburse::definition()
}

#[allow(dead_code)]
fn contract_check<E: PerennialError>(_: Option<StepError<E>>) {}
