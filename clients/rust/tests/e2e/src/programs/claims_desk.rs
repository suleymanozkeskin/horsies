//! Scenario CTL-05: the claims desk, a durable function that is paused while it waits.

use std::convert::Infallible;
use std::time::Duration;

use horsies::blocking;
use horsies::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, ChildAtParentEnd, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, FirstOf1, NoError, RunDeadline, RunStop,
    Signal, StopRequestAnswer, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, StoppableGateAnswer};
use crate::programs::common::{
    GATED_BODY_TIMEOUT, apply, apply_blocking, mixed_worker, start_only, start_only_blocking,
};
use crate::selection::Mode;

pub const EVIDENCE_WINDOW: Duration = Duration::from_secs(5 * 60);
pub const ISOLATED_PROCESSES: u32 = 10;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub stage: String,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimIn {
    pub label: String,
    pub sleep_seconds: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Settled {
    pub label: String,
    pub evidence: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Evidence {
    pub note: String,
}

pub const EVIDENCE: Signal<Evidence, Infallible> = Signal::new("evidence", 4);

pub fn gate_name(stage: &str, label: &str) -> String {
    format!("{stage}:{label}")
}

fn stopped(attempt: &Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

fn stopped_blocking(attempt: &blocking::Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

macro_rules! gated_claim_task {
    ($struct:ident, $name:literal, $stage:literal, $execution:expr, $cooperative:expr) => {
        pub struct $struct;

        impl Task for $struct {
            const NAME: &'static str = $name;
            type Input = Label;
            type Output = Done;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, GATED_BODY_TIMEOUT)
            }

            async fn run(
                attempt: Attempt,
                value: Label,
            ) -> Result<Done, AttemptStop<NoError>> {
                let stage = $stage;
                start_only(stage, &value.label, &attempt).await;
                let gate = gate_name(stage, &value.label);
                match ledger::wait_gate_or_stop(&gate, || $cooperative && stopped(&attempt)).await {
                    Ok(StoppableGateAnswer::Open) => {}
                    Ok(StoppableGateAnswer::Stopped(_)) => {
                        return Ok(Done {
                            stage: stage.to_owned(),
                            label: value.label,
                        })
                    }
                    Ok(StoppableGateAnswer::TimedOut(closed)) => {
                        panic!(
                            "{stage} {}: the gate {} was never opened",
                            value.label, closed.gate
                        )
                    }
                    Err(error) => panic!("{stage} {}: the gate: {error}", value.label),
                }
                apply(stage, &value.label, &attempt).await;
                Ok(Done {
                    stage: stage.to_owned(),
                    label: value.label,
                })
            }
        }
    };
}

macro_rules! async_program {
    ($module:ident, $execution:expr, $cooperative:expr) => {
        pub mod $module {
            use super::*;

            gated_claim_task!(Assess, "ctl05_assess", "assess", $execution, $cooperative);
            gated_claim_task!(
                VerifyStep,
                "ctl05_verify_step",
                "verify",
                $execution,
                $cooperative
            );
            gated_claim_task!(Settle, "ctl05_settle", "settle", $execution, $cooperative);

            pub struct Verify;

            #[horsies::workflow]
            impl DurableFunction for Verify {
                const NAME: &'static str = "ctl05_verify";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, RunDeadline::NoDeadline)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Label,
                ) -> Result<Done, RunStop<NoError>> {
                    match ctx.run_step(VerifyStep::call(value)).await {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct Claim;

            #[horsies::workflow]
            impl DurableFunction for Claim {
                const NAME: &'static str = "ctl05_claim";
                const VERSION: u16 = 1;
                type Input = ClaimIn;
                type Output = Settled;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, RunDeadline::NoDeadline)
                        .signal(EVIDENCE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: ClaimIn,
                ) -> Result<Settled, RunStop<NoError>> {
                    let label = Label {
                        label: value.label.clone(),
                    };
                    let assessing = ctx.start_step(Assess::call(label.clone())).await;
                    let verifying = ctx
                        .start_child(Verify::call(label.clone()), ChildAtParentEnd::Cancel)
                        .await;
                    ctx.sleep(Duration::from_secs(value.sleep_seconds)).await;
                    let note = match ctx
                        .wait_first(
                            (EVIDENCE.arrival_matching(&value.label),),
                            EVIDENCE_WINDOW,
                        )
                        .await
                    {
                        FirstOf1::First(received) => received.payload.note,
                        FirstOf1::TimeReached(_) => {
                            panic!("{}: no Evidence within the bound", value.label)
                        }
                    };
                    let (assess_out, verify_out) = ctx.wait_all((assessing, verifying)).await;
                    match assess_out {
                        Ok(_) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    match verify_out {
                        Ok(_) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    match ctx.run_step(Settle::call(label)).await {
                        Ok(_) => Ok(Settled {
                            label: value.label,
                            evidence: note,
                        }),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Assess>()
                    .task::<VerifyStep>()
                    .task::<Settle>()
                    .durable_function::<Verify>()
                    .durable_function::<Claim>()
            }

            pub fn claim_call(input: ClaimIn) -> DurableFunctionCall<ClaimIn, Settled, NoError> {
                Claim::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated, true);
async_program!(shared_async, Execution::Shared, true);
async_program!(shared_async_stubborn, Execution::Shared, false);

pub mod shared_thread {
    use super::*;

    macro_rules! gated_blocking_claim_task {
        ($struct:ident, $name:literal, $stage:literal) => {
            pub struct $struct;

            impl BlockingTask for $struct {
                const NAME: &'static str = $name;
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> BlockingTaskSpec<Self> {
                    BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
                }

                fn run(
                    attempt: blocking::Attempt,
                    value: Label,
                ) -> Result<Done, AttemptStop<NoError>> {
                    let stage = $stage;
                    start_only_blocking(stage, &value.label, &attempt);
                    let gate = gate_name(stage, &value.label);
                    match ledger::wait_gate_or_stop_blocking(&gate, || stopped_blocking(&attempt)) {
                        Ok(StoppableGateAnswer::Open) => {}
                        Ok(StoppableGateAnswer::Stopped(_)) => {
                            return Ok(Done {
                                stage: stage.to_owned(),
                                label: value.label,
                            })
                        }
                        Ok(StoppableGateAnswer::TimedOut(closed)) => {
                            panic!(
                                "{stage} {}: the gate {} was never opened",
                                value.label, closed.gate
                            )
                        }
                        Err(error) => panic!("{stage} {}: the gate: {error}", value.label),
                    }
                    apply_blocking(stage, &value.label, &attempt);
                    Ok(Done {
                        stage: stage.to_owned(),
                        label: value.label,
                    })
                }
            }
        };
    }

    gated_blocking_claim_task!(Assess, "ctl05_assess", "assess");
    gated_blocking_claim_task!(VerifyStep, "ctl05_verify_step", "verify");
    gated_blocking_claim_task!(Settle, "ctl05_settle", "settle");

    pub struct Verify;

    #[horsies::workflow]
    impl BlockingDurableFunction for Verify {
        const NAME: &'static str = "ctl05_verify";
        const VERSION: u16 = 1;
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: Label,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx.run_step(VerifyStep::call(value)) {
                Ok(done) => Ok(done),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Claim;

    #[horsies::workflow]
    impl BlockingDurableFunction for Claim {
        const NAME: &'static str = "ctl05_claim";
        const VERSION: u16 = 1;
        type Input = ClaimIn;
        type Output = Settled;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
                .signal(EVIDENCE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: ClaimIn,
        ) -> Result<Settled, RunStop<NoError>> {
            let label = Label {
                label: value.label.clone(),
            };
            let assessing = ctx.start_step(Assess::call(label.clone()));
            let verifying =
                ctx.start_child(Verify::call(label.clone()), ChildAtParentEnd::Cancel);
            ctx.sleep(Duration::from_secs(value.sleep_seconds));
            let note = match ctx.wait_first(
                (EVIDENCE.arrival_matching(&value.label),),
                EVIDENCE_WINDOW,
            ) {
                FirstOf1::First(received) => received.payload.note,
                FirstOf1::TimeReached(_) => {
                    panic!("{}: no Evidence within the bound", value.label)
                }
            };
            let (assess_out, verify_out) = ctx.wait_all((assessing, verifying));
            match assess_out {
                Ok(_) => {}
                Err(failure) => return Err(failure.into()),
            }
            match verify_out {
                Ok(_) => {}
                Err(failure) => return Err(failure.into()),
            }
            match ctx.run_step(Settle::call(label)) {
                Ok(_) => Ok(Settled {
                    label: value.label,
                    evidence: note,
                }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<Assess>()
            .blocking_task::<VerifyStep>()
            .blocking_task::<Settle>()
            .blocking_durable_function::<Verify>()
            .blocking_durable_function::<Claim>()
    }

    pub fn claim_call(input: ClaimIn) -> DurableFunctionCall<ClaimIn, Settled, NoError> {
        Claim::call(input)
    }
}

pub fn definitions(mode: Mode, cooperative: bool) -> Definitions {
    match (mode, cooperative) {
        (Mode::Isolated, true) => isolated::definitions(),
        (Mode::SharedAsync, true) => shared_async::definitions(),
        (Mode::SharedAsync, false) => shared_async_stubborn::definitions(),
        (Mode::SharedThread, true) => shared_thread::definitions(),
        (Mode::Isolated, false) | (Mode::SharedThread, false) => {
            panic!("CTL-05 has no stubborn program on this seat mode")
        }
    }
}

pub fn worker(mode: Mode, cooperative: bool) -> Worker {
    let name = match cooperative {
        true => format!("ctl05-{}", mode.name()),
        false => format!("ctl05-{}-stubborn", mode.name()),
    };
    mixed_worker(&name, ISOLATED_PROCESSES)
}

pub fn claim_call(
    mode: Mode,
    cooperative: bool,
    input: ClaimIn,
    deadline: Option<Duration>,
) -> DurableFunctionCall<ClaimIn, Settled, NoError> {
    let call = match (mode, cooperative) {
        (Mode::Isolated, true) => isolated::claim_call(input),
        (Mode::SharedAsync, true) => shared_async::claim_call(input),
        (Mode::SharedAsync, false) => shared_async_stubborn::claim_call(input),
        (Mode::SharedThread, true) => shared_thread::claim_call(input),
        (Mode::Isolated, false) | (Mode::SharedThread, false) => {
            panic!("CTL-05 has no stubborn program on this seat mode")
        }
    };
    match deadline {
        Some(after) => call.deadline(RunDeadline::After(after)),
        None => call,
    }
}

pub type ClaimRef = DurableRunRef<ClaimIn, Settled, NoError>;
pub type VerifyRef = DurableRunRef<Label, Done, NoError>;
pub type TaskRef = TaskRunRef<Label, Done, NoError>;

pub fn claim_ref(id: horsies::WorkflowRunId) -> ClaimRef {
    isolated::Claim::ref_of(id)
}

pub fn verify_ref(id: horsies::WorkflowRunId) -> VerifyRef {
    isolated::Verify::ref_of(id)
}

pub fn assess_definition() -> horsies::DefinitionRef<TaskRef> {
    isolated::Assess::definition()
}

pub fn verify_step_definition() -> horsies::DefinitionRef<TaskRef> {
    isolated::VerifyStep::definition()
}

pub fn verify_definition() -> horsies::DefinitionRef<VerifyRef> {
    isolated::Verify::definition()
}
