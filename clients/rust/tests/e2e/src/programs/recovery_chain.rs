//! Scenario FLT-01: the recovery chain.
//!
//! Graph `recovery_chain`: A -> B -> {C, D} -> E -> F.
//! - A and B apply an effect and return.
//! - C and D are slow: they stand at the gates `slow:C` and `slow:D` (no retry: a lost attempt ends the node).
//! - E waits for AllOf(C.ended(), D.ended()) and reads both outcomes; E and F run on the queue `flt01_recovery`
//!   (`Cap::AtMost(1)`).
//! - The end: output F, completes_when AllOf(F, C.ended(), D.ended()): the end join tolerates the lost nodes.

use perennial::{
    AllOf, Attempt, AttemptStop, Cap, Definitions, Execution, Graph, GraphBuilder, GraphCall,
    GraphEnd, GraphRunRef, GraphSpec, NoError, NodeOutcome, NodeOutcomeValue, NodeValue, Queue,
    Reason, Task, TaskRunRef, TaskSpec, Worker, sets::NodeEndReason,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, effect_core, start_only,
};
use crate::selection::Mode;

pub const ISOLATED_PROCESSES: u32 = 4;
pub const SEATS_PER_SHARED_PROCESS: u32 = 6;
pub const RECOVERY_QUEUE_NAME: &str = "flt01_recovery";
pub const RECOVERY_QUEUE: Queue = Queue::new(RECOVERY_QUEUE_NAME, 5).cap(Cap::AtMost(1));
pub const SLOW_STAGE: &str = "slow";

pub fn slow_gate(label: &str) -> String {
    format!("{SLOW_STAGE}:{label}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainIn {
    pub chain_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepOut {
    pub chain_id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepIn {
    pub chain_id: String,
    pub after: NodeValue<StepOut>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub stage: String,
    pub label: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AfterIn {
    pub chain_id: String,
    pub c: NodeOutcomeValue<Done, NoError, NodeEndReason>,
    pub d: NodeOutcomeValue<Done, NoError, NodeEndReason>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AfterOut {
    pub chain_id: String,
    pub c_code: String,
    pub d_code: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinalIn {
    pub chain_id: String,
    pub after: NodeValue<AfterOut>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Finished {
    pub chain_id: String,
    pub seen: AfterOut,
}

fn outcome_code(outcome: NodeOutcome<Done, NoError, NodeEndReason>) -> String {
    match outcome {
        NodeOutcome::Completed(_) => "Completed".to_owned(),
        NodeOutcome::Failed(never) => match never {},
        NodeOutcome::NotCompleted(not_completed) => match not_completed.reason {
            NodeEndReason::BuiltInFailure(_) => not_completed.reason.code().text().to_owned(),
            other => format!("{other:?}"),
        },
        NodeOutcome::NodeNotEnded(_) => "NOT_ENDED".to_owned(),
    }
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            async_effect_task!(
                First,
                name = "flt01_first",
                input = ChainIn,
                output = StepOut,
                body = "A",
                key = |input: &ChainIn| input.chain_id.clone(),
                result = |input: ChainIn| StepOut {
                    chain_id: input.chain_id,
                    name: "A".to_owned()
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );
            async_effect_task!(
                Second,
                name = "flt01_second",
                input = StepIn,
                output = StepOut,
                body = "B",
                key = |input: &StepIn| input.chain_id.clone(),
                result = |input: StepIn| StepOut {
                    chain_id: input.chain_id,
                    name: "B".to_owned()
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct Slow;

            #[perennial::task]
            impl Task for Slow {
                const NAME: &'static str = "flt01_slow";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(attempt: Attempt, input: Label) -> Result<Done, AttemptStop<NoError>> {
                    let gate = slow_gate(&input.label);
                    effect_core(SLOW_STAGE, &input.label, &attempt, Some(&gate)).await;
                    Ok(Done {
                        stage: SLOW_STAGE.to_owned(),
                        label: input.label,
                    })
                }
            }

            pub struct AfterTask;

            #[perennial::task]
            impl Task for AfterTask {
                const NAME: &'static str = "flt01_after";
                type Input = AfterIn;
                type Output = AfterOut;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT).queue(RECOVERY_QUEUE)
                }

                async fn run(
                    attempt: Attempt,
                    input: AfterIn,
                ) -> Result<AfterOut, AttemptStop<NoError>> {
                    start_only("E", &input.chain_id, &attempt).await;
                    crate::programs::common::apply("E", &input.chain_id, &attempt).await;
                    Ok(AfterOut {
                        chain_id: input.chain_id,
                        c_code: outcome_code(input.c.into_inner()),
                        d_code: outcome_code(input.d.into_inner()),
                    })
                }
            }

            pub struct Finish;

            #[perennial::task]
            impl Task for Finish {
                const NAME: &'static str = "flt01_finish";
                type Input = FinalIn;
                type Output = Finished;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT).queue(RECOVERY_QUEUE)
                }

                async fn run(
                    attempt: Attempt,
                    input: FinalIn,
                ) -> Result<Finished, AttemptStop<NoError>> {
                    start_only("F", &input.chain_id, &attempt).await;
                    crate::programs::common::apply("F", &input.chain_id, &attempt).await;
                    Ok(Finished {
                        chain_id: input.chain_id,
                        seen: input.after.into_inner(),
                    })
                }
            }

            pub struct RecoveryChain;

            #[perennial::workflow]
            impl Graph for RecoveryChain {
                const NAME: &'static str = "flt01_recovery_chain";
                const VERSION: u16 = 1;
                type Input = ChainIn;
                type Output = Finished;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        ChainIn {
                            chain_id: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, input: ChainIn) -> GraphEnd<Finished> {
                    let a = g.task("A", First::node_call(input.clone()));
                    let b = g.task_after(
                        "B",
                        Second::node_call(StepIn {
                            chain_id: input.chain_id.clone(),
                            after: a.value(),
                        }),
                        AllOf::new().completed(&a),
                    );
                    let c = g.task_after(
                        "C",
                        Slow::node_call(Label {
                            label: "C".to_owned(),
                        }),
                        AllOf::new().completed(&b),
                    );
                    let d = g.task_after(
                        "D",
                        Slow::node_call(Label {
                            label: "D".to_owned(),
                        }),
                        AllOf::new().completed(&b),
                    );
                    let e = g.task_after(
                        "E",
                        AfterTask::node_call(AfterIn {
                            chain_id: input.chain_id.clone(),
                            c: c.outcome(),
                            d: d.outcome(),
                        }),
                        AllOf::new().ended(&c).ended(&d),
                    );
                    let f = g.task_after(
                        "F",
                        Finish::node_call(FinalIn {
                            chain_id: input.chain_id.clone(),
                            after: e.value(),
                        }),
                        AllOf::new().completed(&e),
                    );
                    g.end(&f, AllOf::new().completed(&f).ended(&c).ended(&d))
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<First>()
                    .task::<Second>()
                    .task::<Slow>()
                    .task::<AfterTask>()
                    .task::<Finish>()
                    .graph::<RecoveryChain>()
            }

            pub fn chain_call(input: ChainIn) -> GraphCall<ChainIn, Finished> {
                RecoveryChain::call(input)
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
        Mode::SharedThread => panic!("FLT-01 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker_seats(
        &format!("flt01-{}", mode.name()),
        ISOLATED_PROCESSES,
        SEATS_PER_SHARED_PROCESS,
    )
}

pub fn chain_call(mode: Mode, input: ChainIn) -> GraphCall<ChainIn, Finished> {
    match mode {
        Mode::Isolated => isolated::chain_call(input),
        Mode::SharedAsync => shared_async::chain_call(input),
        Mode::SharedThread => panic!("FLT-01 runs on async bodies (isolated and shared_async)"),
    }
}

pub type ChainRef = GraphRunRef<ChainIn, Finished>;
pub type FirstTaskRef = TaskRunRef<ChainIn, StepOut, NoError>;
pub type SecondTaskRef = TaskRunRef<StepIn, StepOut, NoError>;
pub type SlowTaskRef = TaskRunRef<Label, Done, NoError>;
pub type AfterTaskRef = TaskRunRef<AfterIn, AfterOut, NoError>;
pub type FinishTaskRef = TaskRunRef<FinalIn, Finished, NoError>;

pub fn chain_ref(id: perennial::WorkflowRunId) -> ChainRef {
    isolated::RecoveryChain::ref_of(id)
}
pub fn first_definition() -> perennial::DefinitionRef<FirstTaskRef> {
    isolated::First::definition()
}
pub fn second_definition() -> perennial::DefinitionRef<SecondTaskRef> {
    isolated::Second::definition()
}
pub fn slow_definition() -> perennial::DefinitionRef<SlowTaskRef> {
    isolated::Slow::definition()
}
pub fn after_definition() -> perennial::DefinitionRef<AfterTaskRef> {
    isolated::AfterTask::definition()
}
pub fn finish_definition() -> perennial::DefinitionRef<FinishTaskRef> {
    isolated::Finish::definition()
}
pub fn first_ref(id: perennial::TaskRunId) -> FirstTaskRef {
    isolated::First::ref_of(id)
}
pub fn second_ref(id: perennial::TaskRunId) -> SecondTaskRef {
    isolated::Second::ref_of(id)
}
pub fn slow_ref(id: perennial::TaskRunId) -> SlowTaskRef {
    isolated::Slow::ref_of(id)
}
pub fn after_ref(id: perennial::TaskRunId) -> AfterTaskRef {
    isolated::AfterTask::ref_of(id)
}
pub fn finish_ref(id: perennial::TaskRunId) -> FinishTaskRef {
    isolated::Finish::ref_of(id)
}
