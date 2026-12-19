//! Scenarios CTL-02 and CTL-03: batch payouts, a durable function with every kind of child.

use std::time::Duration;

use horsies::blocking;
use horsies::{
    AllOf, Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec,
    BlockingTask, BlockingTaskSpec, ChildAtParentEnd, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder,
    GraphEnd, GraphRunRef, GraphSpec, NoError, RunDeadline, RunStop,
    StopRequestAnswer, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, StoppableGateAnswer};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, apply_blocking, mixed_worker,
    start_only, start_only_blocking,
};
use crate::selection::Mode;

pub const ISOLATED_PROCESSES: u32 = 10;
pub const ROLES: [&str; 3] = ["cancel", "keep", "waited"];
pub const CHILD_CANCEL_STEP: u32 = 1;
pub const CHILD_KEEP_STEP: u32 = 2;
pub const CHILD_WAITED_STEP: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChildForm {
    Durable,
    Graph,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanIn {
    pub label: String,
    pub child_form: ChildForm,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Paid {
    pub label: String,
}

pub fn child_label(parent: &str, role: &str) -> String {
    format!("{parent}:{role}")
}

pub fn gate_name(stage: &str, label: &str) -> String {
    format!("{stage}:{label}")
}

pub fn child_step(role: &str) -> u32 {
    match role {
        "cancel" => CHILD_CANCEL_STEP,
        "keep" => CHILD_KEEP_STEP,
        "waited" => CHILD_WAITED_STEP,
        other => panic!("no child role {other}"),
    }
}

fn stopped(attempt: &Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

fn stopped_blocking(attempt: &blocking::Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct Payout;

            impl Task for Payout {
                const NAME: &'static str = "ctl02_payout";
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
                    start_only("payout", &value.label, &attempt).await;
                    let gate = gate_name("payout", &value.label);
                    match ledger::wait_gate_or_stop(&gate, || stopped(&attempt)).await {
                        Ok(StoppableGateAnswer::Open) => {}
                        Ok(StoppableGateAnswer::Stopped(_)) => {
                            return Ok(Done {
                                stage: "payout".to_owned(),
                                label: value.label,
                            })
                        }
                        Ok(StoppableGateAnswer::TimedOut(closed)) => {
                            panic!(
                                "payout {}: the gate {} was never opened",
                                value.label, closed.gate
                            )
                        }
                        Err(error) => panic!("payout {}: the gate: {error}", value.label),
                    }
                    apply("payout", &value.label, &attempt).await;
                    Ok(Done {
                        stage: "payout".to_owned(),
                        label: value.label,
                    })
                }
            }

            async_effect_task!(
                Close,
                name = "ctl02_close",
                input = Label,
                output = Done,
                body = "close",
                key = |input: &Label| input.label.clone(),
                result = |input: Label| Done {
                    stage: "close".to_owned(),
                    label: input.label,
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct ChildGraph;

            #[horsies::workflow]
            impl Graph for ChildGraph {
                const NAME: &'static str = "ctl02_child_graph";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Label {
                            label: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<Done> {
                    let paid = g.task("payout", Payout::call(value.clone()));
                    let closed = g.task_after(
                        "close",
                        Close::call(value),
                        AllOf::new().completed(&paid),
                    );
                    g.end(&closed, AllOf::new().completed(&closed))
                }
            }

            pub struct ChildDurable;

            #[horsies::workflow]
            impl DurableFunction for ChildDurable {
                const NAME: &'static str = "ctl02_child_durable";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Label,
                ) -> Result<Done, RunStop<NoError>> {
                    match ctx.run_step(Payout::call(value.clone())).await {
                        Ok(_) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    match ctx.run_step(Close::call(value)).await {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct Batch;

            #[horsies::workflow]
            impl DurableFunction for Batch {
                const NAME: &'static str = "ctl02_batch";
                const VERSION: u16 = 1;
                type Input = PlanIn;
                type Output = Paid;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: PlanIn,
                ) -> Result<Paid, RunStop<NoError>> {
                    let cancel_input = Label {
                        label: child_label(&value.label, "cancel"),
                    };
                    let keep_input = Label {
                        label: child_label(&value.label, "keep"),
                    };
                    let waited_input = Label {
                        label: child_label(&value.label, "waited"),
                    };
                    match value.child_form {
                        ChildForm::Durable => {
                            let started_cancel = ctx
                                .start_child(
                                    ChildDurable::call(cancel_input),
                                    ChildAtParentEnd::Cancel,
                                )
                                .await;
                            let started_keep = ctx
                                .start_child(
                                    ChildDurable::call(keep_input),
                                    ChildAtParentEnd::KeepRunning,
                                )
                                .await;
                            match ctx.run_child(ChildDurable::call(waited_input)).await {
                                Ok(_) => {}
                                Err(failure) => return Err(failure.into()),
                            }
                            let (cancel_out, keep_out) =
                                ctx.wait_all((started_cancel, started_keep)).await;
                            for outcome in [cancel_out, keep_out] {
                                match outcome {
                                    Ok(_) => {}
                                    Err(failure) => return Err(failure.into()),
                                }
                            }
                        }
                        ChildForm::Graph => {
                            let started_cancel = ctx
                                .start_child(
                                    ChildGraph::call(cancel_input),
                                    ChildAtParentEnd::Cancel,
                                )
                                .await;
                            let started_keep = ctx
                                .start_child(
                                    ChildGraph::call(keep_input),
                                    ChildAtParentEnd::KeepRunning,
                                )
                                .await;
                            match ctx.run_child(ChildGraph::call(waited_input)).await {
                                Ok(_) => {}
                                Err(failure) => return Err(failure.into()),
                            }
                            let (cancel_out, keep_out) =
                                ctx.wait_all((started_cancel, started_keep)).await;
                            for outcome in [cancel_out, keep_out] {
                                match outcome {
                                    Ok(_) => {}
                                    Err(failure) => return Err(failure.into()),
                                }
                            }
                        }
                    }
                    Ok(Paid {
                        label: value.label,
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Payout>()
                    .task::<Close>()
                    .durable_function::<Batch>()
                    .durable_function::<ChildDurable>()
                    .graph::<ChildGraph>()
            }

            pub fn batch_call(input: PlanIn) -> DurableFunctionCall<PlanIn, Paid, NoError> {
                Batch::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub mod shared_thread {
    use super::*;

    pub struct Payout;

    impl BlockingTask for Payout {
        const NAME: &'static str = "ctl02_payout";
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
            start_only_blocking("payout", &value.label, &attempt);
            let gate = gate_name("payout", &value.label);
            match ledger::wait_gate_or_stop_blocking(&gate, || stopped_blocking(&attempt)) {
                Ok(StoppableGateAnswer::Open) => {}
                Ok(StoppableGateAnswer::Stopped(_)) => {
                    return Ok(Done {
                        stage: "payout".to_owned(),
                        label: value.label,
                    })
                }
                Ok(StoppableGateAnswer::TimedOut(closed)) => {
                    panic!(
                        "payout {}: the gate {} was never opened",
                        value.label, closed.gate
                    )
                }
                Err(error) => panic!("payout {}: the gate: {error}", value.label),
            }
            apply_blocking("payout", &value.label, &attempt);
            Ok(Done {
                stage: "payout".to_owned(),
                label: value.label,
            })
        }
    }

    blocking_effect_task!(
        Close,
        name = "ctl02_close",
        input = Label,
        output = Done,
        body = "close",
        key = |input: &Label| input.label.clone(),
        result = |input: Label| Done {
            stage: "close".to_owned(),
            label: input.label,
        },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    pub struct ChildGraph;

    #[horsies::workflow]
    impl Graph for ChildGraph {
        const NAME: &'static str = "ctl02_child_graph";
        const VERSION: u16 = 1;
        type Input = Label;
        type Output = Done;

        fn spec() -> GraphSpec<Self> {
            GraphSpec::new(
                Execution::Shared,
                WORKFLOW_DEADLINE,
                Label {
                    label: "check".to_owned(),
                },
            )
        }

        fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<Done> {
            let paid = g.task("payout", Payout::call(value.clone()));
            let closed = g.task_after("close", Close::call(value), AllOf::new().completed(&paid));
            g.end(&closed, AllOf::new().completed(&closed))
        }
    }

    pub struct ChildDurable;

    #[horsies::workflow]
    impl BlockingDurableFunction for ChildDurable {
        const NAME: &'static str = "ctl02_child_durable";
        const VERSION: u16 = 1;
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: Label,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx.run_step(Payout::call(value.clone())) {
                Ok(_) => {}
                Err(failure) => return Err(failure.into()),
            }
            match ctx.run_step(Close::call(value)) {
                Ok(done) => Ok(done),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Batch;

    #[horsies::workflow]
    impl BlockingDurableFunction for Batch {
        const NAME: &'static str = "ctl02_batch";
        const VERSION: u16 = 1;
        type Input = PlanIn;
        type Output = Paid;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: PlanIn,
        ) -> Result<Paid, RunStop<NoError>> {
            let cancel_input = Label {
                label: child_label(&value.label, "cancel"),
            };
            let keep_input = Label {
                label: child_label(&value.label, "keep"),
            };
            let waited_input = Label {
                label: child_label(&value.label, "waited"),
            };
            match value.child_form {
                ChildForm::Durable => {
                    let started_cancel = ctx.start_child(
                        ChildDurable::call(cancel_input),
                        ChildAtParentEnd::Cancel,
                    );
                    let started_keep = ctx.start_child(
                        ChildDurable::call(keep_input),
                        ChildAtParentEnd::KeepRunning,
                    );
                    match ctx.run_child(ChildDurable::call(waited_input)) {
                        Ok(_) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    let (cancel_out, keep_out) = ctx.wait_all((started_cancel, started_keep));
                    for outcome in [cancel_out, keep_out] {
                        match outcome {
                            Ok(_) => {}
                            Err(failure) => return Err(failure.into()),
                        }
                    }
                }
                ChildForm::Graph => {
                    let started_cancel = ctx.start_child(
                        ChildGraph::call(cancel_input),
                        ChildAtParentEnd::Cancel,
                    );
                    let started_keep = ctx.start_child(
                        ChildGraph::call(keep_input),
                        ChildAtParentEnd::KeepRunning,
                    );
                    match ctx.run_child(ChildGraph::call(waited_input)) {
                        Ok(_) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    let (cancel_out, keep_out) = ctx.wait_all((started_cancel, started_keep));
                    for outcome in [cancel_out, keep_out] {
                        match outcome {
                            Ok(_) => {}
                            Err(failure) => return Err(failure.into()),
                        }
                    }
                }
            }
            Ok(Paid {
                label: value.label,
            })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<Payout>()
            .blocking_task::<Close>()
            .blocking_durable_function::<Batch>()
            .blocking_durable_function::<ChildDurable>()
            .graph::<ChildGraph>()
    }

    pub fn batch_call(input: PlanIn) -> DurableFunctionCall<PlanIn, Paid, NoError> {
        Batch::call(input)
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
    mixed_worker(&format!("ctl02-{}", mode.name()), ISOLATED_PROCESSES)
}

pub fn batch_call(
    mode: Mode,
    input: PlanIn,
    deadline: Option<Duration>,
) -> DurableFunctionCall<PlanIn, Paid, NoError> {
    let call = match mode {
        Mode::Isolated => isolated::batch_call(input),
        Mode::SharedAsync => shared_async::batch_call(input),
        Mode::SharedThread => shared_thread::batch_call(input),
    };
    match deadline {
        Some(after) => call.deadline(RunDeadline::After(after)),
        None => call,
    }
}

pub type BatchRef = DurableRunRef<PlanIn, Paid, NoError>;
pub type ChildDurableRef = DurableRunRef<Label, Done, NoError>;
pub type ChildGraphRef = GraphRunRef<Label, Done>;
pub type PayoutTaskRef = TaskRunRef<Label, Done, NoError>;

pub fn batch_ref(id: horsies::WorkflowRunId) -> BatchRef {
    isolated::Batch::ref_of(id)
}

pub fn child_durable_ref(id: horsies::WorkflowRunId) -> ChildDurableRef {
    isolated::ChildDurable::ref_of(id)
}

pub fn child_graph_ref(id: horsies::WorkflowRunId) -> ChildGraphRef {
    isolated::ChildGraph::ref_of(id)
}

pub fn payout_definition() -> horsies::DefinitionRef<PayoutTaskRef> {
    isolated::Payout::definition()
}

pub fn child_durable_definition() -> horsies::DefinitionRef<ChildDurableRef> {
    isolated::ChildDurable::definition()
}

pub fn child_graph_definition() -> horsies::DefinitionRef<ChildGraphRef> {
    isolated::ChildGraph::definition()
}
