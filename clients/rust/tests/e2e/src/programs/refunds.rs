//! Scenario CTL-07: the refund desk, reruns of a task, a graph and a durable function.

use perennial::{
    AllOf, Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, NoError, PerennialError, RunStop, StopRequestAnswer, Task, TaskCall,
    TaskRunRef, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, StoppableGateAnswer};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, mixed_worker, start_only,
};
use crate::selection::Mode;

pub const FAILING_STARTS: usize = 2;
pub const ISOLATED_PROCESSES: u32 = 2;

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
pub struct Refunded {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum RefundDeclined {
    #[perennial(code = "REFUND_DECLINED")]
    RefundDeclined { label: String },
}

pub fn gate_name(stage: &str, label: &str) -> String {
    format!("{stage}:{label}")
}

fn stopped(attempt: &Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

async fn starts_before(body: &str, label: &str) -> usize {
    let url = std::env::var(ledger::DATABASE_URL_VARIABLE).unwrap_or_else(|_| {
        panic!(
            "{} is not set in this process",
            ledger::DATABASE_URL_VARIABLE
        )
    });
    ledger::body_starts(&url, Some(body))
        .await
        .unwrap_or_else(|error| panic!("read the body starts of {body}: {error}"))
        .iter()
        .filter(|start| start.key == label)
        .count()
}

pub mod shared_async {
    use super::*;

    pub struct RefundTask;

    #[perennial::task]
    impl Task for RefundTask {
        const NAME: &'static str = "ctl07_refund_task";
        type Input = Label;
        type Output = Refunded;
        type Error = RefundDeclined;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        async fn run(
            attempt: Attempt,
            value: Label,
        ) -> Result<Refunded, AttemptStop<RefundDeclined>> {
            let before = starts_before("refund", &value.label).await;
            start_only("refund", &value.label, &attempt).await;
            let key = format!(
                "{}:{}:{:?}|{:?}",
                value.label,
                before,
                attempt.origin(),
                attempt.root_origin()
            );
            apply("origin", &key, &attempt).await;
            if before < FAILING_STARTS {
                return Err(RefundDeclined::RefundDeclined { label: value.label }.into());
            }
            apply("refund", &value.label, &attempt).await;
            Ok(Refunded { label: value.label })
        }
    }

    pub struct RefundNode;

    #[perennial::task]
    impl Task for RefundNode {
        const NAME: &'static str = "ctl07_refund_node";
        type Input = Label;
        type Output = Refunded;
        type Error = RefundDeclined;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        async fn run(
            attempt: Attempt,
            value: Label,
        ) -> Result<Refunded, AttemptStop<RefundDeclined>> {
            let before = starts_before("pay", &value.label).await;
            start_only("pay", &value.label, &attempt).await;
            let key = format!(
                "{}:{}:{:?}|{:?}",
                value.label,
                before,
                attempt.origin(),
                attempt.root_origin()
            );
            apply("origin", &key, &attempt).await;
            if before < FAILING_STARTS {
                return Err(RefundDeclined::RefundDeclined { label: value.label }.into());
            }
            apply("refund", &value.label, &attempt).await;
            Ok(Refunded { label: value.label })
        }
    }

    pub struct FlowStep;

    #[perennial::task]
    impl Task for FlowStep {
        const NAME: &'static str = "ctl07_flow_step";
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
        }

        async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
            start_only("flow", &value.label, &attempt).await;
            let gate = gate_name("flow", &value.label);
            match ledger::wait_gate_or_stop(&gate, || stopped(&attempt)).await {
                Ok(StoppableGateAnswer::Open) => {}
                Ok(StoppableGateAnswer::Stopped(_)) => {
                    return Ok(Done {
                        stage: "flow".to_owned(),
                        label: value.label,
                    });
                }
                Ok(StoppableGateAnswer::TimedOut(closed)) => {
                    panic!(
                        "flow {}: the gate {} was never opened",
                        value.label, closed.gate
                    )
                }
                Err(error) => panic!("flow {}: the gate: {error}", value.label),
            }
            apply("flow", &value.label, &attempt).await;
            Ok(Done {
                stage: "flow".to_owned(),
                label: value.label,
            })
        }
    }

    pub struct RefundBatch;

    #[perennial::workflow]
    impl Graph for RefundBatch {
        const NAME: &'static str = "ctl07_refund_batch";
        const VERSION: u16 = 1;
        type Input = Label;
        type Output = Refunded;

        fn spec() -> GraphSpec<Self> {
            GraphSpec::new(
                Execution::Shared,
                WORKFLOW_DEADLINE,
                Label {
                    label: "check".to_owned(),
                },
            )
        }

        fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<Refunded> {
            let pay = g.task("pay", RefundNode::node_call(value));
            g.end(&pay, AllOf::new().completed(&pay))
        }
    }

    pub struct RefundFlow;

    #[perennial::workflow]
    impl DurableFunction for RefundFlow {
        const NAME: &'static str = "ctl07_refund_flow";
        const VERSION: u16 = 1;
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
            match ctx.run_step(FlowStep::step_call(value)).await {
                Ok(done) => Ok(done),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .task::<RefundTask>()
            .task::<RefundNode>()
            .task::<FlowStep>()
            .durable_function::<RefundFlow>()
            .graph::<RefundBatch>()
    }

    pub fn refund_task_call(input: Label) -> TaskCall<Label, Refunded, RefundDeclined> {
        RefundTask::call(input)
    }

    pub fn refund_batch_call(input: Label) -> GraphCall<Label, Refunded> {
        RefundBatch::call(input)
    }

    pub fn refund_flow_call(input: Label) -> DurableFunctionCall<Label, Done, NoError> {
        RefundFlow::call(input)
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => shared_async::definitions(),
        Mode::Isolated | Mode::SharedThread => panic!("CTL-07 runs on shared_async seats"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync => mixed_worker("ctl07", ISOLATED_PROCESSES),
        Mode::Isolated | Mode::SharedThread => panic!("CTL-07 runs on shared_async seats"),
    }
}

pub fn refund_task_call(mode: Mode, input: Label) -> TaskCall<Label, Refunded, RefundDeclined> {
    match mode {
        Mode::SharedAsync => shared_async::refund_task_call(input),
        Mode::Isolated | Mode::SharedThread => panic!("CTL-07 runs on shared_async seats"),
    }
}

pub fn refund_batch_call(mode: Mode, input: Label) -> GraphCall<Label, Refunded> {
    match mode {
        Mode::SharedAsync => shared_async::refund_batch_call(input),
        Mode::Isolated | Mode::SharedThread => panic!("CTL-07 runs on shared_async seats"),
    }
}

pub fn refund_flow_call(mode: Mode, input: Label) -> DurableFunctionCall<Label, Done, NoError> {
    match mode {
        Mode::SharedAsync => shared_async::refund_flow_call(input),
        Mode::Isolated | Mode::SharedThread => panic!("CTL-07 runs on shared_async seats"),
    }
}

pub type RefundTaskRef = TaskRunRef<Label, Refunded, RefundDeclined>;
pub type RefundBatchRef = GraphRunRef<Label, Refunded>;
pub type RefundFlowRef = DurableRunRef<Label, Done, NoError>;

pub fn refund_task_ref(id: perennial::TaskRunId) -> RefundTaskRef {
    shared_async::RefundTask::ref_of(id)
}

pub fn refund_batch_ref(id: perennial::WorkflowRunId) -> RefundBatchRef {
    shared_async::RefundBatch::ref_of(id)
}

pub fn refund_flow_ref(id: perennial::WorkflowRunId) -> RefundFlowRef {
    shared_async::RefundFlow::ref_of(id)
}
