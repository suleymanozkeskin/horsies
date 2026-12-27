//! Scenario LIM-03: checkout keys.
//!
//! The task `charge`, the graph `fulfil` (one node, the task `fulfil_node`) and the durable function `checkout` (one
//! step, the task `checkout_step`) are sent or started with `Once` keys. Each of the three task bodies records its
//! start and applies one effect keyed `<ref>:<task run id>`, so every run that is made applies one effect of its own.
//! A body with `hold` set waits at the gate `lim03_hold:<ref>` before its effect.

use perennial::{
    AllOf, Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, NoError, RunStop, Task, TaskCall, TaskRunRef, TaskSpec, Worker,
    WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::ledger::{self, GateAnswer};
use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only};
use crate::selection::Mode;

pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderIn {
    pub r#ref: String,
    /// The task body waits at [`hold_gate`] before it applies its effect.
    pub hold: bool,
}

pub fn hold_gate(reference: &str) -> String {
    format!("lim03_hold:{reference}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Charged {
    pub r#ref: String,
}

pub fn effect_key(reference: &str, task_run: &perennial::TaskRunId) -> String {
    format!("{reference}:{task_run}")
}

async fn hold_at_gate(input: &OrderIn) {
    if !input.hold {
        return;
    }
    let gate = hold_gate(&input.r#ref);
    match ledger::wait_gate(&gate).await.expect("the gate read") {
        GateAnswer::Open => {}
        GateAnswer::TimedOut(closed) => panic!("gate {} was never opened", closed.gate),
    }
}

pub struct Charge;
#[perennial::task]
impl Task for Charge {
    const NAME: &'static str = "lim03_charge";
    type Input = OrderIn;
    type Output = Charged;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: OrderIn) -> Result<Charged, AttemptStop<NoError>> {
        let key = effect_key(&input.r#ref, attempt.run_id());
        start_only("charge", &key, &attempt).await;
        hold_at_gate(&input).await;
        apply("charge", &key, &attempt).await;
        Ok(Charged { r#ref: input.r#ref })
    }
}

pub struct FulfilNode;
#[perennial::task]
impl Task for FulfilNode {
    const NAME: &'static str = "lim03_fulfil_node";
    type Input = OrderIn;
    type Output = Charged;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: OrderIn) -> Result<Charged, AttemptStop<NoError>> {
        let key = effect_key(&input.r#ref, attempt.run_id());
        start_only("fulfil", &key, &attempt).await;
        hold_at_gate(&input).await;
        apply("fulfil", &key, &attempt).await;
        Ok(Charged { r#ref: input.r#ref })
    }
}

pub struct CheckoutStep;
#[perennial::task]
impl Task for CheckoutStep {
    const NAME: &'static str = "lim03_checkout_step";
    type Input = OrderIn;
    type Output = Charged;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: OrderIn) -> Result<Charged, AttemptStop<NoError>> {
        let key = effect_key(&input.r#ref, attempt.run_id());
        start_only("checkout", &key, &attempt).await;
        hold_at_gate(&input).await;
        apply("checkout", &key, &attempt).await;
        Ok(Charged { r#ref: input.r#ref })
    }
}

pub struct Fulfil;
#[perennial::workflow]
impl Graph for Fulfil {
    const NAME: &'static str = "lim03_fulfil";
    const VERSION: u16 = 1;
    type Input = OrderIn;
    type Output = Charged;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            WORKFLOW_DEADLINE,
            OrderIn {
                r#ref: "check".to_owned(),
                hold: false,
            },
        )
    }

    fn build(g: &mut GraphBuilder, value: OrderIn) -> GraphEnd<Charged> {
        let pay = g.task("pay", FulfilNode::node_call(value));
        g.end(&pay, AllOf::new().completed(&pay))
    }
}

pub struct Checkout;
#[perennial::workflow]
impl DurableFunction for Checkout {
    const NAME: &'static str = "lim03_checkout";
    const VERSION: u16 = 1;
    type Input = OrderIn;
    type Output = Charged;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, input: OrderIn) -> Result<Charged, RunStop<NoError>> {
        match ctx.run_step(CheckoutStep::step_call(input)).await {
            Ok(done) => Ok(done),
            Err(failure) => Err(failure.into()),
        }
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => Definitions::new()
            .task::<Charge>()
            .task::<FulfilNode>()
            .task::<CheckoutStep>()
            .graph::<Fulfil>()
            .durable_function::<Checkout>(),
        Mode::Isolated | Mode::SharedThread => panic!("LIM-03 runs on shared_async"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync => mixed_worker_seats(
            "lim03-shared-async",
            ISOLATED_PROCESSES,
            SEATS_PER_SHARED_PROCESS,
        ),
        Mode::Isolated | Mode::SharedThread => panic!("LIM-03 runs on shared_async"),
    }
}

pub fn charge_call(input: OrderIn) -> TaskCall<OrderIn, Charged, NoError> {
    Charge::call(input)
}

pub fn fulfil_call(input: OrderIn) -> GraphCall<OrderIn, Charged> {
    Fulfil::call(input)
}

pub fn checkout_call(input: OrderIn) -> DurableFunctionCall<OrderIn, Charged, NoError> {
    Checkout::call(input)
}

pub type ChargeRef = TaskRunRef<OrderIn, Charged, NoError>;
pub type FulfilNodeRef = TaskRunRef<OrderIn, Charged, NoError>;
pub type CheckoutStepRef = TaskRunRef<OrderIn, Charged, NoError>;
pub type FulfilRef = GraphRunRef<OrderIn, Charged>;
pub type CheckoutRef = DurableRunRef<OrderIn, Charged, NoError>;

pub fn charge_ref(id: perennial::TaskRunId) -> ChargeRef {
    Charge::ref_of(id)
}

pub fn fulfil_node_ref(id: perennial::TaskRunId) -> FulfilNodeRef {
    FulfilNode::ref_of(id)
}

pub fn checkout_step_ref(id: perennial::TaskRunId) -> CheckoutStepRef {
    CheckoutStep::ref_of(id)
}

pub fn fulfil_ref(id: perennial::WorkflowRunId) -> FulfilRef {
    Fulfil::ref_of(id)
}

pub fn checkout_ref(id: perennial::WorkflowRunId) -> CheckoutRef {
    Checkout::ref_of(id)
}

pub fn charge_definition() -> perennial::DefinitionRef<ChargeRef> {
    Charge::definition()
}

pub fn fulfil_node_definition() -> perennial::DefinitionRef<FulfilNodeRef> {
    FulfilNode::definition()
}

pub fn checkout_step_definition() -> perennial::DefinitionRef<CheckoutStepRef> {
    CheckoutStep::definition()
}

pub fn fulfil_definition() -> perennial::DefinitionRef<FulfilRef> {
    Fulfil::definition()
}

pub fn checkout_definition() -> perennial::DefinitionRef<CheckoutRef> {
    Checkout::definition()
}
