//! Scenario TXN-01: order intake in the application's own transaction.
//!
//! One order brings four runs, all made in the caller's transaction on the Perennial database: the task `confirm_email`
//! (an unkeyed send, written in the transaction), the durable function `fulfil` (a held start) that waits for a `Paid`
//! signal (a held signal to the run that the same transaction starts) and then runs the step `ship`, the graph
//! `invoice` (a held start, one task node), and the task `send_receipt` (a keyed send, held). Every body applies one
//! effect under the order id.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, BoundedWaitAnswer, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder,
    GraphCall, GraphEnd, GraphRunRef, GraphSpec, MatchKeyRequired, NoError, RunStop, Signal,
    StepError, Task, TaskCall, TaskRunRef, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE, effect_core, mixed_worker};
use crate::selection::Mode;

pub const PAID_WINDOW: Duration = Duration::from_secs(5 * 60);
pub const ISOLATED_PROCESSES: u32 = 2;

/// The signal of a payment: two payments may wait in the buffer of one order.
pub const PAID: Signal<Paid, Infallible, MatchKeyRequired> =
    Signal::new("paid", 2).match_key_required();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderRef {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub effect: String,
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Paid {
    pub amount_cents: i64,
}

pub struct ConfirmEmail;
#[perennial::task]
impl Task for ConfirmEmail {
    const NAME: &'static str = "txn01_confirm_email";
    type Input = OrderRef;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: OrderRef) -> Result<Done, AttemptStop<NoError>> {
        effect_core("confirm", &input.order_id, &attempt, None).await;
        Ok(Done {
            effect: "confirm".to_owned(),
            order_id: input.order_id,
        })
    }
}

pub struct SendReceipt;
#[perennial::task]
impl Task for SendReceipt {
    const NAME: &'static str = "txn01_send_receipt";
    type Input = OrderRef;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: OrderRef) -> Result<Done, AttemptStop<NoError>> {
        effect_core("receipt", &input.order_id, &attempt, None).await;
        Ok(Done {
            effect: "receipt".to_owned(),
            order_id: input.order_id,
        })
    }
}

pub struct Ship;
#[perennial::task]
impl Task for Ship {
    const NAME: &'static str = "txn01_ship";
    type Input = OrderRef;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: OrderRef) -> Result<Done, AttemptStop<NoError>> {
        effect_core("fulfil", &input.order_id, &attempt, None).await;
        Ok(Done {
            effect: "fulfil".to_owned(),
            order_id: input.order_id,
        })
    }
}

pub struct InvoiceLine;
#[perennial::task]
impl Task for InvoiceLine {
    const NAME: &'static str = "txn01_invoice_line";
    type Input = OrderRef;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: OrderRef) -> Result<Done, AttemptStop<NoError>> {
        effect_core("invoice", &input.order_id, &attempt, None).await;
        Ok(Done {
            effect: "invoice".to_owned(),
            order_id: input.order_id,
        })
    }
}

pub struct Fulfil;
#[perennial::workflow]
impl DurableFunction for Fulfil {
    const NAME: &'static str = "txn01_fulfil";
    const VERSION: u16 = 1;
    type Input = OrderRef;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(PAID)
    }

    async fn run(ctx: WorkflowContext, input: OrderRef) -> Result<Done, RunStop<NoError>> {
        match ctx
            .wait(PAID.arrival_matching(&input.order_id), PAID_WINDOW)
            .await
        {
            BoundedWaitAnswer::Member(_received) => {}
            BoundedWaitAnswer::TimeReached(_reached) => {
                panic!("{}: no Paid signal within the bound", input.order_id)
            }
        }
        match ctx.run_step(Ship::step_call(input)).await {
            Ok(done) => Ok(done),
            Err(StepError::Failed(never)) => match never {},
            Err(StepError::NotCompleted(failure)) => Err(failure.into()),
        }
    }
}

pub struct Invoice;
#[perennial::workflow]
impl Graph for Invoice {
    const NAME: &'static str = "txn01_invoice";
    const VERSION: u16 = 1;
    type Input = OrderRef;
    type Output = Done;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            WORKFLOW_DEADLINE,
            OrderRef {
                order_id: "check".to_owned(),
            },
        )
    }

    fn build(g: &mut GraphBuilder, input: OrderRef) -> GraphEnd<Done> {
        let line = g.task("invoice_line", InvoiceLine::node_call(input));
        g.end(&line, AllOf::new().completed(&line))
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => Definitions::new()
            .task::<ConfirmEmail>()
            .task::<SendReceipt>()
            .task::<Ship>()
            .task::<InvoiceLine>()
            .durable_function::<Fulfil>()
            .graph::<Invoice>(),
        Mode::Isolated | Mode::SharedThread => {
            panic!("TXN-01 runs on shared async seats")
        }
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync => mixed_worker("txn01", ISOLATED_PROCESSES),
        Mode::Isolated | Mode::SharedThread => {
            panic!("TXN-01 runs on shared async seats")
        }
    }
}

pub fn confirm_email_call(input: OrderRef) -> TaskCall<OrderRef, Done, NoError> {
    ConfirmEmail::call(input)
}

pub fn send_receipt_call(input: OrderRef) -> TaskCall<OrderRef, Done, NoError> {
    SendReceipt::call(input)
}

pub fn ship_call(input: OrderRef) -> TaskCall<OrderRef, Done, NoError> {
    Ship::call(input)
}

pub fn fulfil_call(input: OrderRef) -> DurableFunctionCall<OrderRef, Done, NoError> {
    Fulfil::call(input)
}

pub fn invoice_call(input: OrderRef) -> GraphCall<OrderRef, Done> {
    Invoice::call(input)
}

pub type ConfirmRef = TaskRunRef<OrderRef, Done, NoError>;
pub type ReceiptRef = TaskRunRef<OrderRef, Done, NoError>;
pub type ShipRef = TaskRunRef<OrderRef, Done, NoError>;
pub type InvoiceLineRef = TaskRunRef<OrderRef, Done, NoError>;
pub type FulfilRef = DurableRunRef<OrderRef, Done, NoError>;
pub type InvoiceRef = GraphRunRef<OrderRef, Done>;

pub fn confirm_ref(id: perennial::TaskRunId) -> ConfirmRef {
    ConfirmEmail::ref_of(id)
}

pub fn send_receipt_ref(id: perennial::TaskRunId) -> ReceiptRef {
    SendReceipt::ref_of(id)
}

pub fn ship_ref(id: perennial::TaskRunId) -> ShipRef {
    Ship::ref_of(id)
}

pub fn invoice_line_ref(id: perennial::TaskRunId) -> InvoiceLineRef {
    InvoiceLine::ref_of(id)
}

pub fn fulfil_ref(id: perennial::WorkflowRunId) -> FulfilRef {
    Fulfil::ref_of(id)
}

pub fn invoice_ref(id: perennial::WorkflowRunId) -> InvoiceRef {
    Invoice::ref_of(id)
}
