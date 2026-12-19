//! Scenario CMP-01: batch fulfilment, the shared async plan used by OBS-01 and OBS-03.
//!
//! Graph `fulfil_batch` prices the batch (a retry on the declared error `PRICING_BUSY`), then runs one durable
//! `fulfil_order` per order. Each order reserves stock, packs through a child graph `pack_order` (built from the
//! order's items, one node per item; a damaged item is packed after the sound ones), waits for an `Approved` signal
//! of its order, and ships. A damaged item makes its child graph end `EndJoinNotMet`; the order then fails with the
//! declared error `PackFailed`. The report node reads every order's outcome.
//!
//! Only the shared async seat mode is ported here: OBS-01 and OBS-03 use the uniform shared async plan. The isolated,
//! shared thread and mixed plans of the Python program are not part of this port.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    AllOf, Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, FirstOf1, Graph, GraphBuilder, GraphCall,
    GraphChildEndReason, GraphEnd, GraphRunRef, GraphSpec, HorsiesError, NoError, NodeOutcomeValue,
    NodeValue, Reason, RunStop, Signal, StepError, Task, TaskRunRef, TaskSpec, Worker,
    WorkflowContext, outcomes_of, values_of,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply,
    start_only, wait_at_gate,
};
use crate::selection::Mode;

pub const PACK_GATE: &str = "pack";
pub const APPROVAL_WINDOW: Duration = Duration::from_secs(5 * 60);
pub const UNIT_PRICE_CENTS: u32 = 500;
pub const PACK_FAILED: &str = "PACK_FAILED";
pub const APPROVAL_EXPIRED: &str = "APPROVAL_EXPIRED";
pub const PACK_ATTEMPTS: u32 = 3;
pub const PRICE_ATTEMPTS: u32 = 2;
pub const ISOLATED_PROCESSES: u32 = 4;
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;

pub const APPROVED: Signal<Approved, Infallible> = Signal::new("approved", 4);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Order {
    pub order_id: String,
    pub items: Vec<String>,
    pub damaged_item: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Batch {
    pub batch_id: String,
    pub orders: Vec<Order>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriceIn {
    pub batch_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Prices {
    pub batch_id: String,
    pub unit_cents: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderIn {
    pub order: Order,
    pub prices: NodeValue<Prices>,
}

/// The input of a standalone `fulfil_order` start with concrete prices (no graph node placeholder).
pub fn order_input(order: Order, prices: Prices) -> OrderIn {
    serde_json::from_value(serde_json::json!({ "order": order, "prices": prices }))
        .expect("an OrderIn with concrete prices")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReserveIn {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reservation {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackIn {
    pub order_id: String,
    pub items: Vec<String>,
    pub damaged_item: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackItemIn {
    pub order_id: String,
    pub item: String,
    pub damaged: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackedItem {
    pub order_id: String,
    pub item: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SealIn {
    pub order_id: String,
    pub packed: Vec<NodeValue<PackedItem>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Packed {
    pub order_id: String,
    pub items: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShipIn {
    pub order_id: String,
    pub approver: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shipment {
    pub order_id: String,
    pub approver: String,
}

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
pub enum PricingBusy {
    #[horsies(code = "PRICING_BUSY")]
    Busy { batch_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
pub enum ItemDamaged {
    #[horsies(code = "ITEM_DAMAGED")]
    Damaged { item: String },
}

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
pub enum OrderError {
    #[horsies(code = "PACK_FAILED")]
    PackFailed { order_id: String },
    #[horsies(code = "APPROVAL_EXPIRED")]
    ApprovalExpired { order_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummaryIn {
    pub batch_id: String,
    pub order_ids: Vec<String>,
    pub outcomes: Vec<NodeOutcomeValue<Shipment, OrderError>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchReport {
    pub batch_id: String,
    pub shipped: Vec<String>,
    pub failed: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Approved {
    pub approver: String,
}

/// The report of the outcomes, in order: a Shipment ships; a declared error or a NotCompleted fails with its code.
pub fn report_of(summary: SummaryIn) -> BatchReport {
    let mut shipped = Vec::new();
    let mut failed = Vec::new();
    for (order_id, outcome) in summary.order_ids.into_iter().zip(summary.outcomes) {
        match outcome.into_inner() {
            Ok(_) => shipped.push(order_id),
            Err(StepError::Failed(OrderError::PackFailed { .. })) => {
                failed.push((order_id, PACK_FAILED.to_owned()));
            }
            Err(StepError::Failed(OrderError::ApprovalExpired { .. })) => {
                failed.push((order_id, APPROVAL_EXPIRED.to_owned()));
            }
            Err(StepError::NotCompleted(not_completed)) => {
                failed.push((
                    order_id,
                    Reason::code(&not_completed.reason).text().to_owned(),
                ));
            }
        }
    }
    BatchReport {
        batch_id: summary.batch_id,
        shipped,
        failed,
    }
}

fn price_retry() -> horsies::Retry<PricingBusy> {
    horsies::Retry::fixed(PRICE_ATTEMPTS, RETRY_DELAY).on(PricingBusy::PRICING_BUSY)
}

fn pack_retry() -> horsies::Retry<ItemDamaged> {
    horsies::Retry::fixed(PACK_ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct PriceBatch;

            impl Task for PriceBatch {
                const NAME: &'static str = "cmp01_price_batch";
                type Input = PriceIn;
                type Output = Prices;
                type Error = PricingBusy;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT).retry(price_retry())
                }

                async fn run(
                    attempt: Attempt,
                    input: PriceIn,
                ) -> Result<Prices, AttemptStop<PricingBusy>> {
                    start_only("price", &input.batch_id, &attempt).await;
                    if attempt.number() == 1 {
                        return Err(PricingBusy::Busy {
                            batch_id: input.batch_id.clone(),
                        }
                        .into());
                    }
                    apply("price", &input.batch_id, &attempt).await;
                    Ok(Prices {
                        batch_id: input.batch_id,
                        unit_cents: UNIT_PRICE_CENTS,
                    })
                }
            }

            async_effect_task!(
                ReserveStock,
                name = "cmp01_reserve_stock",
                input = ReserveIn,
                output = Reservation,
                body = "reserve",
                key = |input: &ReserveIn| input.order_id.clone(),
                result = |input: ReserveIn| Reservation {
                    order_id: input.order_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct PackItem;

            impl Task for PackItem {
                const NAME: &'static str = "cmp01_pack_item";
                type Input = PackItemIn;
                type Output = PackedItem;
                type Error = ItemDamaged;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(pack_retry())
                }

                async fn run(
                    attempt: Attempt,
                    input: PackItemIn,
                ) -> Result<PackedItem, AttemptStop<ItemDamaged>> {
                    let key = format!("{}:{}", input.order_id, input.item);
                    start_only("pack", &key, &attempt).await;
                    wait_at_gate("pack", &key, PACK_GATE).await;
                    if input.damaged {
                        return Err(ItemDamaged::Damaged {
                            item: input.item.clone(),
                        }
                        .into());
                    }
                    apply("pack", &key, &attempt).await;
                    Ok(PackedItem {
                        order_id: input.order_id,
                        item: input.item,
                    })
                }
            }

            async_effect_task!(
                SealBox,
                name = "cmp01_seal_box",
                input = SealIn,
                output = Packed,
                body = "seal",
                key = |input: &SealIn| input.order_id.clone(),
                result = |input: SealIn| Packed {
                    order_id: input.order_id,
                    items: input.packed.into_iter().map(|item| item.into_inner().item).collect()
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                ShipOrder,
                name = "cmp01_ship_order",
                input = ShipIn,
                output = Shipment,
                body = "ship",
                key = |input: &ShipIn| input.order_id.clone(),
                result = |input: ShipIn| Shipment {
                    order_id: input.order_id,
                    approver: input.approver
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                Summarize,
                name = "cmp01_summarize",
                input = SummaryIn,
                output = BatchReport,
                body = "summary",
                key = |input: &SummaryIn| input.batch_id.clone(),
                result = report_of,
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct PackOrder;

            #[horsies::workflow]
            impl Graph for PackOrder {
                const NAME: &'static str = "cmp01_pack_order";
                const VERSION: u16 = 1;
                type Input = PackIn;
                type Output = Packed;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        PackIn {
                            order_id: "check".to_owned(),
                            items: vec!["a".to_owned(), "b".to_owned()],
                            damaged_item: None,
                        },
                    )
                    .check_input(PackIn {
                        order_id: "check".to_owned(),
                        items: vec!["a".to_owned(), "b".to_owned()],
                        damaged_item: Some("b".to_owned()),
                    })
                }

                fn build(g: &mut GraphBuilder, value: PackIn) -> GraphEnd<Packed> {
                    let damaged_item = value.damaged_item.clone();
                    let sound: Vec<_> = value
                        .items
                        .iter()
                        .filter(|item| damaged_item.as_deref() != Some(item.as_str()))
                        .map(|item| {
                            g.task(
                                format!("pack_{item}"),
                                PackItem::call(PackItemIn {
                                    order_id: value.order_id.clone(),
                                    item: item.clone(),
                                    damaged: false,
                                }),
                            )
                        })
                        .collect();
                    let damaged: Vec<_> = value
                        .items
                        .iter()
                        .filter(|item| damaged_item.as_deref() == Some(item.as_str()))
                        .map(|item| {
                            g.task_after(
                                format!("pack_{item}"),
                                PackItem::call(PackItemIn {
                                    order_id: value.order_id.clone(),
                                    item: item.clone(),
                                    damaged: true,
                                }),
                                AllOf::new().all_completed(&sound),
                            )
                        })
                        .collect();
                    let mut packs = sound;
                    packs.extend(damaged);
                    let seal = g.task_after(
                        "seal",
                        SealBox::call(SealIn {
                            order_id: value.order_id.clone(),
                            packed: values_of(&packs),
                        }),
                        AllOf::new().all_completed(&packs),
                    );
                    g.end(&seal, AllOf::new().completed(&seal))
                }
            }

            pub struct FulfilOrder;

            #[horsies::workflow]
            impl DurableFunction for FulfilOrder {
                const NAME: &'static str = "cmp01_fulfil_order";
                const VERSION: u16 = 1;
                type Input = OrderIn;
                type Output = Shipment;
                type Error = OrderError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(APPROVED)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: OrderIn,
                ) -> Result<Shipment, RunStop<OrderError>> {
                    let order_id = value.order.order_id.clone();
                    ctx.run_step(ReserveStock::call(ReserveIn {
                        order_id: order_id.clone(),
                    }))
                    .await?;
                    let pack_in = PackIn {
                        order_id: order_id.clone(),
                        items: value.order.items.clone(),
                        damaged_item: value.order.damaged_item.clone(),
                    };
                    match ctx.run_child(PackOrder::call(pack_in)).await {
                        Ok(_) => {}
                        Err(error) => {
                            if matches!(
                                &error,
                                StepError::NotCompleted(not_completed)
                                    if matches!(
                                        &not_completed.reason,
                                        GraphChildEndReason::EndJoinNotMet(_)
                                    )
                            ) {
                                return Err(OrderError::PackFailed { order_id }.into());
                            }
                            return Err(error.into());
                        }
                    }
                    let approver =
                        match ctx
                            .wait_first((APPROVED.arrival_matching(&order_id),), APPROVAL_WINDOW)
                            .await
                        {
                            FirstOf1::First(received) => received.payload.approver,
                            FirstOf1::TimeReached(_) => {
                                return Err(OrderError::ApprovalExpired { order_id }.into());
                            }
                        };
                    let shipment = ctx
                        .run_step(ShipOrder::call(ShipIn {
                            order_id,
                            approver,
                        }))
                        .await?;
                    Ok(shipment)
                }
            }

            pub struct FulfilBatch;

            #[horsies::workflow]
            impl Graph for FulfilBatch {
                const NAME: &'static str = "cmp01_fulfil_batch";
                const VERSION: u16 = 1;
                type Input = Batch;
                type Output = BatchReport;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Batch {
                            batch_id: "check".to_owned(),
                            orders: vec![Order {
                                order_id: "check".to_owned(),
                                items: vec!["a".to_owned()],
                                damaged_item: None,
                            }],
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, batch: Batch) -> GraphEnd<BatchReport> {
                    let price = g.task(
                        "price",
                        PriceBatch::call(PriceIn {
                            batch_id: batch.batch_id.clone(),
                        }),
                    );
                    let orders: Vec<_> = batch
                        .orders
                        .iter()
                        .map(|order| {
                            g.child_after(
                                format!("order_{}", order.order_id),
                                FulfilOrder::call(OrderIn {
                                    order: order.clone(),
                                    prices: price.value(),
                                }),
                                AllOf::new().completed(&price),
                            )
                        })
                        .collect();
                    let summary_input = SummaryIn {
                        batch_id: batch.batch_id.clone(),
                        order_ids: batch
                            .orders
                            .iter()
                            .map(|order| order.order_id.clone())
                            .collect(),
                        outcomes: outcomes_of(&orders),
                    };
                    let report = g.task_after(
                        "report",
                        Summarize::call(summary_input),
                        AllOf::new().all_ended(&orders),
                    );
                    g.end(&report, AllOf::new().completed(&report))
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<PriceBatch>()
                    .task::<ReserveStock>()
                    .task::<PackItem>()
                    .task::<SealBox>()
                    .task::<ShipOrder>()
                    .task::<Summarize>()
                    .graph::<FulfilBatch>()
                    .durable_function::<FulfilOrder>()
                    .graph::<PackOrder>()
            }

            pub fn fulfil_batch_call(input: Batch) -> GraphCall<Batch, BatchReport> {
                FulfilBatch::call(input)
            }

            pub fn fulfil_order_call(input: OrderIn) -> DurableFunctionCall<OrderIn, Shipment, OrderError> {
                FulfilOrder::call(input)
            }

            pub fn pack_item_call(input: PackItemIn) -> horsies::TaskCall<PackItemIn, PackedItem, ItemDamaged> {
                PackItem::call(input)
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
        Mode::SharedThread => {
            panic!("the fulfilment port supports the async seats (isolated and shared_async)")
        }
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => mixed_worker_seats(
            &format!("cmp01-{}", mode.name()),
            ISOLATED_PROCESSES,
            SEATS_PER_SHARED_PROCESS,
        ),
        Mode::SharedThread => {
            panic!("the fulfilment port supports the async seats (isolated and shared_async)")
        }
    }
}

pub fn fulfil_batch_call(mode: Mode, input: Batch) -> GraphCall<Batch, BatchReport> {
    match mode {
        Mode::Isolated => isolated::fulfil_batch_call(input),
        Mode::SharedAsync => shared_async::fulfil_batch_call(input),
        Mode::SharedThread => {
            panic!("the fulfilment port supports the async seats (isolated and shared_async)")
        }
    }
}

pub fn fulfil_order_call(
    mode: Mode,
    input: OrderIn,
) -> DurableFunctionCall<OrderIn, Shipment, OrderError> {
    match mode {
        Mode::Isolated => isolated::fulfil_order_call(input),
        Mode::SharedAsync => shared_async::fulfil_order_call(input),
        Mode::SharedThread => {
            panic!("the fulfilment port supports the async seats (isolated and shared_async)")
        }
    }
}

pub fn pack_item_call(
    mode: Mode,
    input: PackItemIn,
) -> horsies::TaskCall<PackItemIn, PackedItem, ItemDamaged> {
    match mode {
        Mode::Isolated => isolated::pack_item_call(input),
        Mode::SharedAsync => shared_async::pack_item_call(input),
        Mode::SharedThread => {
            panic!("the fulfilment port supports the async seats (isolated and shared_async)")
        }
    }
}

pub type FulfilBatchRef = GraphRunRef<Batch, BatchReport>;
pub type FulfilOrderRef = DurableRunRef<OrderIn, Shipment, OrderError>;
pub type PackOrderRef = GraphRunRef<PackIn, Packed>;
pub type PackItemRef = TaskRunRef<PackItemIn, PackedItem, ItemDamaged>;
pub type PriceBatchRef = TaskRunRef<PriceIn, Prices, PricingBusy>;
pub type ReserveTaskRef = TaskRunRef<ReserveIn, Reservation, NoError>;
pub type SealTaskRef = TaskRunRef<SealIn, Packed, NoError>;
pub type ShipTaskRef = TaskRunRef<ShipIn, Shipment, NoError>;
pub type SummarizeTaskRef = TaskRunRef<SummaryIn, BatchReport, NoError>;

pub fn fulfil_batch_ref(id: horsies::WorkflowRunId) -> FulfilBatchRef {
    isolated::FulfilBatch::ref_of(id)
}

pub fn fulfil_order_ref(id: horsies::WorkflowRunId) -> FulfilOrderRef {
    isolated::FulfilOrder::ref_of(id)
}

pub fn pack_order_ref(id: horsies::WorkflowRunId) -> PackOrderRef {
    isolated::PackOrder::ref_of(id)
}

pub fn fulfil_order_definition() -> horsies::DefinitionRef<FulfilOrderRef> {
    isolated::FulfilOrder::definition()
}

pub fn fulfil_batch_definition() -> horsies::DefinitionRef<FulfilBatchRef> {
    isolated::FulfilBatch::definition()
}

pub fn pack_order_definition() -> horsies::DefinitionRef<PackOrderRef> {
    isolated::PackOrder::definition()
}

pub fn pack_item_ref(id: horsies::TaskRunId) -> PackItemRef {
    isolated::PackItem::ref_of(id)
}

pub fn pack_item_definition() -> horsies::DefinitionRef<PackItemRef> {
    isolated::PackItem::definition()
}

pub fn price_batch_definition() -> horsies::DefinitionRef<PriceBatchRef> {
    isolated::PriceBatch::definition()
}

pub fn reserve_task_ref(id: horsies::TaskRunId) -> ReserveTaskRef {
    isolated::ReserveStock::ref_of(id)
}

pub fn seal_task_ref(id: horsies::TaskRunId) -> SealTaskRef {
    isolated::SealBox::ref_of(id)
}

pub fn ship_task_ref(id: horsies::TaskRunId) -> ShipTaskRef {
    isolated::ShipOrder::ref_of(id)
}

pub fn summarize_task_ref(id: horsies::TaskRunId) -> SummarizeTaskRef {
    isolated::Summarize::ref_of(id)
}
