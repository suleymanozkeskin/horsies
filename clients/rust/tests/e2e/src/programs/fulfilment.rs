//! Scenario CMP-01: batch fulfilment.
//!
//! Graph `fulfil_batch` prices the batch (a retry on the declared error `PRICING_BUSY`), then runs one durable
//! `fulfil_order` per order. Each order reserves stock, packs through a child graph `pack_order` (one node per item;
//! a damaged item is packed after the sound ones), waits for an `approved` signal of its order, and ships. A damaged
//! item makes the child graph end `EndJoinNotMet`; the order then fails with `PACK_FAILED`. The report node reads
//! every order's outcome. Four plans: uniform isolated, uniform shared async, uniform shared thread, and mixed
//! (isolated root graph, thread durable, shared async steps and child graph, isolated pack tasks).

use std::convert::Infallible;
use std::time::Duration;

use perennial::blocking;
use perennial::{
    AllOf, Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec,
    BlockingTask, BlockingTaskSpec, BoundedWaitAnswer, Definitions, DurableFunction,
    DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, MatchKeyRequired, NoError, NodeOutcome, NodeOutcomeValue, NodeValue,
    PerennialError, RunStop, Signal, StepError, Task, TaskRunRef, TaskSpec, Worker,
    WorkflowContext, outcomes_of,
    sets::{GraphChildEndReason, NodeEndReason},
    values_of,
};
use serde::{Deserialize, Serialize};

use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply,
    apply_blocking, mixed_worker, start_only, start_only_blocking, wait_at_gate,
    wait_at_gate_blocking,
};
use crate::selection::Mode;

pub const PACK_GATE: &str = "pack";
pub const APPROVAL_WINDOW: Duration = Duration::from_secs(5 * 60);
pub const UNIT_PRICE_CENTS: i64 = 500;
pub const ISOLATED_PROCESSES: u32 = 4;
pub const PACK_FAILED: &str = "PACK_FAILED";
pub const APPROVAL_EXPIRED: &str = "APPROVAL_EXPIRED";
pub const PACK_ATTEMPTS: u32 = 3;
pub const PRICE_ATTEMPTS: u32 = 2;

pub const APPROVED: Signal<Approved, Infallible, MatchKeyRequired> =
    Signal::new("approved", 4).match_key_required();

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Plan {
    Isolated,
    SharedAsync,
    SharedThread,
    Mixed,
}

impl Plan {
    pub const ALL: [Plan; 4] = [
        Plan::Isolated,
        Plan::SharedAsync,
        Plan::SharedThread,
        Plan::Mixed,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Plan::Isolated => "isolated",
            Plan::SharedAsync => "shared_async",
            Plan::SharedThread => "shared_thread",
            Plan::Mixed => "mixed",
        }
    }
}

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
    pub unit_cents: i64,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummaryIn {
    pub batch_id: String,
    pub order_ids: Vec<String>,
    pub outcomes: Vec<NodeOutcomeValue<Shipment, OrderError, NodeEndReason>>,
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

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum PricingError {
    #[perennial(code = "PRICING_BUSY")]
    PricingBusy { batch_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum ItemDamaged {
    #[perennial(code = "ITEM_DAMAGED")]
    ItemDamaged { item: String },
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum OrderError {
    #[perennial(code = "PACK_FAILED")]
    PackFailed { order_id: String },
    #[perennial(code = "APPROVAL_EXPIRED")]
    ApprovalExpired { order_id: String },
}

fn price_retry() -> perennial::Retry<PricingError> {
    perennial::Retry::fixed(PRICE_ATTEMPTS, RETRY_DELAY).on(PricingError::PRICING_BUSY)
}

fn pack_retry() -> perennial::Retry<ItemDamaged> {
    perennial::Retry::fixed(PACK_ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

pub fn report_of(summary: SummaryIn) -> BatchReport {
    let mut shipped = Vec::new();
    let mut failed = Vec::new();
    for (order_id, outcome) in summary.order_ids.into_iter().zip(summary.outcomes) {
        match outcome.into_inner() {
            NodeOutcome::Completed(_) => shipped.push(order_id),
            NodeOutcome::Failed(OrderError::PackFailed { .. }) => {
                failed.push((order_id, PACK_FAILED.to_owned()));
            }
            NodeOutcome::Failed(OrderError::ApprovalExpired { .. }) => {
                failed.push((order_id, APPROVAL_EXPIRED.to_owned()));
            }
            NodeOutcome::NotCompleted(not_completed) => {
                let code = match not_completed.reason {
                    NodeEndReason::BuiltInFailure(reason) => reason.code.text(),
                    NodeEndReason::FailedOutcomeReturned(reason) => {
                        perennial::Reason::code(&reason).text()
                    }
                    NodeEndReason::Cancelled(reason) => reason.code.text(),
                    NodeEndReason::DeadlinePassed(reason) => reason.code.text(),
                    NodeEndReason::NodeSkipped(_) => "NODE_SKIPPED",
                };
                failed.push((order_id, code.to_owned()));
            }
            NodeOutcome::NodeNotEnded(_) => {
                failed.push((order_id, "NOT_ENDED".to_owned()));
            }
        }
    }
    BatchReport {
        batch_id: summary.batch_id,
        shipped,
        failed,
    }
}

fn sound_items(input: &PackIn) -> Vec<&String> {
    input
        .items
        .iter()
        .filter(|item| Some(item.as_str()) != input.damaged_item.as_deref())
        .collect()
}

fn damaged_items(input: &PackIn) -> Vec<&String> {
    input
        .items
        .iter()
        .filter(|item| Some(item.as_str()) == input.damaged_item.as_deref())
        .collect()
}

macro_rules! async_plan {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct PriceBatch;

            #[perennial::task]
            impl Task for PriceBatch {
                const NAME: &'static str = "cmp01_price_batch";
                type Input = PriceIn;
                type Output = Prices;
                type Error = PricingError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT).retry(price_retry())
                }

                async fn run(
                    attempt: Attempt,
                    input: PriceIn,
                ) -> Result<Prices, AttemptStop<PricingError>> {
                    start_only("price", &input.batch_id, &attempt).await;
                    if attempt.number() == 1 {
                        return Err(PricingError::PricingBusy {
                            batch_id: input.batch_id,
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

            #[perennial::task]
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
                        return Err(ItemDamaged::ItemDamaged { item: input.item }.into());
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
                    items: input
                        .packed
                        .into_iter()
                        .map(|packed| packed.into_inner().item)
                        .collect()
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
                    approver: input.approver,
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
                result = |input: SummaryIn| report_of(input),
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct PackOrder;

            #[perennial::workflow]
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

                fn build(g: &mut GraphBuilder, input: PackIn) -> GraphEnd<Packed> {
                    let sound: Vec<_> = sound_items(&input)
                        .into_iter()
                        .map(|item| {
                            g.task(
                                format!("pack_{item}"),
                                PackItem::node_call(PackItemIn {
                                    order_id: input.order_id.clone(),
                                    item: item.clone(),
                                    damaged: false,
                                }),
                            )
                        })
                        .collect();
                    let damaged: Vec<_> = damaged_items(&input)
                        .into_iter()
                        .map(|item| {
                            g.task_after(
                                format!("pack_{item}"),
                                PackItem::node_call(PackItemIn {
                                    order_id: input.order_id.clone(),
                                    item: item.clone(),
                                    damaged: true,
                                }),
                                AllOf::new().all_completed(&sound),
                            )
                        })
                        .collect();
                    let mut packs: Vec<_> = sound;
                    packs.extend(damaged);
                    let seal = g.task_after(
                        "seal",
                        SealBox::node_call(SealIn {
                            order_id: input.order_id,
                            packed: values_of(&packs),
                        }),
                        AllOf::new().all_completed(&packs),
                    );
                    g.end(&seal, AllOf::new().completed(&seal))
                }
            }

            pub struct FulfilOrder;

            #[perennial::workflow]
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
                    input: OrderIn,
                ) -> Result<Shipment, RunStop<OrderError>> {
                    let order_id = input.order.order_id;
                    match ctx
                        .run_step(ReserveStock::step_call(ReserveIn {
                            order_id: order_id.clone(),
                        }))
                        .await
                    {
                        Ok(_) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    match ctx
                        .run_child(PackOrder::child_call(PackIn {
                            order_id: order_id.clone(),
                            items: input.order.items.clone(),
                            damaged_item: input.order.damaged_item.clone(),
                        }))
                        .await
                    {
                        Ok(_) => {}
                        Err(StepError::NotCompleted(failure)) => {
                            if matches!(&failure.reason, GraphChildEndReason::EndJoinNotMet(_)) {
                                return Err(OrderError::PackFailed { order_id }.into());
                            }
                            return Err(failure.into());
                        }
                        Err(StepError::Failed(never)) => match never {},
                    }
                    let approver = match ctx
                        .wait(APPROVED.arrival_matching(&order_id), APPROVAL_WINDOW)
                        .await
                    {
                        BoundedWaitAnswer::Member(received) => received.payload.approver,
                        BoundedWaitAnswer::TimeReached(_) => {
                            return Err(OrderError::ApprovalExpired { order_id }.into());
                        }
                    };
                    match ctx
                        .run_step(ShipOrder::step_call(ShipIn { order_id, approver }))
                        .await
                    {
                        Ok(shipment) => Ok(shipment),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct FulfilBatch;

            #[perennial::workflow]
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
                        PriceBatch::node_call(PriceIn {
                            batch_id: batch.batch_id.clone(),
                        }),
                    );
                    let orders: Vec<_> = batch
                        .orders
                        .iter()
                        .map(|order| {
                            g.child_after(
                                format!("order_{}", order.order_id),
                                FulfilOrder::child_call(OrderIn {
                                    order: order.clone(),
                                    prices: price.value(),
                                }),
                                AllOf::new().completed(&price),
                            )
                        })
                        .collect();
                    let report = g.task_after(
                        "report",
                        Summarize::node_call(SummaryIn {
                            batch_id: batch.batch_id,
                            order_ids: batch
                                .orders
                                .iter()
                                .map(|order| order.order_id.clone())
                                .collect(),
                            outcomes: outcomes_of(&orders),
                        }),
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
                    .durable_function::<FulfilOrder>()
                    .graph::<PackOrder>()
                    .graph::<FulfilBatch>()
            }

            pub fn fulfil_batch_call(input: Batch) -> GraphCall<Batch, BatchReport> {
                FulfilBatch::call(input)
            }
        }
    };
}

async_plan!(isolated, Execution::Isolated);
async_plan!(shared_async, Execution::Shared);

pub mod shared_thread {
    use super::*;

    pub struct PriceBatch;

    #[perennial::task]
    impl BlockingTask for PriceBatch {
        const NAME: &'static str = "cmp01_price_batch";
        type Input = PriceIn;
        type Output = Prices;
        type Error = PricingError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(price_retry())
        }

        fn run(
            attempt: blocking::Attempt,
            input: PriceIn,
        ) -> Result<Prices, AttemptStop<PricingError>> {
            start_only_blocking("price", &input.batch_id, &attempt);
            if attempt.number() == 1 {
                return Err(PricingError::PricingBusy {
                    batch_id: input.batch_id,
                }
                .into());
            }
            apply_blocking("price", &input.batch_id, &attempt);
            Ok(Prices {
                batch_id: input.batch_id,
                unit_cents: UNIT_PRICE_CENTS,
            })
        }
    }

    blocking_effect_task!(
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
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    pub struct PackItem;

    #[perennial::task]
    impl BlockingTask for PackItem {
        const NAME: &'static str = "cmp01_pack_item";
        type Input = PackItemIn;
        type Output = PackedItem;
        type Error = ItemDamaged;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(pack_retry())
        }

        fn run(
            attempt: blocking::Attempt,
            input: PackItemIn,
        ) -> Result<PackedItem, AttemptStop<ItemDamaged>> {
            let key = format!("{}:{}", input.order_id, input.item);
            start_only_blocking("pack", &key, &attempt);
            wait_at_gate_blocking("pack", &key, PACK_GATE);
            if input.damaged {
                return Err(ItemDamaged::ItemDamaged { item: input.item }.into());
            }
            apply_blocking("pack", &key, &attempt);
            Ok(PackedItem {
                order_id: input.order_id,
                item: input.item,
            })
        }
    }

    blocking_effect_task!(
        SealBox,
        name = "cmp01_seal_box",
        input = SealIn,
        output = Packed,
        body = "seal",
        key = |input: &SealIn| input.order_id.clone(),
        result = |input: SealIn| Packed {
            order_id: input.order_id,
            items: input
                .packed
                .into_iter()
                .map(|packed| packed.into_inner().item)
                .collect()
        },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    blocking_effect_task!(
        ShipOrder,
        name = "cmp01_ship_order",
        input = ShipIn,
        output = Shipment,
        body = "ship",
        key = |input: &ShipIn| input.order_id.clone(),
        result = |input: ShipIn| Shipment {
            order_id: input.order_id,
            approver: input.approver,
        },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    blocking_effect_task!(
        Summarize,
        name = "cmp01_summarize",
        input = SummaryIn,
        output = BatchReport,
        body = "summary",
        key = |input: &SummaryIn| input.batch_id.clone(),
        result = |input: SummaryIn| report_of(input),
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    pub struct PackOrder;

    #[perennial::workflow]
    impl Graph for PackOrder {
        const NAME: &'static str = "cmp01_pack_order";
        const VERSION: u16 = 1;
        type Input = PackIn;
        type Output = Packed;

        fn spec() -> GraphSpec<Self> {
            GraphSpec::new(
                Execution::Shared,
                WORKFLOW_DEADLINE,
                PackIn {
                    order_id: "check".to_owned(),
                    items: vec!["a".to_owned(), "b".to_owned()],
                    damaged_item: None,
                },
            )
        }

        fn build(g: &mut GraphBuilder, input: PackIn) -> GraphEnd<Packed> {
            let sound: Vec<_> = sound_items(&input)
                .into_iter()
                .map(|item| {
                    g.task(
                        format!("pack_{item}"),
                        PackItem::node_call(PackItemIn {
                            order_id: input.order_id.clone(),
                            item: item.clone(),
                            damaged: false,
                        }),
                    )
                })
                .collect();
            let damaged: Vec<_> = damaged_items(&input)
                .into_iter()
                .map(|item| {
                    g.task_after(
                        format!("pack_{item}"),
                        PackItem::node_call(PackItemIn {
                            order_id: input.order_id.clone(),
                            item: item.clone(),
                            damaged: true,
                        }),
                        AllOf::new().all_completed(&sound),
                    )
                })
                .collect();
            let mut packs: Vec<_> = sound;
            packs.extend(damaged);
            let seal = g.task_after(
                "seal",
                SealBox::node_call(SealIn {
                    order_id: input.order_id,
                    packed: values_of(&packs),
                }),
                AllOf::new().all_completed(&packs),
            );
            g.end(&seal, AllOf::new().completed(&seal))
        }
    }

    pub struct FulfilOrder;

    #[perennial::workflow]
    impl BlockingDurableFunction for FulfilOrder {
        const NAME: &'static str = "cmp01_fulfil_order";
        const VERSION: u16 = 1;
        type Input = OrderIn;
        type Output = Shipment;
        type Error = OrderError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(APPROVED)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            input: OrderIn,
        ) -> Result<Shipment, RunStop<OrderError>> {
            let order_id = input.order.order_id;
            match ctx.run_step(ReserveStock::step_call(ReserveIn {
                order_id: order_id.clone(),
            })) {
                Ok(_) => {}
                Err(failure) => return Err(failure.into()),
            }
            match ctx.run_child(PackOrder::child_call(PackIn {
                order_id: order_id.clone(),
                items: input.order.items.clone(),
                damaged_item: input.order.damaged_item.clone(),
            })) {
                Ok(_) => {}
                Err(StepError::NotCompleted(failure)) => {
                    if matches!(&failure.reason, GraphChildEndReason::EndJoinNotMet(_)) {
                        return Err(OrderError::PackFailed { order_id }.into());
                    }
                    return Err(failure.into());
                }
                Err(StepError::Failed(never)) => match never {},
            }
            let approver = match ctx.wait(APPROVED.arrival_matching(&order_id), APPROVAL_WINDOW) {
                BoundedWaitAnswer::Member(received) => received.payload.approver,
                BoundedWaitAnswer::TimeReached(_) => {
                    return Err(OrderError::ApprovalExpired { order_id }.into());
                }
            };
            match ctx.run_step(ShipOrder::step_call(ShipIn { order_id, approver })) {
                Ok(shipment) => Ok(shipment),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct FulfilBatch;

    #[perennial::workflow]
    impl Graph for FulfilBatch {
        const NAME: &'static str = "cmp01_fulfil_batch";
        const VERSION: u16 = 1;
        type Input = Batch;
        type Output = BatchReport;

        fn spec() -> GraphSpec<Self> {
            GraphSpec::new(
                Execution::Shared,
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
                PriceBatch::node_call(PriceIn {
                    batch_id: batch.batch_id.clone(),
                }),
            );
            let orders: Vec<_> = batch
                .orders
                .iter()
                .map(|order| {
                    g.child_after(
                        format!("order_{}", order.order_id),
                        FulfilOrder::child_call(OrderIn {
                            order: order.clone(),
                            prices: price.value(),
                        }),
                        AllOf::new().completed(&price),
                    )
                })
                .collect();
            let report = g.task_after(
                "report",
                Summarize::node_call(SummaryIn {
                    batch_id: batch.batch_id,
                    order_ids: batch
                        .orders
                        .iter()
                        .map(|order| order.order_id.clone())
                        .collect(),
                    outcomes: outcomes_of(&orders),
                }),
                AllOf::new().all_ended(&orders),
            );
            g.end(&report, AllOf::new().completed(&report))
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<PriceBatch>()
            .blocking_task::<ReserveStock>()
            .blocking_task::<PackItem>()
            .blocking_task::<SealBox>()
            .blocking_task::<ShipOrder>()
            .blocking_task::<Summarize>()
            .blocking_durable_function::<FulfilOrder>()
            .graph::<PackOrder>()
            .graph::<FulfilBatch>()
    }

    pub fn fulfil_batch_call(input: Batch) -> GraphCall<Batch, BatchReport> {
        FulfilBatch::call(input)
    }
}

pub mod mixed {
    use super::*;

    pub struct PriceBatch;

    #[perennial::task]
    impl Task for PriceBatch {
        const NAME: &'static str = "cmp01_price_batch";
        type Input = PriceIn;
        type Output = Prices;
        type Error = PricingError;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(price_retry())
        }

        async fn run(
            attempt: Attempt,
            input: PriceIn,
        ) -> Result<Prices, AttemptStop<PricingError>> {
            start_only("price", &input.batch_id, &attempt).await;
            if attempt.number() == 1 {
                return Err(PricingError::PricingBusy {
                    batch_id: input.batch_id,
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
        spec = TaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    pub struct PackItem;

    #[perennial::task]
    impl Task for PackItem {
        const NAME: &'static str = "cmp01_pack_item";
        type Input = PackItemIn;
        type Output = PackedItem;
        type Error = ItemDamaged;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT).retry(pack_retry())
        }

        async fn run(
            attempt: Attempt,
            input: PackItemIn,
        ) -> Result<PackedItem, AttemptStop<ItemDamaged>> {
            let key = format!("{}:{}", input.order_id, input.item);
            start_only("pack", &key, &attempt).await;
            wait_at_gate("pack", &key, PACK_GATE).await;
            if input.damaged {
                return Err(ItemDamaged::ItemDamaged { item: input.item }.into());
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
            items: input
                .packed
                .into_iter()
                .map(|packed| packed.into_inner().item)
                .collect()
        },
        gate = None,
        spec = TaskSpec::new(Execution::Shared, BODY_TIMEOUT),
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
            approver: input.approver,
        },
        gate = None,
        spec = TaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    async_effect_task!(
        Summarize,
        name = "cmp01_summarize",
        input = SummaryIn,
        output = BatchReport,
        body = "summary",
        key = |input: &SummaryIn| input.batch_id.clone(),
        result = |input: SummaryIn| report_of(input),
        gate = None,
        spec = TaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    pub struct PackOrder;

    #[perennial::workflow]
    impl Graph for PackOrder {
        const NAME: &'static str = "cmp01_pack_order";
        const VERSION: u16 = 1;
        type Input = PackIn;
        type Output = Packed;

        fn spec() -> GraphSpec<Self> {
            GraphSpec::new(
                Execution::Shared,
                WORKFLOW_DEADLINE,
                PackIn {
                    order_id: "check".to_owned(),
                    items: vec!["a".to_owned(), "b".to_owned()],
                    damaged_item: None,
                },
            )
        }

        fn build(g: &mut GraphBuilder, input: PackIn) -> GraphEnd<Packed> {
            let sound: Vec<_> = sound_items(&input)
                .into_iter()
                .map(|item| {
                    g.task(
                        format!("pack_{item}"),
                        PackItem::node_call(PackItemIn {
                            order_id: input.order_id.clone(),
                            item: item.clone(),
                            damaged: false,
                        }),
                    )
                })
                .collect();
            let damaged: Vec<_> = damaged_items(&input)
                .into_iter()
                .map(|item| {
                    g.task_after(
                        format!("pack_{item}"),
                        PackItem::node_call(PackItemIn {
                            order_id: input.order_id.clone(),
                            item: item.clone(),
                            damaged: true,
                        }),
                        AllOf::new().all_completed(&sound),
                    )
                })
                .collect();
            let mut packs: Vec<_> = sound;
            packs.extend(damaged);
            let seal = g.task_after(
                "seal",
                SealBox::node_call(SealIn {
                    order_id: input.order_id,
                    packed: values_of(&packs),
                }),
                AllOf::new().all_completed(&packs),
            );
            g.end(&seal, AllOf::new().completed(&seal))
        }
    }

    pub struct FulfilOrder;

    #[perennial::workflow]
    impl BlockingDurableFunction for FulfilOrder {
        const NAME: &'static str = "cmp01_fulfil_order";
        const VERSION: u16 = 1;
        type Input = OrderIn;
        type Output = Shipment;
        type Error = OrderError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(APPROVED)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            input: OrderIn,
        ) -> Result<Shipment, RunStop<OrderError>> {
            let order_id = input.order.order_id;
            match ctx.run_step(ReserveStock::step_call(ReserveIn {
                order_id: order_id.clone(),
            })) {
                Ok(_) => {}
                Err(failure) => return Err(failure.into()),
            }
            match ctx.run_child(PackOrder::child_call(PackIn {
                order_id: order_id.clone(),
                items: input.order.items.clone(),
                damaged_item: input.order.damaged_item.clone(),
            })) {
                Ok(_) => {}
                Err(StepError::NotCompleted(failure)) => {
                    if matches!(&failure.reason, GraphChildEndReason::EndJoinNotMet(_)) {
                        return Err(OrderError::PackFailed { order_id }.into());
                    }
                    return Err(failure.into());
                }
                Err(StepError::Failed(never)) => match never {},
            }
            let approver = match ctx.wait(APPROVED.arrival_matching(&order_id), APPROVAL_WINDOW) {
                BoundedWaitAnswer::Member(received) => received.payload.approver,
                BoundedWaitAnswer::TimeReached(_) => {
                    return Err(OrderError::ApprovalExpired { order_id }.into());
                }
            };
            match ctx.run_step(ShipOrder::step_call(ShipIn { order_id, approver })) {
                Ok(shipment) => Ok(shipment),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct FulfilBatch;

    #[perennial::workflow]
    impl Graph for FulfilBatch {
        const NAME: &'static str = "cmp01_fulfil_batch";
        const VERSION: u16 = 1;
        type Input = Batch;
        type Output = BatchReport;

        fn spec() -> GraphSpec<Self> {
            GraphSpec::new(
                Execution::Isolated,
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
                PriceBatch::node_call(PriceIn {
                    batch_id: batch.batch_id.clone(),
                }),
            );
            let orders: Vec<_> = batch
                .orders
                .iter()
                .map(|order| {
                    g.child_after(
                        format!("order_{}", order.order_id),
                        FulfilOrder::child_call(OrderIn {
                            order: order.clone(),
                            prices: price.value(),
                        }),
                        AllOf::new().completed(&price),
                    )
                })
                .collect();
            let report = g.task_after(
                "report",
                Summarize::node_call(SummaryIn {
                    batch_id: batch.batch_id,
                    order_ids: batch
                        .orders
                        .iter()
                        .map(|order| order.order_id.clone())
                        .collect(),
                    outcomes: outcomes_of(&orders),
                }),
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
            .blocking_durable_function::<FulfilOrder>()
            .graph::<PackOrder>()
            .graph::<FulfilBatch>()
    }

    pub fn fulfil_batch_call(input: Batch) -> GraphCall<Batch, BatchReport> {
        FulfilBatch::call(input)
    }
}

pub fn definitions(plan: Plan) -> Definitions {
    match plan {
        Plan::Isolated => isolated::definitions(),
        Plan::SharedAsync => shared_async::definitions(),
        Plan::SharedThread => shared_thread::definitions(),
        Plan::Mixed => mixed::definitions(),
    }
}

pub fn worker(plan: Plan) -> Worker {
    mixed_worker(&format!("cmp01-{}", plan.name()), ISOLATED_PROCESSES)
}

pub fn fulfil_batch_call(plan: Plan, input: Batch) -> GraphCall<Batch, BatchReport> {
    match plan {
        Plan::Isolated => isolated::fulfil_batch_call(input),
        Plan::SharedAsync => shared_async::fulfil_batch_call(input),
        Plan::SharedThread => shared_thread::fulfil_batch_call(input),
        Plan::Mixed => mixed::fulfil_batch_call(input),
    }
}

pub fn fulfil_order_call(
    plan: Plan,
    input: OrderIn,
) -> perennial::DurableFunctionCall<OrderIn, Shipment, OrderError> {
    match plan {
        Plan::Isolated => isolated::FulfilOrder::call(input),
        Plan::SharedAsync => shared_async::FulfilOrder::call(input),
        Plan::SharedThread => shared_thread::FulfilOrder::call(input),
        Plan::Mixed => mixed::FulfilOrder::call(input),
    }
}

pub fn pack_item_call(
    plan: Plan,
    input: PackItemIn,
) -> perennial::TaskCall<PackItemIn, PackedItem, ItemDamaged> {
    match plan {
        Plan::Isolated => isolated::PackItem::call(input),
        Plan::SharedAsync => shared_async::PackItem::call(input),
        Plan::SharedThread => shared_thread::PackItem::call(input),
        Plan::Mixed => mixed::PackItem::call(input),
    }
}

pub type FulfilBatchRef = GraphRunRef<Batch, BatchReport>;
pub type FulfilOrderRef = DurableRunRef<OrderIn, Shipment, OrderError>;
pub type PackOrderRef = GraphRunRef<PackIn, Packed>;
pub type PackItemRef = TaskRunRef<PackItemIn, PackedItem, ItemDamaged>;
pub type PriceBatchRef = TaskRunRef<PriceIn, Prices, PricingError>;
pub type ReserveTaskRef = TaskRunRef<ReserveIn, Reservation, NoError>;
pub type SealTaskRef = TaskRunRef<SealIn, Packed, NoError>;
pub type ShipTaskRef = TaskRunRef<ShipIn, Shipment, NoError>;
pub type SummarizeTaskRef = TaskRunRef<SummaryIn, BatchReport, NoError>;

pub fn fulfil_batch_ref(id: perennial::WorkflowRunId) -> FulfilBatchRef {
    isolated::FulfilBatch::ref_of(id)
}

pub fn fulfil_order_ref(id: perennial::WorkflowRunId) -> FulfilOrderRef {
    isolated::FulfilOrder::ref_of(id)
}

/// A start of the pack graph; its name and its input are the same in each plan.
pub fn pack_order_call(input: PackIn) -> GraphCall<PackIn, Packed> {
    isolated::PackOrder::call(input)
}

pub fn pack_order_ref(id: perennial::WorkflowRunId) -> PackOrderRef {
    isolated::PackOrder::ref_of(id)
}

pub fn pack_item_ref(id: perennial::TaskRunId) -> PackItemRef {
    isolated::PackItem::ref_of(id)
}

pub fn fulfil_order_definition() -> perennial::DefinitionRef<FulfilOrderRef> {
    isolated::FulfilOrder::definition()
}

pub fn fulfil_batch_definition() -> perennial::DefinitionRef<FulfilBatchRef> {
    isolated::FulfilBatch::definition()
}

pub fn pack_order_definition() -> perennial::DefinitionRef<PackOrderRef> {
    isolated::PackOrder::definition()
}

pub fn pack_item_definition() -> perennial::DefinitionRef<PackItemRef> {
    isolated::PackItem::definition()
}

pub fn price_batch_definition() -> perennial::DefinitionRef<PriceBatchRef> {
    isolated::PriceBatch::definition()
}

pub fn price_batch_ref(id: perennial::TaskRunId) -> PriceBatchRef {
    isolated::PriceBatch::ref_of(id)
}

pub fn reserve_task_ref(id: perennial::TaskRunId) -> ReserveTaskRef {
    isolated::ReserveStock::ref_of(id)
}

pub fn seal_task_ref(id: perennial::TaskRunId) -> SealTaskRef {
    isolated::SealBox::ref_of(id)
}

pub fn seal_box_definition() -> perennial::DefinitionRef<SealTaskRef> {
    isolated::SealBox::definition()
}

pub fn ship_task_ref(id: perennial::TaskRunId) -> ShipTaskRef {
    isolated::ShipOrder::ref_of(id)
}

pub fn summarize_task_ref(id: perennial::TaskRunId) -> SummarizeTaskRef {
    isolated::Summarize::ref_of(id)
}

pub fn plan_of_mode(mode: Mode) -> Plan {
    match mode {
        Mode::Isolated => Plan::Isolated,
        Mode::SharedAsync => Plan::SharedAsync,
        Mode::SharedThread => Plan::SharedThread,
    }
}
