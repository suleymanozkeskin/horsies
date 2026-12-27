//! Scenario WRK-01: the CMP-01 batch program without its pack gate, served by the worker entry.
//!
//! The program has the same shapes and ledger effects as CMP-01: price the batch (one retry on `PricingBusy`), one
//! durable order per order (reserve, pack child graph, approval wait, ship), and summarize. A damaged item makes its
//! child graph end `EndJoinNotMet` and its order end with `PackFailed`. Every task body also records its process facts
//! (pid and parent pid) in the process-fact table.

use std::convert::Infallible;
use std::time::Duration;

use perennial::blocking;
use perennial::{
    AllOf, Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec,
    BlockingTask, BlockingTaskSpec, BoundedWaitAnswer, DefinitionRef, Definitions, DurableFunction,
    DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, MatchKeyRequired, NoError, NodeOutcome, NodeOutcomeValue, NodeValue,
    PerennialError, Reason, Retry, RunStop, Signal, StepError, Task, TaskRunRef, TaskSpec, Worker,
    WorkflowContext, outcomes_of,
    sets::{GraphChildEndReason, NodeEndReason},
    values_of,
};
use serde::{Deserialize, Serialize};

use crate::programs::common::{
    BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply, apply_blocking, mixed_worker,
    start_only, start_only_blocking,
};
use crate::selection::Mode;
use crate::wrk_txn_helpers::{record_process_checked_async, record_process_checked_blocking};

pub const ISOLATED_PROCESSES: u32 = 4;
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;
pub const APPROVAL_WINDOW: Duration = Duration::from_secs(5 * 60);
pub const UNIT_PRICE_CENTS: i64 = 500;
pub const PRICE_ATTEMPTS: u32 = 2;
pub const PACK_ATTEMPTS: u32 = 3;

/// The signal of an approval: four approvals may wait in the buffer of one order.
pub const APPROVED: Signal<Approved, Infallible, MatchKeyRequired> =
    Signal::new("approved", 4).match_key_required();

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
pub enum PackItemError {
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

fn price_retry() -> Retry<PricingError> {
    Retry::fixed(PRICE_ATTEMPTS, RETRY_DELAY).on(PricingError::PRICING_BUSY)
}

fn pack_retry() -> Retry<PackItemError> {
    Retry::fixed(PACK_ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

/// The report of the outcomes, in order: a shipment ships; a declared error or a `NotCompleted` fails with its code.
pub fn report_of(summary: SummaryIn) -> BatchReport {
    let mut shipped = Vec::new();
    let mut failed = Vec::new();
    for (order_id, outcome) in summary.order_ids.into_iter().zip(summary.outcomes) {
        match outcome.into_inner() {
            NodeOutcome::Completed(_shipment) => shipped.push(order_id),
            NodeOutcome::Failed(error) => {
                let code = match error {
                    OrderError::PackFailed { .. } => "PACK_FAILED",
                    OrderError::ApprovalExpired { .. } => "APPROVAL_EXPIRED",
                };
                failed.push((order_id, code.to_owned()));
            }
            NodeOutcome::NotCompleted(not_completed) => {
                failed.push((order_id, not_completed.reason.code().text().to_owned()));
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

async fn start_and_record_process_async(body: &str, key: &str, attempt: &Attempt) {
    start_only(body, key, attempt).await;
    record_process_checked_async(body, key).await;
}

fn start_and_record_process_blocking(body: &str, key: &str, attempt: &blocking::Attempt) {
    start_only_blocking(body, key, attempt);
    record_process_checked_blocking(body, key);
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct PriceBatch;
            #[perennial::task]
            impl Task for PriceBatch {
                const NAME: &'static str = "wrk01_price_batch";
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
                    start_and_record_process_async("price", &input.batch_id, &attempt).await;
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

            pub struct ReserveStock;
            #[perennial::task]
            impl Task for ReserveStock {
                const NAME: &'static str = "wrk01_reserve_stock";
                type Input = ReserveIn;
                type Output = Reservation;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: ReserveIn,
                ) -> Result<Reservation, AttemptStop<NoError>> {
                    start_and_record_process_async("reserve", &input.order_id, &attempt).await;
                    apply("reserve", &input.order_id, &attempt).await;
                    Ok(Reservation {
                        order_id: input.order_id,
                    })
                }
            }

            pub struct PackItem;
            #[perennial::task]
            impl Task for PackItem {
                const NAME: &'static str = "wrk01_pack_item";
                type Input = PackItemIn;
                type Output = PackedItem;
                type Error = PackItemError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT).retry(pack_retry())
                }

                async fn run(
                    attempt: Attempt,
                    input: PackItemIn,
                ) -> Result<PackedItem, AttemptStop<PackItemError>> {
                    let key = format!("{}:{}", input.order_id, input.item);
                    start_and_record_process_async("pack", &key, &attempt).await;
                    if input.damaged {
                        return Err(PackItemError::ItemDamaged { item: input.item }.into());
                    }
                    apply("pack", &key, &attempt).await;
                    Ok(PackedItem {
                        order_id: input.order_id,
                        item: input.item,
                    })
                }
            }

            pub struct SealBox;
            #[perennial::task]
            impl Task for SealBox {
                const NAME: &'static str = "wrk01_seal_box";
                type Input = SealIn;
                type Output = Packed;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: SealIn,
                ) -> Result<Packed, AttemptStop<NoError>> {
                    start_and_record_process_async("seal", &input.order_id, &attempt).await;
                    apply("seal", &input.order_id, &attempt).await;
                    let items = input
                        .packed
                        .into_iter()
                        .map(|packed| packed.into_inner().item)
                        .collect();
                    Ok(Packed {
                        order_id: input.order_id,
                        items,
                    })
                }
            }

            pub struct ShipOrder;
            #[perennial::task]
            impl Task for ShipOrder {
                const NAME: &'static str = "wrk01_ship_order";
                type Input = ShipIn;
                type Output = Shipment;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: ShipIn,
                ) -> Result<Shipment, AttemptStop<NoError>> {
                    start_and_record_process_async("ship", &input.order_id, &attempt).await;
                    apply("ship", &input.order_id, &attempt).await;
                    Ok(Shipment {
                        order_id: input.order_id,
                        approver: input.approver,
                    })
                }
            }

            pub struct Summarize;
            #[perennial::task]
            impl Task for Summarize {
                const NAME: &'static str = "wrk01_summarize";
                type Input = SummaryIn;
                type Output = BatchReport;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: SummaryIn,
                ) -> Result<BatchReport, AttemptStop<NoError>> {
                    start_and_record_process_async("summary", &input.batch_id, &attempt).await;
                    apply("summary", &input.batch_id, &attempt).await;
                    Ok(report_of(input))
                }
            }

            pub struct PackOrder;
            #[perennial::workflow]
            impl Graph for PackOrder {
                const NAME: &'static str = "wrk01_pack_order";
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
                    let mut packs = Vec::new();
                    for item in &input.items {
                        if input.damaged_item.as_deref() != Some(item.as_str()) {
                            packs.push(g.task(
                                format!("pack_{item}"),
                                PackItem::node_call(PackItemIn {
                                    order_id: input.order_id.clone(),
                                    item: item.clone(),
                                    damaged: false,
                                }),
                            ));
                        }
                    }
                    for item in &input.items {
                        if input.damaged_item.as_deref() == Some(item.as_str()) {
                            let waits_for = AllOf::new().all_completed(&packs);
                            packs.push(g.task_after(
                                format!("pack_{item}"),
                                PackItem::node_call(PackItemIn {
                                    order_id: input.order_id.clone(),
                                    item: item.clone(),
                                    damaged: true,
                                }),
                                waits_for,
                            ));
                        }
                    }
                    let seal = g.task_after(
                        "seal",
                        SealBox::node_call(SealIn {
                            order_id: input.order_id.clone(),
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
                const NAME: &'static str = "wrk01_fulfil_order";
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
                    let order_id = input.order.order_id.clone();
                    match ctx
                        .run_step(ReserveStock::step_call(ReserveIn {
                            order_id: order_id.clone(),
                        }))
                        .await
                    {
                        Ok(_reservation) => {}
                        Err(StepError::Failed(never)) => match never {},
                        Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
                    }
                    let pack_in = PackIn {
                        order_id: order_id.clone(),
                        items: input.order.items.clone(),
                        damaged_item: input.order.damaged_item.clone(),
                    };
                    match ctx.run_child(PackOrder::child_call(pack_in)).await {
                        Ok(_packed) => {}
                        Err(StepError::Failed(never)) => match never {},
                        Err(StepError::NotCompleted(not_completed)) => {
                            if matches!(
                                &not_completed.reason,
                                GraphChildEndReason::EndJoinNotMet(_)
                            ) {
                                return Err(OrderError::PackFailed { order_id }.into());
                            }
                            return Err(not_completed.into());
                        }
                    }
                    let approver = match ctx
                        .wait(APPROVED.arrival_matching(&order_id), APPROVAL_WINDOW)
                        .await
                    {
                        BoundedWaitAnswer::Member(received) => received.payload.approver,
                        BoundedWaitAnswer::TimeReached(_reached) => {
                            return Err(OrderError::ApprovalExpired { order_id }.into());
                        }
                    };
                    match ctx
                        .run_step(ShipOrder::step_call(ShipIn { order_id, approver }))
                        .await
                    {
                        Ok(shipment) => Ok(shipment),
                        Err(StepError::Failed(never)) => match never {},
                        Err(StepError::NotCompleted(failure)) => Err(failure.into()),
                    }
                }
            }

            pub struct FulfilBatch;
            #[perennial::workflow]
            impl Graph for FulfilBatch {
                const NAME: &'static str = "wrk01_fulfil_batch";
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

                fn build(g: &mut GraphBuilder, input: Batch) -> GraphEnd<BatchReport> {
                    let price = g.task(
                        "price",
                        PriceBatch::node_call(PriceIn {
                            batch_id: input.batch_id.clone(),
                        }),
                    );
                    let mut orders = Vec::new();
                    for order in &input.orders {
                        let waits_for = AllOf::new().completed(&price);
                        orders.push(g.child_after(
                            format!("order_{}", order.order_id),
                            FulfilOrder::child_call(OrderIn {
                                order: order.clone(),
                                prices: price.value(),
                            }),
                            waits_for,
                        ));
                    }
                    let order_ids = input
                        .orders
                        .iter()
                        .map(|order| order.order_id.clone())
                        .collect();
                    let outcomes = outcomes_of(&orders);
                    let waits_for = AllOf::new().all_ended(&orders);
                    let report = g.task_after(
                        "report",
                        Summarize::node_call(SummaryIn {
                            batch_id: input.batch_id.clone(),
                            order_ids,
                            outcomes,
                        }),
                        waits_for,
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
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

/// The blocking program: the same tasks, graphs and durable function on the thread seats.
pub mod shared_thread {
    use super::*;

    pub struct PriceBatch;
    #[perennial::task]
    impl BlockingTask for PriceBatch {
        const NAME: &'static str = "wrk01_price_batch";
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
            start_and_record_process_blocking("price", &input.batch_id, &attempt);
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

    pub struct ReserveStock;
    #[perennial::task]
    impl BlockingTask for ReserveStock {
        const NAME: &'static str = "wrk01_reserve_stock";
        type Input = ReserveIn;
        type Output = Reservation;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            input: ReserveIn,
        ) -> Result<Reservation, AttemptStop<NoError>> {
            start_and_record_process_blocking("reserve", &input.order_id, &attempt);
            apply_blocking("reserve", &input.order_id, &attempt);
            Ok(Reservation {
                order_id: input.order_id,
            })
        }
    }

    pub struct PackItem;
    #[perennial::task]
    impl BlockingTask for PackItem {
        const NAME: &'static str = "wrk01_pack_item";
        type Input = PackItemIn;
        type Output = PackedItem;
        type Error = PackItemError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(pack_retry())
        }

        fn run(
            attempt: blocking::Attempt,
            input: PackItemIn,
        ) -> Result<PackedItem, AttemptStop<PackItemError>> {
            let key = format!("{}:{}", input.order_id, input.item);
            start_and_record_process_blocking("pack", &key, &attempt);
            if input.damaged {
                return Err(PackItemError::ItemDamaged { item: input.item }.into());
            }
            apply_blocking("pack", &key, &attempt);
            Ok(PackedItem {
                order_id: input.order_id,
                item: input.item,
            })
        }
    }

    pub struct SealBox;
    #[perennial::task]
    impl BlockingTask for SealBox {
        const NAME: &'static str = "wrk01_seal_box";
        type Input = SealIn;
        type Output = Packed;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        fn run(attempt: blocking::Attempt, input: SealIn) -> Result<Packed, AttemptStop<NoError>> {
            start_and_record_process_blocking("seal", &input.order_id, &attempt);
            apply_blocking("seal", &input.order_id, &attempt);
            let items = input
                .packed
                .into_iter()
                .map(|packed| packed.into_inner().item)
                .collect();
            Ok(Packed {
                order_id: input.order_id,
                items,
            })
        }
    }

    pub struct ShipOrder;
    #[perennial::task]
    impl BlockingTask for ShipOrder {
        const NAME: &'static str = "wrk01_ship_order";
        type Input = ShipIn;
        type Output = Shipment;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            input: ShipIn,
        ) -> Result<Shipment, AttemptStop<NoError>> {
            start_and_record_process_blocking("ship", &input.order_id, &attempt);
            apply_blocking("ship", &input.order_id, &attempt);
            Ok(Shipment {
                order_id: input.order_id,
                approver: input.approver,
            })
        }
    }

    pub struct Summarize;
    #[perennial::task]
    impl BlockingTask for Summarize {
        const NAME: &'static str = "wrk01_summarize";
        type Input = SummaryIn;
        type Output = BatchReport;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            input: SummaryIn,
        ) -> Result<BatchReport, AttemptStop<NoError>> {
            start_and_record_process_blocking("summary", &input.batch_id, &attempt);
            apply_blocking("summary", &input.batch_id, &attempt);
            Ok(report_of(input))
        }
    }

    pub struct PackOrder;
    #[perennial::workflow]
    impl Graph for PackOrder {
        const NAME: &'static str = "wrk01_pack_order";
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
            .check_input(PackIn {
                order_id: "check".to_owned(),
                items: vec!["a".to_owned(), "b".to_owned()],
                damaged_item: Some("b".to_owned()),
            })
        }

        fn build(g: &mut GraphBuilder, input: PackIn) -> GraphEnd<Packed> {
            let mut packs = Vec::new();
            for item in &input.items {
                if input.damaged_item.as_deref() != Some(item.as_str()) {
                    packs.push(g.task(
                        format!("pack_{item}"),
                        PackItem::node_call(PackItemIn {
                            order_id: input.order_id.clone(),
                            item: item.clone(),
                            damaged: false,
                        }),
                    ));
                }
            }
            for item in &input.items {
                if input.damaged_item.as_deref() == Some(item.as_str()) {
                    let waits_for = AllOf::new().all_completed(&packs);
                    packs.push(g.task_after(
                        format!("pack_{item}"),
                        PackItem::node_call(PackItemIn {
                            order_id: input.order_id.clone(),
                            item: item.clone(),
                            damaged: true,
                        }),
                        waits_for,
                    ));
                }
            }
            let seal = g.task_after(
                "seal",
                SealBox::node_call(SealIn {
                    order_id: input.order_id.clone(),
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
        const NAME: &'static str = "wrk01_fulfil_order";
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
            let order_id = input.order.order_id.clone();
            match ctx.run_step(ReserveStock::step_call(ReserveIn {
                order_id: order_id.clone(),
            })) {
                Ok(_reservation) => {}
                Err(StepError::Failed(never)) => match never {},
                Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
            }
            let pack_in = PackIn {
                order_id: order_id.clone(),
                items: input.order.items.clone(),
                damaged_item: input.order.damaged_item.clone(),
            };
            match ctx.run_child(PackOrder::child_call(pack_in)) {
                Ok(_packed) => {}
                Err(StepError::Failed(never)) => match never {},
                Err(StepError::NotCompleted(not_completed)) => {
                    if matches!(&not_completed.reason, GraphChildEndReason::EndJoinNotMet(_)) {
                        return Err(OrderError::PackFailed { order_id }.into());
                    }
                    return Err(not_completed.into());
                }
            }
            let approver = match ctx.wait(APPROVED.arrival_matching(&order_id), APPROVAL_WINDOW) {
                BoundedWaitAnswer::Member(received) => received.payload.approver,
                BoundedWaitAnswer::TimeReached(_reached) => {
                    return Err(OrderError::ApprovalExpired { order_id }.into());
                }
            };
            match ctx.run_step(ShipOrder::step_call(ShipIn { order_id, approver })) {
                Ok(shipment) => Ok(shipment),
                Err(StepError::Failed(never)) => match never {},
                Err(StepError::NotCompleted(failure)) => Err(failure.into()),
            }
        }
    }

    pub struct FulfilBatch;
    #[perennial::workflow]
    impl Graph for FulfilBatch {
        const NAME: &'static str = "wrk01_fulfil_batch";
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

        fn build(g: &mut GraphBuilder, input: Batch) -> GraphEnd<BatchReport> {
            let price = g.task(
                "price",
                PriceBatch::node_call(PriceIn {
                    batch_id: input.batch_id.clone(),
                }),
            );
            let mut orders = Vec::new();
            for order in &input.orders {
                let waits_for = AllOf::new().completed(&price);
                orders.push(g.child_after(
                    format!("order_{}", order.order_id),
                    FulfilOrder::child_call(OrderIn {
                        order: order.clone(),
                        prices: price.value(),
                    }),
                    waits_for,
                ));
            }
            let order_ids = input
                .orders
                .iter()
                .map(|order| order.order_id.clone())
                .collect();
            let outcomes = outcomes_of(&orders);
            let waits_for = AllOf::new().all_ended(&orders);
            let report = g.task_after(
                "report",
                Summarize::node_call(SummaryIn {
                    batch_id: input.batch_id.clone(),
                    order_ids,
                    outcomes,
                }),
                waits_for,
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
            .graph::<FulfilBatch>()
            .blocking_durable_function::<FulfilOrder>()
            .graph::<PackOrder>()
    }

    pub fn fulfil_batch_call(input: Batch) -> GraphCall<Batch, BatchReport> {
        FulfilBatch::call(input)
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
    mixed_worker(&format!("wrk01-{}", mode.name()), ISOLATED_PROCESSES)
}

pub fn fulfil_batch_call(mode: Mode, input: Batch) -> GraphCall<Batch, BatchReport> {
    match mode {
        Mode::Isolated => isolated::fulfil_batch_call(input),
        Mode::SharedAsync => shared_async::fulfil_batch_call(input),
        Mode::SharedThread => shared_thread::fulfil_batch_call(input),
    }
}

pub type FulfilBatchRef = GraphRunRef<Batch, BatchReport>;
pub type FulfilOrderRef = DurableRunRef<OrderIn, Shipment, OrderError>;
pub type PackOrderRef = GraphRunRef<PackIn, Packed>;
pub type PriceTaskRef = TaskRunRef<PriceIn, Prices, PricingError>;
pub type PackItemTaskRef = TaskRunRef<PackItemIn, PackedItem, PackItemError>;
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

pub fn pack_order_ref(id: perennial::WorkflowRunId) -> PackOrderRef {
    isolated::PackOrder::ref_of(id)
}

pub fn price_ref(id: perennial::TaskRunId) -> PriceTaskRef {
    isolated::PriceBatch::ref_of(id)
}

pub fn pack_item_ref(id: perennial::TaskRunId) -> PackItemTaskRef {
    isolated::PackItem::ref_of(id)
}

pub fn reserve_ref(id: perennial::TaskRunId) -> ReserveTaskRef {
    isolated::ReserveStock::ref_of(id)
}

pub fn seal_ref(id: perennial::TaskRunId) -> SealTaskRef {
    isolated::SealBox::ref_of(id)
}

pub fn ship_ref(id: perennial::TaskRunId) -> ShipTaskRef {
    isolated::ShipOrder::ref_of(id)
}

pub fn summarize_ref(id: perennial::TaskRunId) -> SummarizeTaskRef {
    isolated::Summarize::ref_of(id)
}

pub fn fulfil_order_definition() -> DefinitionRef<FulfilOrderRef> {
    isolated::FulfilOrder::definition()
}

pub fn pack_order_definition() -> DefinitionRef<PackOrderRef> {
    isolated::PackOrder::definition()
}

pub fn price_definition() -> DefinitionRef<PriceTaskRef> {
    isolated::PriceBatch::definition()
}

pub fn pack_item_definition() -> DefinitionRef<PackItemTaskRef> {
    isolated::PackItem::definition()
}

pub fn reserve_definition() -> DefinitionRef<ReserveTaskRef> {
    isolated::ReserveStock::definition()
}

pub fn seal_definition() -> DefinitionRef<SealTaskRef> {
    isolated::SealBox::definition()
}

pub fn ship_definition() -> DefinitionRef<ShipTaskRef> {
    isolated::ShipOrder::definition()
}

pub fn summarize_definition() -> DefinitionRef<SummarizeTaskRef> {
    isolated::Summarize::definition()
}
