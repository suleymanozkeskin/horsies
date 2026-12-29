//! Scenario FLT-07: the flagship program on the test runtime.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, BoundedWaitAnswer, CallerTransaction, DatabaseStepSpec,
    DatabaseStepStop, DatabaseStepTask, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, MatchKeyRequired, NoError, NodeOutcome, NodeOutcomeValue, NodeValue,
    PerennialError, Reason, Retry, RunStop, Signal, StepError, Task, TaskRunRef, TaskSpec, Worker,
    WorkflowContext, outcomes_of,
    sets::{GraphChildEndReason, NodeEndReason},
    values_of,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::ledger::{self, BodyAttempt};
use crate::programs::common::{BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, apply, start_only};

pub const DB_ROWS_TABLE: &str = "public.e2e_db_rows";
pub const DB_ROWS_SCHEMA: &str =
    "CREATE TABLE IF NOT EXISTS public.e2e_db_rows (id bigserial PRIMARY KEY, key text NOT NULL)";
pub const APPROVAL_WINDOW: Duration = Duration::from_secs(60 * 60);
pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(3 * 60 * 60);
pub const LOSS_ATTEMPTS: u32 = 2;
pub const PRICE_ATTEMPTS: u32 = 3;
pub const PACK_GATE: &str = "pack";
pub const BATCH_ID: &str = "b1";

pub const APPROVED: Signal<Approved, Infallible, MatchKeyRequired> =
    Signal::new("approved", 4).match_key_required();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Approved {
    pub approver: String,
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowIn {
    pub order_id: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowOut {
    pub order_id: String,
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

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum PricingBusy {
    #[perennial(code = "PRICING_BUSY")]
    Busy { batch_id: String },
}
#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum ItemDamaged {
    #[perennial(code = "ITEM_DAMAGED")]
    Damaged { item: String },
}
#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum OrderError {
    #[perennial(code = "PACK_FAILED")]
    PackFailed { order_id: String },
    #[perennial(code = "APPROVAL_EXPIRED")]
    ApprovalExpired { order_id: String },
}

pub fn report_of(summary: SummaryIn) -> BatchReport {
    let mut shipped = Vec::new();
    let mut failed = Vec::new();
    for (order_id, outcome) in summary.order_ids.into_iter().zip(summary.outcomes) {
        match outcome.into_inner() {
            NodeOutcome::Completed(_) => shipped.push(order_id),
            NodeOutcome::Failed(OrderError::PackFailed { .. }) => {
                failed.push((order_id, "PACK_FAILED".to_owned()));
            }
            NodeOutcome::Failed(OrderError::ApprovalExpired { .. }) => {
                failed.push((order_id, "APPROVAL_EXPIRED".to_owned()));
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

fn loss_retry<E: PerennialError>() -> Retry<E> {
    Retry::fixed(LOSS_ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

pub struct PriceBatch;
#[perennial::task]
impl Task for PriceBatch {
    const NAME: &'static str = "flt07_price_batch";
    type Input = PriceIn;
    type Output = Prices;
    type Error = PricingBusy;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(
            Retry::fixed(PRICE_ATTEMPTS, RETRY_DELAY)
                .on(PricingBusy::PRICING_BUSY)
                .on_built_in(&LOSS_CODES),
        )
    }

    async fn run(attempt: Attempt, value: PriceIn) -> Result<Prices, AttemptStop<PricingBusy>> {
        start_only("price", &value.batch_id, &attempt).await;
        if attempt.number() == 1 {
            return Err(PricingBusy::Busy {
                batch_id: value.batch_id,
            }
            .into());
        }
        apply("price", &value.batch_id, &attempt).await;
        Ok(Prices {
            batch_id: value.batch_id,
            unit_cents: 500,
        })
    }
}

pub struct ReserveStock;
#[perennial::task]
impl Task for ReserveStock {
    const NAME: &'static str = "flt07_reserve_stock";
    type Input = ReserveIn;
    type Output = Reservation;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(loss_retry())
    }

    async fn run(attempt: Attempt, value: ReserveIn) -> Result<Reservation, AttemptStop<NoError>> {
        start_only("reserve", &value.order_id, &attempt).await;
        apply("reserve", &value.order_id, &attempt).await;
        Ok(Reservation {
            order_id: value.order_id,
        })
    }
}

pub struct PackItem;
#[perennial::task]
impl Task for PackItem {
    const NAME: &'static str = "flt07_pack_item";
    type Input = PackItemIn;
    type Output = PackedItem;
    type Error = ItemDamaged;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(loss_retry())
    }

    async fn run(
        attempt: Attempt,
        value: PackItemIn,
    ) -> Result<PackedItem, AttemptStop<ItemDamaged>> {
        let key = format!("{}:{}", value.order_id, value.item);
        start_only("pack", &key, &attempt).await;
        if value.damaged {
            return Err(ItemDamaged::Damaged { item: value.item }.into());
        }
        apply("pack", &key, &attempt).await;
        Ok(PackedItem {
            order_id: value.order_id,
            item: value.item,
        })
    }
}

pub struct SealBox;
#[perennial::task]
impl Task for SealBox {
    const NAME: &'static str = "flt07_seal_box";
    type Input = SealIn;
    type Output = Packed;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(loss_retry())
    }

    async fn run(attempt: Attempt, value: SealIn) -> Result<Packed, AttemptStop<NoError>> {
        start_only("seal", &value.order_id, &attempt).await;
        apply("seal", &value.order_id, &attempt).await;
        Ok(Packed {
            order_id: value.order_id,
            items: value
                .packed
                .into_iter()
                .map(|item| item.into_inner().item)
                .collect(),
        })
    }
}

pub struct ShipOrder;
#[perennial::task]
impl Task for ShipOrder {
    const NAME: &'static str = "flt07_ship_order";
    type Input = ShipIn;
    type Output = Shipment;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(loss_retry())
    }

    async fn run(attempt: Attempt, value: ShipIn) -> Result<Shipment, AttemptStop<NoError>> {
        start_only("ship", &value.order_id, &attempt).await;
        apply("ship", &value.order_id, &attempt).await;
        Ok(Shipment {
            order_id: value.order_id,
            approver: value.approver,
        })
    }
}

pub struct Summarize;
#[perennial::task]
impl Task for Summarize {
    const NAME: &'static str = "flt07_summarize";
    type Input = SummaryIn;
    type Output = BatchReport;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(loss_retry())
    }

    async fn run(attempt: Attempt, value: SummaryIn) -> Result<BatchReport, AttemptStop<NoError>> {
        start_only("summary", &value.batch_id, &attempt).await;
        apply("summary", &value.batch_id, &attempt).await;
        Ok(report_of(value))
    }
}

pub struct RecordOrderRow;
impl DatabaseStepTask for RecordOrderRow {
    const NAME: &'static str = "flt07_record_order_row";
    type Input = RowIn;
    type Output = RowOut;
    type Error = NoError;

    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(BODY_TIMEOUT).retry(Retry::none())
    }

    async fn run(
        tx: &mut CallerTransaction<'_>,
        value: RowIn,
    ) -> Result<RowOut, DatabaseStepStop<NoError>> {
        let facts = BodyAttempt {
            operation_key: "dbstep".to_owned(),
            attempt: 0,
            fencing_token: 0,
        };
        if let Err(error) = ledger::record_start("dbstep", &value.order_id, &facts).await {
            panic!("dbstep {}: the ledger failed: {error}", value.order_id);
        }
        match tx
            .connection()
            .execute(
                &format!("INSERT INTO {DB_ROWS_TABLE} (key) VALUES ($1)"),
                &[value.order_id.as_str().into()],
            )
            .await
        {
            Ok(_rows) => Ok(RowOut {
                order_id: value.order_id,
            }),
            Err(error) => panic!("record_order_row {}: {error:?}", value.order_id),
        }
    }
}

pub struct PackOrder;
#[perennial::workflow]
impl Graph for PackOrder {
    const NAME: &'static str = "flt07_pack_order";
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

    fn build(g: &mut GraphBuilder, value: PackIn) -> GraphEnd<Packed> {
        let mut sound = Vec::new();
        for item in &value.items {
            if value.damaged_item.as_deref() != Some(item.as_str()) {
                sound.push(g.task(
                    format!("pack_{item}"),
                    PackItem::node_call(PackItemIn {
                        order_id: value.order_id.clone(),
                        item: item.clone(),
                        damaged: false,
                    }),
                ));
            }
        }
        let mut damaged = Vec::new();
        for item in &value.items {
            if value.damaged_item.as_deref() == Some(item.as_str()) {
                let call = PackItem::node_call(PackItemIn {
                    order_id: value.order_id.clone(),
                    item: item.clone(),
                    damaged: true,
                });
                let node = if sound.is_empty() {
                    g.task(format!("pack_{item}"), call)
                } else {
                    let join = sound
                        .iter()
                        .fold(AllOf::new(), |join, node| join.completed(node));
                    g.task_after(format!("pack_{item}"), call, join)
                };
                damaged.push(node);
            }
        }
        let mut packs = sound;
        packs.extend(damaged);
        let seal_input = SealIn {
            order_id: value.order_id.clone(),
            packed: values_of(&packs),
        };
        let seal_join = packs
            .iter()
            .fold(AllOf::new(), |join, node| join.completed(node));
        let seal = if packs.is_empty() {
            g.task("seal", SealBox::node_call(seal_input))
        } else {
            g.task_after("seal", SealBox::node_call(seal_input), seal_join)
        };
        g.end(&seal, AllOf::new().completed(&seal))
    }
}

pub struct FulfilOrder;
#[perennial::workflow]
impl DurableFunction for FulfilOrder {
    const NAME: &'static str = "flt07_fulfil_order";
    const VERSION: u16 = 1;
    type Input = OrderIn;
    type Output = Shipment;
    type Error = OrderError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(APPROVED)
    }

    async fn run(ctx: WorkflowContext, value: OrderIn) -> Result<Shipment, RunStop<OrderError>> {
        let order_id = value.order.order_id.clone();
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
            .run_database_step(RecordOrderRow::call(RowIn {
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
                items: value.order.items.clone(),
                damaged_item: value.order.damaged_item.clone(),
            }))
            .await
        {
            Ok(_) => {}
            Err(StepError::NotCompleted(not_completed))
                if matches!(not_completed.reason, GraphChildEndReason::EndJoinNotMet(_)) =>
            {
                return Err(OrderError::PackFailed { order_id }.into());
            }
            Err(failure) => return Err(failure.into()),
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
    const NAME: &'static str = "flt07_fulfil_batch";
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
        let mut orders = Vec::new();
        for order in &batch.orders {
            let input = OrderIn {
                order: order.clone(),
                prices: price.value(),
            };
            orders.push(g.child_after(
                format!("order_{}", order.order_id),
                FulfilOrder::child_call(input),
                AllOf::new().completed(&price),
            ));
        }
        let order_ids = batch
            .orders
            .iter()
            .map(|order| order.order_id.clone())
            .collect();
        let summary = SummaryIn {
            batch_id: batch.batch_id,
            order_ids,
            outcomes: outcomes_of(&orders),
        };
        let ended_join = orders
            .iter()
            .fold(AllOf::new(), |join, node| join.ended(node));
        let report = if orders.is_empty() {
            g.task("report", Summarize::node_call(summary))
        } else {
            g.task_after("report", Summarize::node_call(summary), ended_join)
        };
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
        .database_step_task::<RecordOrderRow>()
        .graph::<FulfilBatch>()
        .durable_function::<FulfilOrder>()
        .graph::<PackOrder>()
}

pub fn worker() -> Worker {
    mixed_worker_seats("flt07", 4, 8)
}

pub fn fulfil_batch_call(batch: Batch) -> GraphCall<Batch, BatchReport> {
    FulfilBatch::call(batch)
}
pub fn fulfil_order_call(input: OrderIn) -> DurableFunctionCall<OrderIn, Shipment, OrderError> {
    FulfilOrder::call(input)
}
pub fn pack_order_call(input: PackIn) -> GraphCall<PackIn, Packed> {
    PackOrder::call(input)
}

pub type FulfilBatchRef = GraphRunRef<Batch, BatchReport>;
pub type FulfilOrderRef = DurableRunRef<OrderIn, Shipment, OrderError>;
pub type PackOrderRef = GraphRunRef<PackIn, Packed>;
pub type PriceTaskRef = TaskRunRef<PriceIn, Prices, PricingBusy>;
pub type PackTaskRef = TaskRunRef<PackItemIn, PackedItem, ItemDamaged>;
pub type SealTaskRef = TaskRunRef<SealIn, Packed, NoError>;
pub type ReserveTaskRef = TaskRunRef<ReserveIn, Reservation, NoError>;
pub type ShipTaskRef = TaskRunRef<ShipIn, Shipment, NoError>;
pub type SummaryTaskRef = TaskRunRef<SummaryIn, BatchReport, NoError>;

pub fn fulfil_batch_ref(id: perennial::WorkflowRunId) -> FulfilBatchRef {
    FulfilBatch::ref_of(id)
}
pub fn fulfil_order_ref(id: perennial::WorkflowRunId) -> FulfilOrderRef {
    FulfilOrder::ref_of(id)
}
pub fn pack_order_ref(id: perennial::WorkflowRunId) -> PackOrderRef {
    PackOrder::ref_of(id)
}
pub fn price_task_ref(id: perennial::TaskRunId) -> PriceTaskRef {
    PriceBatch::ref_of(id)
}
pub fn pack_task_ref(id: perennial::TaskRunId) -> PackTaskRef {
    PackItem::ref_of(id)
}
pub fn seal_task_ref(id: perennial::TaskRunId) -> SealTaskRef {
    SealBox::ref_of(id)
}
pub fn reserve_task_ref(id: perennial::TaskRunId) -> ReserveTaskRef {
    ReserveStock::ref_of(id)
}
pub fn ship_task_ref(id: perennial::TaskRunId) -> ShipTaskRef {
    ShipOrder::ref_of(id)
}
pub fn summary_task_ref(id: perennial::TaskRunId) -> SummaryTaskRef {
    Summarize::ref_of(id)
}
