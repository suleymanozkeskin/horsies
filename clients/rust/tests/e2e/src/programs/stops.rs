//! Scenario MIX-03: a dispatch across the three seat kinds under stops.
//!
//! The graph `dispatch` (wake-ups on isolated seats) has one child node, the durable function `fulfil` (a blocking
//! body: its wake-ups run on a thread seat), and a `report` task. `fulfil` runs the inline step `quote` in the seat
//! of its own wake-up (the step stands at a gate, so the thread wake-up is held), then runs the child graph
//! `pack_order` (wake-ups on async seats; one isolated `pack_item` task per item, each at a gate; an async `seal_box`
//! step), waits for an `approved` signal of its order, and ships through an async step. `blocker` is a shared async
//! task whose first attempt blocks the shared event loop (the blocked-loop event).

use std::convert::Infallible;
use std::time::Duration;

use perennial::blocking;
use perennial::{
    AllOf, Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec,
    BlockingTask, BlockingTaskSpec, BoundedWaitAnswer, BuiltInCode, Definitions, DurableRunRef,
    Execution, Graph, GraphBuilder, GraphCall, GraphEnd, GraphRunRef, GraphSpec, MatchKeyRequired,
    NoError, NodeOutcome, NodeOutcomeValue, NodeValue, PerennialError, Retry, RunStop, Signal,
    Task, TaskRunRef, TaskSpec, Worker,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply,
    apply_blocking, start_only, start_only_blocking, wait_at_gate, wait_at_gate_blocking,
};
use crate::selection::Mode;

pub const QUOTE_GATE: &str = "quote";
pub const PACK_GATE: &str = "pack";
pub const SEAL_GATE: &str = "seal";
pub const APPROVER: &str = "ops";
pub const APPROVAL_WINDOW: Duration = Duration::from_secs(5 * 60);
pub const QUOTE_CENTS: u32 = 1_250;
pub const INLINE_HOLD_TIMEOUT: Duration = Duration::from_secs(50);
pub const ISOLATED_PROCESSES: u32 = 4;
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;
pub const ATTEMPTS: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dispatch {
    pub dispatch_id: String,
    pub items: Vec<String>,
    pub hold_seal: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderIn {
    pub order_id: String,
    pub items: Vec<String>,
    pub hold_seal: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuoteIn {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Quoted {
    pub order_id: String,
    pub cents: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackIn {
    pub order_id: String,
    pub items: Vec<String>,
    pub hold_seal: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackItemIn {
    pub order_id: String,
    pub item: String,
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
    pub hold: bool,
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BlockIn {
    pub order_id: String,
    pub seconds: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Blocked {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum ApprovalExpired {
    #[perennial(code = "APPROVAL_EXPIRED")]
    ApprovalExpired { order_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummaryIn {
    pub dispatch_id: String,
    pub outcome: NodeOutcomeValue<Shipment, ApprovalExpired>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub dispatch_id: String,
    pub shipped: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Approved {
    pub approver: String,
}

pub const APPROVED: Signal<Approved, Infallible, MatchKeyRequired> =
    Signal::new("mix03_approved", 4).match_key_required();

fn loss_retry() -> Retry<NoError> {
    Retry::fixed(ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

fn block_retry() -> Retry<NoError> {
    Retry::fixed(ATTEMPTS, RETRY_DELAY).on_built_in(&[
        BuiltInCode::TaskBlockedEventLoop,
        BuiltInCode::AttemptLostWithWorker,
        BuiltInCode::AttemptCrashedItsChildProcess,
        BuiltInCode::AttemptLostWithSharedChildProcess,
        BuiltInCode::AttemptLostWhenReusedChildProcessDied,
        BuiltInCode::AttemptLostAtWorkerShutdown,
        BuiltInCode::AttemptLostSeatLeaseExpired,
        BuiltInCode::AttemptLostSeatDefect,
        BuiltInCode::AttemptLostSeatStartTimedOut,
        BuiltInCode::AttemptLostSeatStartFailed,
        BuiltInCode::AttemptLostBeforeBodyStart,
        BuiltInCode::AttemptLostAsChildProcessEnded,
        BuiltInCode::NeighbourBlockedLoop,
        BuiltInCode::NeighbourStuck,
    ])
}

pub struct HoldQuote;
#[perennial::task]
impl BlockingTask for HoldQuote {
    const NAME: &'static str = "mix03_hold_quote";
    type Input = QuoteIn;
    type Output = Quoted;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, INLINE_HOLD_TIMEOUT)
    }

    fn run(attempt: blocking::Attempt, input: QuoteIn) -> Result<Quoted, AttemptStop<NoError>> {
        start_only_blocking("quote", &input.order_id, &attempt);
        wait_at_gate_blocking("quote", &input.order_id, QUOTE_GATE);
        apply_blocking("quote", &input.order_id, &attempt);
        Ok(Quoted {
            order_id: input.order_id,
            cents: QUOTE_CENTS,
        })
    }
}

async_effect_task!(
    PackItem,
    name = "mix03_pack_item",
    input = PackItemIn,
    output = PackedItem,
    body = "pack",
    key = |input: &PackItemIn| format!("{}:{}", input.order_id, input.item),
    result = |input: PackItemIn| PackedItem {
        order_id: input.order_id,
        item: input.item,
    },
    gate = Some(PACK_GATE),
    spec = TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT).retry(loss_retry()),
);

pub struct SealBox;
#[perennial::task]
impl Task for SealBox {
    const NAME: &'static str = "mix03_seal_box";
    type Input = SealIn;
    type Output = Packed;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(loss_retry())
    }

    async fn run(attempt: Attempt, input: SealIn) -> Result<Packed, AttemptStop<NoError>> {
        start_only("seal", &input.order_id, &attempt).await;
        if input.hold {
            wait_at_gate("seal", &input.order_id, SEAL_GATE).await;
        }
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

async_effect_task!(
    ShipOrder,
    name = "mix03_ship_order",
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

pub struct Summarize;
#[perennial::task]
impl Task for Summarize {
    const NAME: &'static str = "mix03_summarize";
    type Input = SummaryIn;
    type Output = Report;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: SummaryIn) -> Result<Report, AttemptStop<NoError>> {
        start_only("summary", &input.dispatch_id, &attempt).await;
        apply("summary", &input.dispatch_id, &attempt).await;
        let shipped = matches!(input.outcome.into_inner(), NodeOutcome::Completed(_));
        Ok(Report {
            dispatch_id: input.dispatch_id,
            shipped,
        })
    }
}

pub struct Blocker;
#[perennial::task]
impl Task for Blocker {
    const NAME: &'static str = "mix03_blocker";
    type Input = BlockIn;
    type Output = Blocked;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(block_retry())
    }

    async fn run(attempt: Attempt, input: BlockIn) -> Result<Blocked, AttemptStop<NoError>> {
        start_only("block", &input.order_id, &attempt).await;
        if attempt.number() == 1 {
            std::thread::sleep(Duration::from_secs_f64(input.seconds));
        }
        apply("block", &input.order_id, &attempt).await;
        Ok(Blocked {
            order_id: input.order_id,
        })
    }
}

pub struct PackOrder;
#[perennial::workflow]
impl Graph for PackOrder {
    const NAME: &'static str = "mix03_pack_order";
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
                hold_seal: false,
            },
        )
    }

    fn build(g: &mut GraphBuilder, value: PackIn) -> GraphEnd<Packed> {
        let packs: Vec<_> = value
            .items
            .iter()
            .map(|item| {
                g.task(
                    format!("pack_{item}"),
                    PackItem::node_call(PackItemIn {
                        order_id: value.order_id.clone(),
                        item: item.clone(),
                    }),
                )
            })
            .collect();
        let seal = g.task_after(
            "seal",
            SealBox::node_call(SealIn {
                order_id: value.order_id.clone(),
                packed: perennial::values_of(&packs),
                hold: value.hold_seal,
            }),
            AllOf::new().all_completed(&packs),
        );
        g.end(&seal, AllOf::new().completed(&seal))
    }
}

pub struct Fulfil;
#[perennial::workflow]
impl BlockingDurableFunction for Fulfil {
    const NAME: &'static str = "mix03_fulfil";
    const VERSION: u16 = 1;
    type Input = OrderIn;
    type Output = Shipment;
    type Error = ApprovalExpired;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(APPROVED)
    }

    fn run(
        ctx: blocking::WorkflowContext,
        value: OrderIn,
    ) -> Result<Shipment, RunStop<ApprovalExpired>> {
        match ctx.run_inline_step(HoldQuote::inline_call(QuoteIn {
            order_id: value.order_id.clone(),
        })) {
            Ok(_quoted) => {}
            Err(failure) => return Err(failure.into()),
        }
        match ctx.run_child(PackOrder::child_call(PackIn {
            order_id: value.order_id.clone(),
            items: value.items.clone(),
            hold_seal: value.hold_seal,
        })) {
            Ok(_packed) => {}
            Err(failure) => return Err(failure.into()),
        }
        let approver = match ctx.wait(APPROVED.arrival_matching(&value.order_id), APPROVAL_WINDOW) {
            BoundedWaitAnswer::Member(received) => received.payload.approver,
            BoundedWaitAnswer::TimeReached(_) => {
                return Err(ApprovalExpired::ApprovalExpired {
                    order_id: value.order_id,
                }
                .into());
            }
        };
        match ctx.run_step(ShipOrder::step_call(ShipIn {
            order_id: value.order_id,
            approver,
        })) {
            Ok(shipment) => Ok(shipment),
            Err(failure) => Err(failure.into()),
        }
    }
}

pub struct DispatchOrder;
#[perennial::workflow]
impl Graph for DispatchOrder {
    const NAME: &'static str = "mix03_dispatch";
    const VERSION: u16 = 1;
    type Input = Dispatch;
    type Output = Report;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Isolated,
            WORKFLOW_DEADLINE,
            Dispatch {
                dispatch_id: "check".to_owned(),
                items: vec!["a".to_owned()],
                hold_seal: false,
            },
        )
    }

    fn build(g: &mut GraphBuilder, value: Dispatch) -> GraphEnd<Report> {
        let order = g.child(
            "order",
            Fulfil::child_call(OrderIn {
                order_id: value.dispatch_id.clone(),
                items: value.items,
                hold_seal: value.hold_seal,
            }),
        );
        let report = g.task_after(
            "report",
            Summarize::node_call(SummaryIn {
                dispatch_id: value.dispatch_id,
                outcome: order.outcome(),
            }),
            AllOf::new().ended(&order),
        );
        g.end(&report, AllOf::new().completed(&report))
    }
}

pub fn definitions(_mode: Mode) -> Definitions {
    Definitions::new()
        .blocking_task::<HoldQuote>()
        .task::<PackItem>()
        .task::<SealBox>()
        .task::<ShipOrder>()
        .task::<Summarize>()
        .task::<Blocker>()
        .graph::<DispatchOrder>()
        .blocking_durable_function::<Fulfil>()
        .graph::<PackOrder>()
}

pub fn worker(_mode: Mode) -> Worker {
    mixed_worker_seats("mix03", ISOLATED_PROCESSES, SEATS_PER_SHARED_PROCESS)
}

pub fn dispatch_call(input: Dispatch) -> GraphCall<Dispatch, Report> {
    DispatchOrder::call(input)
}

pub fn blocker_call(input: BlockIn) -> perennial::TaskCall<BlockIn, Blocked, NoError> {
    Blocker::call(input)
}

pub type DispatchRef = GraphRunRef<Dispatch, Report>;
pub type FulfilRef = DurableRunRef<OrderIn, Shipment, ApprovalExpired>;
pub type PackOrderRef = GraphRunRef<PackIn, Packed>;
pub type QuoteRef = TaskRunRef<QuoteIn, Quoted, NoError>;
pub type PackItemRef = TaskRunRef<PackItemIn, PackedItem, NoError>;
pub type SealRef = TaskRunRef<SealIn, Packed, NoError>;
pub type ShipRef = TaskRunRef<ShipIn, Shipment, NoError>;
pub type SummaryRef = TaskRunRef<SummaryIn, Report, NoError>;
pub type BlockerRef = TaskRunRef<BlockIn, Blocked, NoError>;

pub fn dispatch_ref(id: perennial::WorkflowRunId) -> DispatchRef {
    DispatchOrder::ref_of(id)
}

pub fn fulfil_ref(id: perennial::WorkflowRunId) -> FulfilRef {
    Fulfil::ref_of(id)
}

pub fn pack_order_ref(id: perennial::WorkflowRunId) -> PackOrderRef {
    PackOrder::ref_of(id)
}

pub fn quote_ref(id: perennial::TaskRunId) -> QuoteRef {
    HoldQuote::ref_of(id)
}

pub fn pack_item_ref(id: perennial::TaskRunId) -> PackItemRef {
    PackItem::ref_of(id)
}

pub fn seal_ref(id: perennial::TaskRunId) -> SealRef {
    SealBox::ref_of(id)
}

pub fn ship_ref(id: perennial::TaskRunId) -> ShipRef {
    ShipOrder::ref_of(id)
}

pub fn summary_ref(id: perennial::TaskRunId) -> SummaryRef {
    Summarize::ref_of(id)
}

pub fn blocker_ref(id: perennial::TaskRunId) -> BlockerRef {
    Blocker::ref_of(id)
}

pub fn fulfil_definition() -> perennial::DefinitionRef<FulfilRef> {
    Fulfil::definition()
}

pub fn pack_order_definition() -> perennial::DefinitionRef<PackOrderRef> {
    PackOrder::definition()
}
