//! Scenario SIG-04: quote negotiation, replies to signals across a worker kill, no reply, a signal nobody waits for,
//! a full buffer and a payload over the stored value limit.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BoundedWaitAnswer, ChangeOf, Cluster, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, NoError, ReplyAnswer,
    RunStop, Signal, StopRequestAnswer, StoredValueLimit, Task, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, StoppableGateAnswer};
use crate::programs::common::{
    GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply, mixed_worker, start_only,
};
use crate::selection::Mode;

pub const QUOTE_WINDOW: Duration = Duration::from_secs(10 * 60);
pub const STORED_VALUE_LIMIT_BYTES: u64 = 64 * 1024;
pub const CENTS_PER_LETTER: i64 = 100;
pub const ISOLATED_PROCESSES: u32 = 6;

pub const QUOTE: Signal<Quote, Offer> = Signal::new("sig04_quote", 2);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Plan {
    Normal,
    Held,
    EndsUnasked,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SellerIn {
    pub item: String,
    pub plan: Plan,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Offer {
    pub item: String,
    pub cents: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sold {
    pub item: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Quote {
    pub item: String,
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

#[derive(Debug, Clone, PartialEq, Eq, perennial::PerennialError, Serialize, Deserialize)]
pub enum NoOffer {
    #[perennial(code = "NO_OFFER")]
    NoOffer { item: String },
}

pub fn offer_for(item: &str) -> Offer {
    Offer {
        item: item.to_owned(),
        cents: CENTS_PER_LETTER * i64::try_from(item.len()).expect("the item length fits i64"),
    }
}

pub fn gate_name(stage: &str, label: &str) -> String {
    format!("{stage}:{label}")
}

fn stopped(attempt: &Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

fn price_retry() -> perennial::Retry<NoError> {
    perennial::Retry::fixed(2, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

macro_rules! gated_stage {
    ($module:ident, $struct:ident, name = $name:literal, stage = $stage:literal, $execution:expr, retry = $retry:expr) => {
        pub struct $struct;

        #[perennial::task]
        impl Task for $struct {
            const NAME: &'static str = $name;
            type Input = Label;
            type Output = Done;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry($retry)
            }

            async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                let label = value.label;
                start_only($stage, &label, &attempt).await;
                let gate = gate_name($stage, &label);
                match ledger::wait_gate_or_stop(&gate, || stopped(&attempt)).await {
                    Ok(StoppableGateAnswer::Open) => {}
                    Ok(StoppableGateAnswer::Stopped(_)) => {
                        return Ok(Done {
                            stage: $stage.to_owned(),
                            label,
                        });
                    }
                    Ok(StoppableGateAnswer::TimedOut(closed)) => {
                        panic!(
                            "{} {label}: the gate {} was never opened",
                            $stage, closed.gate
                        )
                    }
                    Err(error) => panic!("{} {label}: the ledger failed: {error}", $stage),
                }
                apply($stage, &label, &attempt).await;
                Ok(Done {
                    stage: $stage.to_owned(),
                    label,
                })
            }
        }
    };
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            gated_stage!(
                $module,
                Price,
                name = "sig04_price",
                stage = "price",
                $execution,
                retry = price_retry()
            );
            gated_stage!(
                $module,
                Hold,
                name = "sig04_hold",
                stage = "hold",
                $execution,
                retry = perennial::Retry::none()
            );

            pub struct Seller;

            #[perennial::workflow]
            impl DurableFunction for Seller {
                const NAME: &'static str = "sig04_seller";
                const VERSION: u16 = 1;
                type Input = SellerIn;
                type Output = Sold;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(QUOTE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: SellerIn,
                ) -> Result<Sold, RunStop<NoError>> {
                    let item = Label {
                        label: value.item.clone(),
                    };
                    if value.plan != Plan::Normal {
                        match ctx.run_step(Hold::step_call(item.clone())).await {
                            Ok(_) => {}
                            Err(failure) => return Err(failure.into()),
                        }
                    }
                    if value.plan == Plan::EndsUnasked {
                        return Ok(Sold { item: value.item });
                    }
                    match ctx.wait(QUOTE.arrival(), QUOTE_WINDOW).await {
                        BoundedWaitAnswer::Member(received) => {
                            match ctx.run_step(Price::step_call(item)).await {
                                Ok(_) => {}
                                Err(failure) => return Err(failure.into()),
                            }
                            ctx.reply(&received, offer_for(&value.item)).await;
                        }
                        BoundedWaitAnswer::TimeReached(_) => {
                            return Ok(Sold { item: value.item });
                        }
                    }
                    match ctx.wait(QUOTE.arrival(), QUOTE_WINDOW).await {
                        BoundedWaitAnswer::Member(_) | BoundedWaitAnswer::TimeReached(_) => {
                            Ok(Sold { item: value.item })
                        }
                    }
                }
            }

            pub struct Buyer;

            #[perennial::workflow]
            impl DurableFunction for Buyer {
                const NAME: &'static str = "sig04_buyer";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Offer;
                type Error = NoOffer;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .other_target(Seller::definition())
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Label,
                ) -> Result<Offer, RunStop<NoOffer>> {
                    let seller_run = match ctx
                        .start(Seller::call(SellerIn {
                            item: value.label.clone(),
                            plan: Plan::Normal,
                        }))
                        .await
                    {
                        Ok(started) => started.run,
                        Err(reason) => panic!("buyer start seller: {reason:?}"),
                    };
                    let sent = match ctx
                        .signal(
                            &seller_run,
                            QUOTE.with(Quote {
                                item: value.label.clone(),
                            }),
                        )
                        .await
                    {
                        Ok(signaled) => signaled,
                        Err(reason) => panic!("buyer signal seller: {reason:?}"),
                    };
                    match ctx.wait(ChangeOf::reply(&sent), QUOTE_WINDOW).await {
                        BoundedWaitAnswer::Member(Ok(ReplyAnswer::Replied(offer))) => Ok(offer),
                        _ => Err(NoOffer::NoOffer { item: value.label }.into()),
                    }
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Price>()
                    .task::<Hold>()
                    .durable_function::<Seller>()
                    .durable_function::<Buyer>()
                    .cluster(
                        Cluster::new().stored_value_limit(StoredValueLimit::AtMostBytes(
                            STORED_VALUE_LIMIT_BYTES,
                        )),
                    )
            }

            pub fn seller_call(value: SellerIn) -> DurableFunctionCall<SellerIn, Sold, NoError> {
                Seller::call(value)
            }

            pub fn buyer_call(value: Label) -> DurableFunctionCall<Label, Offer, NoOffer> {
                Buyer::call(value)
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
        Mode::SharedThread => panic!("SIG-04 runs on isolated and shared_async seats"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => {
            mixed_worker(&format!("sig04-{}", mode.name()), ISOLATED_PROCESSES)
        }
        Mode::SharedThread => panic!("SIG-04 runs on isolated and shared_async seats"),
    }
}

pub fn seller_call(mode: Mode, input: SellerIn) -> DurableFunctionCall<SellerIn, Sold, NoError> {
    match mode {
        Mode::Isolated => isolated::seller_call(input),
        Mode::SharedAsync => shared_async::seller_call(input),
        Mode::SharedThread => panic!("SIG-04 runs on isolated and shared_async seats"),
    }
}

pub fn buyer_call(mode: Mode, input: Label) -> DurableFunctionCall<Label, Offer, NoOffer> {
    match mode {
        Mode::Isolated => isolated::buyer_call(input),
        Mode::SharedAsync => shared_async::buyer_call(input),
        Mode::SharedThread => panic!("SIG-04 runs on isolated and shared_async seats"),
    }
}

pub type SellerRef = DurableRunRef<SellerIn, Sold, NoError>;
pub type BuyerRef = DurableRunRef<Label, Offer, NoOffer>;
pub type PriceRef = perennial::TaskRunRef<Label, Done, NoError>;
pub type HoldRef = perennial::TaskRunRef<Label, Done, NoError>;

pub fn seller_ref(id: perennial::WorkflowRunId) -> SellerRef {
    isolated::Seller::ref_of(id)
}

pub fn buyer_ref(id: perennial::WorkflowRunId) -> BuyerRef {
    isolated::Buyer::ref_of(id)
}

pub fn price_ref(id: perennial::TaskRunId) -> PriceRef {
    isolated::Price::ref_of(id)
}

pub fn price_definition() -> perennial::DefinitionRef<PriceRef> {
    isolated::Price::definition()
}
