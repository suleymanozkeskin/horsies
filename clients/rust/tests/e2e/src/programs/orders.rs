//! Scenario DUR-01: order fulfilment.
//!
//! Durable function `process_order` reserves stock (a retry on the declared error `INVENTORY_BUSY`), waits for the
//! signal `PaymentConfirmed` of its order or its payment window, replies to the signal with `PaymentAck`, sleeps a
//! cool-off of 6 s, and ships. A carrier that rejects the shipment makes the order release the stock and refund the
//! payment and return the declared error `SHIPPING_FAILED`; a lost ship attempt makes it do the same and return the
//! lost outcome; a payment that never comes releases the stock and returns `PAYMENT_EXPIRED`.

use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, BoundedWaitAnswer, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, MatchKeyRequired, NoError, PerennialError,
    Retry, RunStop, Signal, StepError, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, RETRY_DELAY, WORKFLOW_DEADLINE, apply, apply_blocking,
    mixed_worker, start_only, start_only_blocking, wait_at_gate, wait_at_gate_blocking,
};
use crate::selection::Mode;

/// The payment window of an order that never gets a payment (order C): it expires after it.
pub const PAYMENT_WINDOW: Duration = Duration::from_secs(20);

/// The payment window of an order that is paid: far above the run time of the scenario, so that only the payment ends
/// its wait.
pub const PAID_ORDER_WINDOW: Duration = Duration::from_secs(5 * 60);

/// The sleep between the payment and the shipment.
pub const COOL_OFF: Duration = Duration::from_secs(6);

pub const ISOLATED_PROCESSES: u32 = 2;

/// Attempts of `reserve_stock`: the attempt that meets the busy inventory, and its retry.
pub const RESERVE_ATTEMPTS: u32 = 2;

/// The signal of a payment: its reply is the acknowledgment. Four payments may wait in the buffer of one order.
pub const PAYMENT_CONFIRMED: Signal<PaymentConfirmed, PaymentAck, MatchKeyRequired> =
    Signal::new("dur01_payment_confirmed", 4).match_key_required();

/// The gate that the ship body of an order waits at.
pub fn ship_gate(order_id: &str) -> String {
    format!("ship_{order_id}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderInput {
    pub order_id: String,
    pub inventory_busy_once: bool,
    pub carrier_rejects: bool,
    pub payment_window: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReserveIn {
    pub order_id: String,
    pub busy_once: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reservation {
    pub order_id: String,
}

/// The input of the compensations: the order that they undo.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderKey {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Released {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Refunded {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShipIn {
    pub order_id: String,
    pub carrier_rejects: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shipment {
    pub order_id: String,
}

/// The reply to a payment: when the order recorded it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentAck {
    pub recorded_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentConfirmed {
    pub payment_id: String,
}

/// The declared error of `reserve_stock`.
#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum ReserveError {
    #[perennial(code = "INVENTORY_BUSY")]
    InventoryBusy { order_id: String },
}

/// The declared error of `ship_order`.
#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum ShipError {
    #[perennial(code = "CARRIER_REJECTED")]
    CarrierRejected { order_id: String },
}

/// The declared errors of `process_order`.
#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum OrderError {
    #[perennial(code = "PAYMENT_EXPIRED")]
    PaymentExpired { order_id: String },
    #[perennial(code = "SHIPPING_FAILED")]
    ShippingFailed { order_id: String },
    /// The stock stayed busy through every attempt of `reserve_stock`. The scenario never reaches it: the busy
    /// inventory clears at the second attempt.
    #[perennial(code = "RESERVATION_FAILED")]
    ReservationFailed { order_id: String },
}

fn reserve_retry() -> Retry<ReserveError> {
    Retry::fixed(RESERVE_ATTEMPTS, RETRY_DELAY).on(ReserveError::INVENTORY_BUSY)
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct ReserveStock;

            #[perennial::task]
            impl Task for ReserveStock {
                const NAME: &'static str = "dur01_reserve_stock";
                type Input = ReserveIn;
                type Output = Reservation;
                type Error = ReserveError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT).retry(reserve_retry())
                }

                async fn run(
                    attempt: Attempt,
                    input: ReserveIn,
                ) -> Result<Reservation, AttemptStop<ReserveError>> {
                    start_only("reserve", &input.order_id, &attempt).await;
                    if input.busy_once && attempt.number() == 1 {
                        return Err(ReserveError::InventoryBusy {
                            order_id: input.order_id,
                        }
                        .into());
                    }
                    apply("reserve", &input.order_id, &attempt).await;
                    Ok(Reservation {
                        order_id: input.order_id,
                    })
                }
            }

            async_effect_task!(
                ReleaseStock,
                name = "dur01_release_stock",
                input = OrderKey,
                output = Released,
                body = "release",
                key = |input: &OrderKey| input.order_id.clone(),
                result = |input: OrderKey| Released {
                    order_id: input.order_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );
            async_effect_task!(
                RefundPayment,
                name = "dur01_refund_payment",
                input = OrderKey,
                output = Refunded,
                body = "refund",
                key = |input: &OrderKey| input.order_id.clone(),
                result = |input: OrderKey| Refunded {
                    order_id: input.order_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct ShipOrder;

            #[perennial::task]
            impl Task for ShipOrder {
                const NAME: &'static str = "dur01_ship_order";
                type Input = ShipIn;
                type Output = Shipment;
                type Error = ShipError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: ShipIn,
                ) -> Result<Shipment, AttemptStop<ShipError>> {
                    start_only("ship", &input.order_id, &attempt).await;
                    wait_at_gate("ship", &input.order_id, &ship_gate(&input.order_id)).await;
                    if input.carrier_rejects {
                        return Err(ShipError::CarrierRejected {
                            order_id: input.order_id,
                        }
                        .into());
                    }
                    apply("ship", &input.order_id, &attempt).await;
                    Ok(Shipment {
                        order_id: input.order_id,
                    })
                }
            }

            pub struct ProcessOrder;

            #[perennial::workflow]
            impl DurableFunction for ProcessOrder {
                const NAME: &'static str = "dur01_process_order";
                const VERSION: u16 = 1;
                type Input = OrderInput;
                type Output = Shipment;
                type Error = OrderError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(PAYMENT_CONFIRMED)
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: OrderInput,
                ) -> Result<Shipment, RunStop<OrderError>> {
                    let order = OrderKey {
                        order_id: input.order_id.clone(),
                    };
                    match ctx
                        .run_step(ReserveStock::step_call(ReserveIn {
                            order_id: input.order_id.clone(),
                            busy_once: input.inventory_busy_once,
                        }))
                        .await
                    {
                        Ok(_reservation) => {}
                        Err(StepError::Failed(ReserveError::InventoryBusy { order_id })) => {
                            return Err(OrderError::ReservationFailed { order_id }.into());
                        }
                        Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
                    }
                    match ctx
                        .wait(
                            PAYMENT_CONFIRMED.arrival_matching(&input.order_id),
                            input.payment_window,
                        )
                        .await
                    {
                        BoundedWaitAnswer::Member(received) => {
                            let recorded_at = ctx.now().await;
                            ctx.reply(&received, PaymentAck { recorded_at }).await;
                        }
                        BoundedWaitAnswer::TimeReached(_reached) => {
                            ctx.run_step(ReleaseStock::step_call(order)).await?;
                            return Err(OrderError::PaymentExpired {
                                order_id: input.order_id,
                            }
                            .into());
                        }
                    }
                    ctx.sleep(COOL_OFF).await;
                    let stop = match ctx
                        .run_step(ShipOrder::step_call(ShipIn {
                            order_id: input.order_id.clone(),
                            carrier_rejects: input.carrier_rejects,
                        }))
                        .await
                    {
                        Ok(shipment) => return Ok(shipment),
                        Err(StepError::Failed(ShipError::CarrierRejected { .. })) => {
                            RunStop::Failed(OrderError::ShippingFailed {
                                order_id: input.order_id.clone(),
                            })
                        }
                        Err(StepError::NotCompleted(lost)) => RunStop::from(lost),
                    };
                    ctx.run_step(ReleaseStock::step_call(order.clone())).await?;
                    ctx.run_step(RefundPayment::step_call(order)).await?;
                    Err(stop)
                }
            }

            pub struct OpenStep;

            #[perennial::task]
            impl Task for OpenStep {
                const NAME: &'static str = "dur01_open_step";
                type Input = OrderKey;
                type Output = Released;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: OrderKey,
                ) -> Result<Released, AttemptStop<NoError>> {
                    use crate::ledger::{self, StoppableGateAnswer};
                    use perennial::{StopCause, StopRequestAnswer};

                    start_only("open_step", &input.order_id, &attempt).await;
                    let gate = format!("open_step:{}", input.order_id);
                    let closed = ledger::wait_gate_or_stop(&gate, || {
                        matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
                    })
                    .await
                    .unwrap_or_else(|error| panic!("open_step wait gate {gate}: {error}"));
                    match closed {
                        StoppableGateAnswer::Open => {
                            apply("open_step", &input.order_id, &attempt).await;
                            Ok(Released {
                                order_id: input.order_id,
                            })
                        }
                        StoppableGateAnswer::Stopped(_) => {
                            let cause = match attempt.stop_request() {
                                StopRequestAnswer::StopRequested(req) => match req.cause {
                                    StopCause::WorkflowRunEnding => "WORKFLOW_RUN_ENDING",
                                    other => panic!("unexpected stop cause {other:?}"),
                                },
                                StopRequestAnswer::NoStopRequest => "NONE",
                            };
                            apply(
                                "open_step_stop",
                                &format!("{}:{cause}", input.order_id),
                                &attempt,
                            )
                            .await;
                            Ok(Released {
                                order_id: input.order_id,
                            })
                        }
                        StoppableGateAnswer::TimedOut(closed) => {
                            panic!("open_step {}: gate {closed:?} timed out", input.order_id)
                        }
                    }
                }
            }

            pub struct ErrAfterStart;

            #[perennial::workflow]
            impl DurableFunction for ErrAfterStart {
                const NAME: &'static str = "dur01_err_after_start";
                const VERSION: u16 = 1;
                type Input = OrderKey;
                type Output = Shipment;
                type Error = OrderError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(PAYMENT_CONFIRMED)
                        .other_target(OpenStep::definition())
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: OrderKey,
                ) -> Result<Shipment, RunStop<OrderError>> {
                    let _pending = ctx.start_step(OpenStep::step_call(input.clone())).await;
                    match ctx
                        .wait(
                            PAYMENT_CONFIRMED.arrival_matching(&input.order_id),
                            PAID_ORDER_WINDOW,
                        )
                        .await
                    {
                        BoundedWaitAnswer::Member(_received) => Err(OrderError::ShippingFailed {
                            order_id: input.order_id,
                        }
                        .into()),
                        BoundedWaitAnswer::TimeReached(_reached) => {
                            panic!("err_after_start {}: signal never arrived", input.order_id)
                        }
                    }
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<ReserveStock>()
                    .task::<ReleaseStock>()
                    .task::<RefundPayment>()
                    .task::<ShipOrder>()
                    .task::<OpenStep>()
                    .durable_function::<ProcessOrder>()
                    .durable_function::<ErrAfterStart>()
            }

            pub fn err_after_start_call(
                input: OrderKey,
            ) -> DurableFunctionCall<OrderKey, Shipment, OrderError> {
                ErrAfterStart::call(input)
            }

            pub fn process_call(
                input: OrderInput,
            ) -> DurableFunctionCall<OrderInput, Shipment, OrderError> {
                ProcessOrder::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

/// The blocking program: the same tasks and durable function on the thread seats.
pub mod shared_thread {
    use super::*;

    pub struct ReserveStock;

    #[perennial::task]
    impl BlockingTask for ReserveStock {
        const NAME: &'static str = "dur01_reserve_stock";
        type Input = ReserveIn;
        type Output = Reservation;
        type Error = ReserveError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(reserve_retry())
        }

        fn run(
            attempt: blocking::Attempt,
            input: ReserveIn,
        ) -> Result<Reservation, AttemptStop<ReserveError>> {
            start_only_blocking("reserve", &input.order_id, &attempt);
            if input.busy_once && attempt.number() == 1 {
                return Err(ReserveError::InventoryBusy {
                    order_id: input.order_id,
                }
                .into());
            }
            apply_blocking("reserve", &input.order_id, &attempt);
            Ok(Reservation {
                order_id: input.order_id,
            })
        }
    }

    blocking_effect_task!(
        ReleaseStock,
        name = "dur01_release_stock",
        input = OrderKey,
        output = Released,
        body = "release",
        key = |input: &OrderKey| input.order_id.clone(),
        result = |input: OrderKey| Released {
            order_id: input.order_id
        },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );
    blocking_effect_task!(
        RefundPayment,
        name = "dur01_refund_payment",
        input = OrderKey,
        output = Refunded,
        body = "refund",
        key = |input: &OrderKey| input.order_id.clone(),
        result = |input: OrderKey| Refunded {
            order_id: input.order_id
        },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    pub struct ShipOrder;

    #[perennial::task]
    impl BlockingTask for ShipOrder {
        const NAME: &'static str = "dur01_ship_order";
        type Input = ShipIn;
        type Output = Shipment;
        type Error = ShipError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            input: ShipIn,
        ) -> Result<Shipment, AttemptStop<ShipError>> {
            start_only_blocking("ship", &input.order_id, &attempt);
            wait_at_gate_blocking("ship", &input.order_id, &ship_gate(&input.order_id));
            if input.carrier_rejects {
                return Err(ShipError::CarrierRejected {
                    order_id: input.order_id,
                }
                .into());
            }
            apply_blocking("ship", &input.order_id, &attempt);
            Ok(Shipment {
                order_id: input.order_id,
            })
        }
    }

    pub struct ProcessOrder;

    #[perennial::workflow]
    impl BlockingDurableFunction for ProcessOrder {
        const NAME: &'static str = "dur01_process_order";
        const VERSION: u16 = 1;
        type Input = OrderInput;
        type Output = Shipment;
        type Error = OrderError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                .signal(PAYMENT_CONFIRMED)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            input: OrderInput,
        ) -> Result<Shipment, RunStop<OrderError>> {
            let order = OrderKey {
                order_id: input.order_id.clone(),
            };
            match ctx.run_step(ReserveStock::step_call(ReserveIn {
                order_id: input.order_id.clone(),
                busy_once: input.inventory_busy_once,
            })) {
                Ok(_reservation) => {}
                Err(StepError::Failed(ReserveError::InventoryBusy { order_id })) => {
                    return Err(OrderError::ReservationFailed { order_id }.into());
                }
                Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
            }
            match ctx.wait(
                PAYMENT_CONFIRMED.arrival_matching(&input.order_id),
                input.payment_window,
            ) {
                BoundedWaitAnswer::Member(received) => {
                    let recorded_at = ctx.now();
                    ctx.reply(&received, PaymentAck { recorded_at });
                }
                BoundedWaitAnswer::TimeReached(_reached) => {
                    ctx.run_step(ReleaseStock::step_call(order))?;
                    return Err(OrderError::PaymentExpired {
                        order_id: input.order_id,
                    }
                    .into());
                }
            }
            ctx.sleep(COOL_OFF);
            let stop = match ctx.run_step(ShipOrder::step_call(ShipIn {
                order_id: input.order_id.clone(),
                carrier_rejects: input.carrier_rejects,
            })) {
                Ok(shipment) => return Ok(shipment),
                Err(StepError::Failed(ShipError::CarrierRejected { .. })) => {
                    RunStop::Failed(OrderError::ShippingFailed {
                        order_id: input.order_id.clone(),
                    })
                }
                Err(StepError::NotCompleted(lost)) => RunStop::from(lost),
            };
            ctx.run_step(ReleaseStock::step_call(order.clone()))?;
            ctx.run_step(RefundPayment::step_call(order))?;
            Err(stop)
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<ReserveStock>()
            .blocking_task::<ReleaseStock>()
            .blocking_task::<RefundPayment>()
            .blocking_task::<ShipOrder>()
            .blocking_durable_function::<ProcessOrder>()
    }

    pub fn process_call(
        input: OrderInput,
    ) -> DurableFunctionCall<OrderInput, Shipment, OrderError> {
        ProcessOrder::call(input)
    }
}

/// The definitions of a worker and of the producer of the scenario, on the seats of `mode`.
pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => shared_thread::definitions(),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker(&format!("dur01-{}", mode.name()), ISOLATED_PROCESSES)
}

/// The call of the run that returns `Err` while its started step is open.
pub fn err_after_start_call(
    mode: Mode,
    input: OrderKey,
) -> DurableFunctionCall<OrderKey, Shipment, OrderError> {
    match mode {
        Mode::Isolated => isolated::err_after_start_call(input),
        Mode::SharedAsync => shared_async::err_after_start_call(input),
        Mode::SharedThread => panic!("err_after_start is async-only"),
    }
}

/// The task run of the step that the `Err` return leaves open.
pub fn open_step_ref(id: perennial::TaskRunId) -> TaskRunRef<OrderKey, Released, NoError> {
    shared_async::OpenStep::ref_of(id)
}

/// The call that starts an order.
pub fn process_call(
    mode: Mode,
    input: OrderInput,
) -> DurableFunctionCall<OrderInput, Shipment, OrderError> {
    match mode {
        Mode::Isolated => isolated::process_call(input),
        Mode::SharedAsync => shared_async::process_call(input),
        Mode::SharedThread => shared_thread::process_call(input),
    }
}

// The refs of the runs of the scenario (a ref names a definition by name and version, so it reads the runs of every mode).

pub type OrderRunRef = DurableRunRef<OrderInput, Shipment, OrderError>;
pub type ReserveTaskRef = TaskRunRef<ReserveIn, Reservation, ReserveError>;
pub type ReleaseTaskRef = TaskRunRef<OrderKey, Released, NoError>;
pub type RefundTaskRef = TaskRunRef<OrderKey, Refunded, NoError>;
pub type ShipTaskRef = TaskRunRef<ShipIn, Shipment, ShipError>;

/// The definition of `ship_order`, for the read of a step of an order.
pub fn ship_definition() -> perennial::DefinitionRef<ShipTaskRef> {
    isolated::ShipOrder::definition()
}

pub fn order_ref(id: perennial::WorkflowRunId) -> OrderRunRef {
    isolated::ProcessOrder::ref_of(id)
}

pub fn reserve_task_ref(id: perennial::TaskRunId) -> ReserveTaskRef {
    isolated::ReserveStock::ref_of(id)
}

pub fn release_task_ref(id: perennial::TaskRunId) -> ReleaseTaskRef {
    isolated::ReleaseStock::ref_of(id)
}

pub fn refund_task_ref(id: perennial::TaskRunId) -> RefundTaskRef {
    isolated::RefundPayment::ref_of(id)
}

pub fn ship_task_ref(id: perennial::TaskRunId) -> ShipTaskRef {
    isolated::ShipOrder::ref_of(id)
}
