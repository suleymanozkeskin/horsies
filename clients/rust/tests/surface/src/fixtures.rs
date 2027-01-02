//! The definitions that the negative cases use. With no feature on, this crate must compile with no error and no
//! warning: it is the control of every case.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BlockingDatabaseStepSpec, BlockingDatabaseStepTask, BlockingTask,
    BlockingTaskSpec, CallerConnection, CallerStatementError, CallerTransaction, Cap,
    DatabaseStepSpec, DatabaseStepStop, DatabaseStepTask, DriverFailureCause, DurableFunction,
    DurableFunctionSpec, EndHook, Execution, Graph, GraphBuilder, GraphEnd, GraphRunEndHookInput,
    GraphSpec, NoError, OnStopRequest, OutputLimit, PROCESS_LOSS_CODES, Patch, PerennialError,
    PlaceReuseDelay, PublishedValue, Queue, Retention, Retry, RunEndHookInput, RunLimit, RunStop,
    SendOutcome, Signal, StepEndHookInput, Task, TaskSpec, WhenFull, WorkflowContext, blocking,
};
use serde::{Deserialize, Serialize};

pub const QUEUE: Queue = Queue::new("work", 1).cap(Cap::AtMost(100));
pub const LIMIT: RunLimit = RunLimit::new("per_account", 2, WhenFull::Refuse)
    .place_reuse_delay(PlaceReuseDelay::FromTake(Duration::from_secs(1)));
pub const PROGRESS: PublishedValue<u8> = PublishedValue::new("progress");
pub const STAGE: PublishedValue<String> = PublishedValue::new("stage");
pub const NEW_PRICING: Patch = Patch::new("new_pricing");

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Order {
    pub account: String,
    pub cents: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Receipt {
    pub id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Approval {
    pub approved: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Ack {
    pub accepted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Nudge {
    pub text: String,
}

/// A signal with a reply.
pub const APPROVAL: Signal<Approval, Ack> = Signal::new("approval", 10);
/// A signal with no reply.
pub const NUDGE: Signal<Nudge, Infallible> = Signal::new("nudge", 10);
/// A signal with a reply whose sends and waits each give a match key.
pub const APPROVAL_OF_ORDER: Signal<Approval, Ack, perennial::MatchKeyRequired> =
    Signal::new("approval_of_order", 10).match_key_required();
/// A signal with no reply whose sends and waits each give a match key.
pub const NUDGE_OF_BATCH: Signal<Nudge, Infallible, perennial::MatchKeyRequired> =
    Signal::new("nudge_of_batch", 10).match_key_required();

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum ChargeError {
    #[perennial(code = "CARD_DECLINED")]
    CardDeclined { code: String },
    #[perennial(code = "GATEWAY_TIMEOUT")]
    GatewayTimeout,
}

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum OrderError {
    #[perennial(code = "ORDER_REJECTED")]
    Rejected(String),
}

/// The caller's driver connection of the cases.
pub struct TestConnection;

impl CallerConnection for TestConnection {
    async fn execute(
        &mut self,
        statement: &str,
        _params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        Err(CallerStatementError {
            cause: DriverFailureCause::ConnectionLost,
            message: statement.to_string(),
        })
    }
    async fn query(
        &mut self,
        _statement: &str,
        _params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        Ok(Vec::new())
    }
}

/// An async task with declared errors and a keyed run limit.
pub struct Charge;

#[perennial::task]
impl Task for Charge {
    const NAME: &'static str = "charge";
    type Input = Order;
    type Output = Receipt;
    type Error = ChargeError;
    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(3, Duration::from_secs(1), Duration::from_secs(60))
            .jitter_pct(20)
            .on(ChargeError::GATEWAY_TIMEOUT)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(QUEUE)
            .retry(retry)
            .retention(Retention::days(7))
            .publish(PROGRESS)
            .run_limit(LIMIT.per_key("account"))
    }
    async fn run(_attempt: Attempt, _input: Order) -> Result<Receipt, AttemptStop<ChargeError>> {
        Err(ChargeError::GatewayTimeout.into())
    }
}

/// A task whose declared error is the error of [`Fulfill`].
pub struct Approve;

#[perennial::task]
impl Task for Approve {
    const NAME: &'static str = "approve";
    type Input = Order;
    type Output = Receipt;
    type Error = OrderError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }
    async fn run(_attempt: Attempt, input: Order) -> Result<Receipt, AttemptStop<OrderError>> {
        Err(OrderError::Rejected(input.account).into())
    }
}

/// `?` passes up the failure of a step and of a child that declare the error of the run, and of a step with no declared
/// error.
pub async fn failures_passed_up(
    ctx: &WorkflowContext,
    order: Order,
) -> Result<Receipt, RunStop<OrderError>> {
    let _approved: Receipt = ctx.run_step(Approve::step_call(order.clone())).await?;
    let _rows: u64 = ctx.run_database_step(Ledger::call(order.clone())).await?;
    let fulfilled: Receipt = ctx.run_child(Fulfill::child_call(order)).await?;
    Ok(fulfilled)
}

/// An async task with no declared error, on an isolated child process.
pub struct Notify;

#[perennial::task]
impl Task for Notify {
    const NAME: &'static str = "notify";
    type Input = Nudge;
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(5))
            .output_limit(OutputLimit::AtMostBytes(1 << 20))
            .queue(QUEUE)
            .on_stop_request(OnStopRequest::KillAfterGrace)
            .retention(Retention::forever())
            .run_limit(LIMIT.per_creating_run())
    }
    async fn run(attempt: Attempt, input: Nudge) -> Result<(), AttemptStop<NoError>> {
        // `?` returns the failed outcome of an attempt read (the attempt fails with FailedOutcomeReturned).
        let _progress = attempt.read_published(PROGRESS).await?;
        // A write gives a flat outcome enum: `?` does not compile on it, and a `match` names `MaybeSent`.
        match attempt.app().send(Notify::call(input)).await {
            SendOutcome::Sent(_sent) => Ok(()),
            SendOutcome::NotSent(reason) => Err(reason.into()),
            SendOutcome::MaybeSent(maybe) => {
                // A send with no key is repaired by `repeat` with the same run id, never by a retry of the body.
                let _repaired = attempt.app().repeat(maybe).await;
                Ok(())
            }
        }
    }
}

/// A blocking task on a thread seat.
pub struct Resize;

#[perennial::task]
impl BlockingTask for Resize {
    const NAME: &'static str = "resize";
    type Input = Order;
    type Output = Receipt;
    type Error = ChargeError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(5))
            .queue(QUEUE)
            .retry(
                Retry::fixed(2, Duration::from_secs(1))
                    .jitter_pct(10)
                    .on(ChargeError::GATEWAY_TIMEOUT),
            )
            .publish(PROGRESS)
            .run_limit(LIMIT)
            .output_limit(OutputLimit::Unlimited)
    }
    fn run(_attempt: blocking::Attempt, input: Order) -> Result<Receipt, AttemptStop<ChargeError>> {
        Ok(Receipt { id: input.account })
    }
}

/// A database step task.
pub struct Ledger;

impl DatabaseStepTask for Ledger {
    const NAME: &'static str = "ledger";
    type Input = Order;
    type Output = u64;
    type Error = NoError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(5))
    }
    async fn run(
        tx: &mut CallerTransaction<'_>,
        _input: Order,
    ) -> Result<u64, DatabaseStepStop<NoError>> {
        let _ = tx.connection().execute("SELECT 1", &[]).await;
        Ok(1)
    }
}

/// A database step task with a blocking body.
pub struct BlockingLedger;

impl BlockingDatabaseStepTask for BlockingLedger {
    const NAME: &'static str = "blocking_ledger";
    type Input = Order;
    type Output = u64;
    type Error = NoError;
    fn spec() -> BlockingDatabaseStepSpec<Self> {
        BlockingDatabaseStepSpec::new(Duration::from_secs(5))
    }
    fn run(
        tx: &mut blocking::CallerTransaction<'_>,
        _input: Order,
    ) -> Result<u64, DatabaseStepStop<NoError>> {
        let _ = tx.connection().execute("SELECT 1", &[]);
        Ok(1)
    }
}

/// A run end hook of `Fulfill`.
pub struct FulfillEnded;

#[perennial::task]
impl Task for FulfillEnded {
    const NAME: &'static str = "fulfill_ended";
    type Input = RunEndHookInput<Order, Receipt, OrderError>;
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(5))
    }
    async fn run(_attempt: Attempt, _input: Self::Input) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

/// A step end hook of a `Charge` step.
pub struct ChargeStepEnded;

#[perennial::task]
impl Task for ChargeStepEnded {
    const NAME: &'static str = "charge_step_ended";
    type Input = StepEndHookInput<Order, Receipt, ChargeError>;
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(5))
    }
    async fn run(_attempt: Attempt, _input: Self::Input) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

/// A run end hook of `Batch` (a graph).
pub struct BatchEnded;

#[perennial::task]
impl Task for BatchEnded {
    const NAME: &'static str = "batch_ended";
    type Input = GraphRunEndHookInput<Vec<Order>, Receipt>;
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(5))
    }
    async fn run(_attempt: Attempt, _input: Self::Input) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

/// An async durable function.
pub struct Fulfill;

#[perennial::workflow]
impl DurableFunction for Fulfill {
    const NAME: &'static str = "fulfill";
    const VERSION: u16 = 1;
    type Input = Order;
    type Output = Receipt;
    type Error = OrderError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(3_600))
            .queue(QUEUE)
            .retention(Retention::days(30))
            .signal(APPROVAL)
            .signal(APPROVAL_OF_ORDER)
            .signal(NUDGE)
            .publish(STAGE)
            .end_hook(EndHook::task(
                FulfillEnded::definition(),
                Some(Duration::from_secs(60)),
            ))
            .run_limit(LIMIT.per_key("account"))
            .patch(NEW_PRICING)
            .max_steps_per_segment(500)
            .other_target(Charge::definition())
    }
    async fn run(ctx: WorkflowContext, input: Order) -> Result<Receipt, RunStop<OrderError>> {
        match ctx.run_step(Charge::step_call(input)).await {
            Ok(receipt) => Ok(receipt),
            Err(perennial::StepError::Failed(ChargeError::CardDeclined { code })) => {
                Err(OrderError::Rejected(code).into())
            }
            Err(perennial::StepError::Failed(ChargeError::GatewayTimeout)) => {
                Err(OrderError::Rejected("gateway".to_string()).into())
            }
            Err(perennial::StepError::NotCompleted(failure)) => Err(failure.into()),
        }
    }
}

/// A graph.
pub struct Batch;

#[perennial::workflow]
impl Graph for Batch {
    const NAME: &'static str = "batch";
    const VERSION: u16 = 1;
    type Input = Vec<Order>;
    type Output = Receipt;
    fn spec() -> GraphSpec<Self> {
        let check = vec![Order {
            account: "a".to_string(),
            cents: 1,
        }];
        GraphSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline, check)
            .signal(NUDGE)
            .signal(NUDGE_OF_BATCH)
            .publish(STAGE)
            .end_hook(EndHook::task(
                BatchEnded::definition(),
                Some(Duration::from_secs(60)),
            ))
            .run_limit(LIMIT)
            .other_target(Fulfill::definition())
    }
    fn build(g: &mut GraphBuilder, input: Vec<Order>) -> GraphEnd<Receipt> {
        let first = Order {
            account: input.len().to_string(),
            cents: 0,
        };
        let node = g.task("charge", Charge::node_call(first));
        g.end(&node, perennial::AllOf::new().completed(&node))
    }
}

/// Controls of the negative cases, compiled with no feature.
pub mod controls {
    use super::*;
    use perennial::{
        AttemptEnd, AttemptFacts, KeyedSendOutcome, Once, OpenStepRun, RunId, StepFacts, StepRun,
        StepStateCode,
    };

    /// Control of t35: the Maybe of a KEYED send converts into `AttemptStop` (the same call again is safe), and so
    /// does the reason of a `NotSent`. A body may return both.
    pub async fn keyed_maybe_is_returnable(
        attempt: &Attempt,
        order: Order,
    ) -> Result<(), AttemptStop<NoError>> {
        let key = Once::keep("k", Duration::from_secs(60));
        match attempt.app().send_keyed(Charge::call(order), key).await {
            KeyedSendOutcome::Sent(_)
            | KeyedSendOutcome::AlreadySent(_)
            | KeyedSendOutcome::KeyConflict(_) => Ok(()),
            KeyedSendOutcome::NotSent(reason) => Err(reason.into()),
            KeyedSendOutcome::MaybeKeyedSent(maybe) => Err(maybe.into()),
        }
    }

    /// Control of t37: the run of an ended step is read after a match, and the state word of an ended step comes from
    /// its end.
    pub fn run_of_an_ended_step(step: &StepFacts) -> Option<(&RunId, StepStateCode)> {
        match step {
            StepFacts::Ended(ended) => match &ended.run {
                StepRun::StepHasRun(made) => Some((&made.run_id, step.state())),
                StepRun::StepHasNoRun => None,
            },
            StepFacts::Open(_) | StepFacts::Skipped(_) | StepFacts::KeptRunning(_) => None,
        }
    }

    /// Control of t39: the end of an attempt is read only from an ended attempt.
    pub fn end_of_an_attempt(attempt: &AttemptFacts) -> Option<AttemptEnd> {
        match attempt {
            AttemptFacts::Open(_) | AttemptFacts::ReleasedAtDrain(_) => None,
            AttemptFacts::Ended(ended) => Some(ended.end.clone()),
        }
    }

    /// Control of t38: the run of an open step is read after a match.
    pub fn run_of_an_open_step(run: &OpenStepRun) -> Option<&RunId> {
        match run {
            OpenStepRun::StepHasRun(made) => Some(&made.run_id),
            OpenStepRun::StepHasNoRun | OpenStepRun::StepRunNotMadeYet => None,
        }
    }
}
