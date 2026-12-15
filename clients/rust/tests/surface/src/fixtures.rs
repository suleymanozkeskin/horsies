//! Definitions that the mechanism tests and the negative cases use.

use std::convert::Infallible;
use std::time::Duration;

use horsies::NoError;

use horsies::{
    blocking, Attempt, BlockingBody, BlockingDatabaseStepTask, BlockingDurableFunction,
    BlockingTask, CallerConnection, CallerStatementError, CallerTransaction, Cap, DatabaseStepTask,
    DatabaseStepTaskDefinitionSpec, DurableFunction, DurableFunctionDefinitionSpec, EndHook,
    Execution, Graph, GraphBuilder, GraphDefinitionSpec, GraphEnd, HorsiesError, OnStopRequest,
    Patch, PublishedValue, Queue, Retention, Retry, RunEndHookInput, RunLimit, Signal,
    StepEndHookInput, Task, TaskDefinitionSpec, WhenFull, WorkflowContext, WorkflowExecution,
    WorkflowResult, PROCESS_LOSS_CODES,
};
use serde::{Deserialize, Serialize};

pub const QUEUE: Queue = Queue::new("work", 1).cap(Cap::at_most(100));
pub const UNLIMITED_QUEUE: Queue = Queue::new("unlimited", 2).cap(Cap::Unlimited);
pub const LIMIT: RunLimit =
    RunLimit::new("per_account", 2, WhenFull::Refuse).place_reuse_delay(Duration::from_secs(1));
pub const PROGRESS: PublishedValue<u8> = PublishedValue::new("progress");
pub const STAGE: PublishedValue<String> = PublishedValue::new("stage");
pub const RECEIPT_VALUE: PublishedValue<Receipt> = PublishedValue::new("receipt");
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

#[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
pub enum ChargeError {
    #[horsies(code = "CARD_DECLINED")]
    CardDeclined { code: String },
    #[horsies(code = "GATEWAY_TIMEOUT")]
    GatewayTimeout,
}

#[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
pub enum OrderError {
    #[horsies(code = "ORDER_REJECTED")]
    Rejected(String),
}

pub fn execution() -> Execution<horsies::AsyncBody> {
    Execution::shared_async(QUEUE, Duration::from_secs(1))
}

pub fn workflow_execution() -> WorkflowExecution<horsies::AsyncBody> {
    WorkflowExecution::shared_async(QUEUE)
}

pub fn account_of(order: &Order) -> String {
    order.account.clone()
}

/// The caller's driver connection of the tests.
pub struct TestConnection;

impl CallerConnection for TestConnection {
    async fn execute(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        Err(CallerStatementError {
            sqlstate: "08006".to_string(),
            message: statement.to_string(),
        })
    }
    async fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        Ok(Vec::new())
    }
}

/// A blocking driver connection of the tests.
pub struct BlockingTestConnection;

impl blocking::CallerConnection for BlockingTestConnection {
    fn execute(&mut self, statement: &str, params: &[&str]) -> Result<u64, CallerStatementError> {
        Ok(0)
    }
    fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        Ok(Vec::new())
    }
}

/// An async task with declared errors.
pub struct Charge;

impl Task for Charge {
    const NAME: &'static str = "charge";
    type Input = Order;
    type Output = Receipt;
    type Error = ChargeError;
    fn spec() -> TaskDefinitionSpec<Self> {
        let retry = Retry::exponential(3, Duration::from_secs(1), Duration::from_secs(60), 20)
            .on_error(ChargeError::GATEWAY_TIMEOUT)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskDefinitionSpec::new(
            execution(),
            Duration::from_secs(30),
            retry,
            Retention::days(7),
        )
        .publish(PROGRESS)
        .run_limit(LIMIT.per_key("account", account_of))
    }
    async fn run(attempt: Attempt, input: Order) -> Result<Receipt, ChargeError> {
        Err(ChargeError::GatewayTimeout)
    }
}

/// An async task with no declared error, on an isolated execution.
pub struct Notify;

impl Task for Notify {
    const NAME: &'static str = "notify";
    type Input = Nudge;
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        let isolated =
            Execution::isolated(QUEUE, Duration::from_secs(5), OnStopRequest::KillAfterGrace);
        TaskDefinitionSpec::new(
            isolated,
            Duration::from_secs(5),
            Retry::none(),
            Retention::forever(),
        )
        .run_limit(LIMIT.per_creating_run())
    }
    async fn run(attempt: Attempt, input: Nudge) -> Result<(), NoError> {
        Ok(())
    }
}

/// A blocking task on a thread seat.
pub struct Resize;

impl BlockingTask for Resize {
    const NAME: &'static str = "resize";
    type Input = Order;
    type Output = Receipt;
    type Error = ChargeError;
    fn spec() -> TaskDefinitionSpec<Self, BlockingBody> {
        let thread = Execution::shared_thread(QUEUE);
        TaskDefinitionSpec::new_blocking(
            thread,
            Duration::from_secs(5),
            Retry::fixed(2, Duration::from_secs(1)).jitter_pct(10),
            Retention::days(1),
        )
        .publish(PROGRESS)
        .run_limit(LIMIT)
    }
    fn run(attempt: blocking::Attempt, input: Order) -> Result<Receipt, ChargeError> {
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
    type Connection = TestConnection;
    fn spec() -> DatabaseStepTaskDefinitionSpec<Self> {
        DatabaseStepTaskDefinitionSpec::new(Duration::from_secs(5)).retry(Retry::none())
    }
    async fn run(
        tx: &mut CallerTransaction<'_, TestConnection>,
        input: Order,
    ) -> Result<u64, NoError> {
        let _ = tx.connection().query("SELECT 1", &[]).await;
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
    type Connection = BlockingTestConnection;
    fn spec() -> DatabaseStepTaskDefinitionSpec<Self, BlockingBody> {
        DatabaseStepTaskDefinitionSpec::new_blocking(Duration::from_secs(5)).retry(Retry::none())
    }
    fn run(
        tx: &mut blocking::CallerTransaction<'_, BlockingTestConnection>,
        input: Order,
    ) -> Result<u64, NoError> {
        let _ = blocking::CallerConnection::query(tx.connection(), "SELECT 1", &[]);
        Ok(1)
    }
}

/// A run end hook of `Fulfill`.
pub struct FulfillEnded;

impl Task for FulfillEnded {
    const NAME: &'static str = "fulfill_ended";
    type Input = RunEndHookInput<Order, Receipt, OrderError>;
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            execution(),
            Duration::from_secs(5),
            Retry::none(),
            Retention::days(1),
        )
    }
    async fn run(attempt: Attempt, input: Self::Input) -> Result<(), NoError> {
        Ok(())
    }
}

/// A step end hook of a `Charge` step.
pub struct ChargeStepEnded;

impl Task for ChargeStepEnded {
    const NAME: &'static str = "charge_step_ended";
    type Input = StepEndHookInput<Order, Receipt, ChargeError>;
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            execution(),
            Duration::from_secs(5),
            Retry::none(),
            Retention::days(1),
        )
    }
    async fn run(attempt: Attempt, input: Self::Input) -> Result<(), NoError> {
        Ok(())
    }
}

/// A run end hook of `Batch` (a graph: its error type is `NoError`).
pub struct BatchEnded;

impl Task for BatchEnded {
    const NAME: &'static str = "batch_ended";
    type Input = RunEndHookInput<Vec<Order>, Receipt, NoError>;
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            execution(),
            Duration::from_secs(5),
            Retry::none(),
            Retention::days(1),
        )
    }
    async fn run(attempt: Attempt, input: Self::Input) -> Result<(), NoError> {
        Ok(())
    }
}

/// An async durable function.
pub struct Fulfill;

impl DurableFunction for Fulfill {
    const NAME: &'static str = "fulfill";
    const VERSION: u16 = 1;
    type Input = Order;
    type Output = Receipt;
    type Error = OrderError;
    fn spec() -> DurableFunctionDefinitionSpec<Self> {
        DurableFunctionDefinitionSpec::new(
            workflow_execution(),
            Some(Duration::from_secs(3_600)),
            Retention::days(30),
        )
        .signal(APPROVAL)
        .signal(NUDGE)
        .publish(STAGE)
        .end_hook(EndHook::task(
            FulfillEnded::definition(),
            Some(Duration::from_secs(60)),
        ))
        .run_limit(LIMIT.per_key("account", account_of))
        .patch(NEW_PRICING)
        .max_steps_per_segment(500)
        .waits_on(Charge::definition())
    }
    async fn run(ctx: WorkflowContext, input: Order) -> WorkflowResult<Receipt, OrderError> {
        crate::context_calls::workflow_calls(ctx, input).await
    }
}

/// A blocking durable function on thread wake-ups.
pub struct Reconcile;

impl BlockingDurableFunction for Reconcile {
    const NAME: &'static str = "reconcile";
    const VERSION: u16 = 2;
    type Input = Order;
    type Output = Receipt;
    type Error = OrderError;
    fn spec() -> DurableFunctionDefinitionSpec<Self, BlockingBody> {
        let thread = WorkflowExecution::shared_thread(QUEUE);
        DurableFunctionDefinitionSpec::new_blocking(thread, None, Retention::days(30))
            .signal(NUDGE)
            .publish(STAGE)
            .run_limit(LIMIT)
            .patch(NEW_PRICING)
            .max_steps_per_segment(1_000)
            .waits_on(Fulfill::definition())
    }
    fn run(ctx: blocking::WorkflowContext, input: Order) -> WorkflowResult<Receipt, OrderError> {
        crate::blocking_calls::blocking_workflow(ctx, input)
    }
}

/// A graph.
pub struct Batch;

impl Graph for Batch {
    const NAME: &'static str = "batch";
    const VERSION: u16 = 1;
    type Input = Vec<Order>;
    type Output = Receipt;
    fn spec() -> GraphDefinitionSpec<Self> {
        let check = vec![Order {
            account: "a".to_string(),
            cents: 1,
        }];
        GraphDefinitionSpec::new(
            workflow_execution(),
            None,
            Retention::days(1),
            (check, Vec::new()),
        )
        .signal(NUDGE)
        .publish(STAGE)
        .end_hook(EndHook::task(
            BatchEnded::definition(),
            Some(Duration::from_secs(60)),
        ))
        .run_limit(LIMIT)
        .waits_on(Fulfill::definition())
    }
    fn build(g: &mut GraphBuilder, input: Vec<Order>) -> GraphEnd<Receipt> {
        crate::context_calls::build_batch(g, input)
    }
}
