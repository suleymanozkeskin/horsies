//! Scenario TXN-02: the storefront on its own database, relayed by poll and by LISTEN.
//!
//! The definitions: the durable function `checkout` runs the step `checkout_step` and returns `Done`; the durable
//! function `cart_session` waits for one `GoSignal` of its cart and returns its note; the task `email` records the
//! effect `email`. Every body writes its ledger effect under the cart id.
//!
//! The worker reads the app database URL from `PERENNIAL_APP_DATABASE_URL` and the relay wake from
//! `PERENNIAL_E2E_STOREFRONT_WAKE`: `poll`, `listen` (on the database URL) or `listen_on_session_url` (on the URL in
//! `PERENNIAL_APP_DATABASE_SESSION_URL`). The Python client selected the relay wake by the worker locator; the Rust
//! selection has one program variant, so the environment names it.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    AppDatabase, Attempt, AttemptStop, BoundedWaitAnswer, Client, Config, Database, Definitions,
    DurableFunction, DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution,
    InvalidConfig, MatchKeyRequired, NoError, RelayWake, RunStop, SharedAsyncProcesses,
    SharedProcessSpec, Signal, StepError, Task, TaskCall, TaskRunRef, TaskSpec, Worker,
    WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only};
use crate::selection::{Mode, Selection};

pub const SALES_DATABASE: &str = "sales";
pub const SESSION_WINDOW: Duration = Duration::from_secs(5 * 60);
pub const APP_DATABASE_URL_VARIABLE: &str = "PERENNIAL_APP_DATABASE_URL";
pub const WAKE_VARIABLE: &str = "PERENNIAL_E2E_STOREFRONT_WAKE";
pub const SESSION_URL_VARIABLE: &str = "PERENNIAL_APP_DATABASE_SESSION_URL";
pub const POLL_EVERY: Duration = Duration::from_millis(200);

/// The signal of a cart session: two signals may wait in the buffer of one cart.
pub const GO_SIGNAL: Signal<GoSignal, Infallible, MatchKeyRequired> =
    Signal::new("txn02_go", 2).match_key_required();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartRef {
    pub cart_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub effect: String,
    pub cart_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GoSignal {
    pub note: String,
}

pub struct CheckoutStep;
#[perennial::task]
impl Task for CheckoutStep {
    const NAME: &'static str = "txn02_checkout_step";
    type Input = CartRef;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: CartRef) -> Result<Done, AttemptStop<NoError>> {
        start_only("checkout_step", &input.cart_id, &attempt).await;
        apply("checkout", &input.cart_id, &attempt).await;
        Ok(Done {
            effect: "checkout".to_owned(),
            cart_id: input.cart_id,
        })
    }
}

pub struct Email;
#[perennial::task]
impl Task for Email {
    const NAME: &'static str = "txn02_email";
    type Input = CartRef;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: CartRef) -> Result<Done, AttemptStop<NoError>> {
        start_only("email", &input.cart_id, &attempt).await;
        apply("email", &input.cart_id, &attempt).await;
        Ok(Done {
            effect: "email".to_owned(),
            cart_id: input.cart_id,
        })
    }
}

pub struct Checkout;
#[perennial::workflow]
impl DurableFunction for Checkout {
    const NAME: &'static str = "txn02_checkout";
    const VERSION: u16 = 1;
    type Input = CartRef;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, input: CartRef) -> Result<Done, RunStop<NoError>> {
        match ctx.run_step(CheckoutStep::step_call(input)).await {
            Ok(done) => Ok(done),
            Err(StepError::Failed(never)) => match never {},
            Err(StepError::NotCompleted(failure)) => Err(failure.into()),
        }
    }
}

pub struct CartSession;
#[perennial::workflow]
impl DurableFunction for CartSession {
    const NAME: &'static str = "txn02_cart_session";
    const VERSION: u16 = 1;
    type Input = CartRef;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(GO_SIGNAL)
    }

    async fn run(ctx: WorkflowContext, input: CartRef) -> Result<String, RunStop<NoError>> {
        match ctx
            .wait(GO_SIGNAL.arrival_matching(&input.cart_id), SESSION_WINDOW)
            .await
        {
            BoundedWaitAnswer::Member(received) => Ok(received.payload.note),
            BoundedWaitAnswer::TimeReached(_reached) => {
                panic!("{}: no GoSignal within the bound", input.cart_id)
            }
        }
    }
}

fn definitions_inner() -> Definitions {
    Definitions::new()
        .task::<CheckoutStep>()
        .task::<Email>()
        .durable_function::<Checkout>()
        .durable_function::<CartSession>()
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => definitions_inner(),
        Mode::Isolated | Mode::SharedThread => {
            panic!("TXN-02 runs on shared async seats")
        }
    }
}

fn base_worker(name: &str) -> Worker {
    let spec = SharedProcessSpec {
        count: 1,
        seats_per_process: 4,
        max_drain_time: MAX_DRAIN_TIME,
    };
    Worker::new(name)
        .shared_async(SharedAsyncProcesses::new(spec))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

/// The relay wake that `PERENNIAL_E2E_STOREFRONT_WAKE` names; a worker with no wake name polls.
fn relay_wake_from_env() -> RelayWake {
    match std::env::var(WAKE_VARIABLE).as_deref() {
        Ok("listen") => RelayWake::ListenOnDatabaseUrl,
        Ok("listen_on_session_url") => match std::env::var(SESSION_URL_VARIABLE) {
            Ok(url) if !url.is_empty() => RelayWake::ListenOnSessionUrl(url),
            Ok(_) | Err(_) => panic!("{SESSION_URL_VARIABLE} is not set in this process"),
        },
        Ok(_) | Err(_) => RelayWake::Poll(POLL_EVERY),
    }
}

pub fn poll_worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync => base_worker("txn02-poll"),
        Mode::Isolated | Mode::SharedThread => {
            panic!("TXN-02 runs on shared async seats")
        }
    }
}

pub fn listen_worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync => base_worker("txn02-listen"),
        Mode::Isolated | Mode::SharedThread => {
            panic!("TXN-02 runs on shared async seats")
        }
    }
}

pub fn worker(mode: Mode) -> Worker {
    match relay_wake_from_env() {
        RelayWake::ListenOnDatabaseUrl | RelayWake::ListenOnSessionUrl(_) => listen_worker(mode),
        RelayWake::Poll(_) => poll_worker(mode),
    }
}

/// The `sales` app database when its URL is in `PERENNIAL_APP_DATABASE_URL`.
pub fn app_databases_of_env(relay_wake: RelayWake) -> Vec<AppDatabase> {
    match std::env::var(APP_DATABASE_URL_VARIABLE) {
        Ok(url) if !url.is_empty() => vec![AppDatabase::new(SALES_DATABASE, url, relay_wake)],
        Ok(_) | Err(_) => Vec::new(),
    }
}

/// The config of a worker process: the worker profile and the app database of the environment.
pub fn config(mode: Mode, database_url: &str) -> Config {
    let mut config = Config::new(Database::new(database_url)).worker(worker(mode));
    for database in app_databases_of_env(relay_wake_from_env()) {
        config = config.app_database(database);
    }
    config
}

/// The client of a worker process for `selection`.
pub fn create_worker_client(
    selection: Selection,
    database_url: &str,
) -> Result<Client, InvalidConfig> {
    Client::create(
        definitions(selection.mode),
        config(selection.mode, database_url),
    )
}

/// A producer client with the `sales` app database and a poll relay wake of 200 ms.
pub fn producer_with_app_database(
    mode: Mode,
    database_url: &str,
    app_url: &str,
) -> Result<Client, InvalidConfig> {
    producer_with_relay_wake(mode, database_url, app_url, RelayWake::Poll(POLL_EVERY))
}

/// A producer client with the `sales` app database and the relay wake `relay_wake`.
pub fn producer_with_relay_wake(
    mode: Mode,
    database_url: &str,
    app_url: &str,
    relay_wake: RelayWake,
) -> Result<Client, InvalidConfig> {
    let config = Config::new(Database::new(database_url)).app_database(AppDatabase::new(
        SALES_DATABASE,
        app_url,
        relay_wake,
    ));
    Client::create(definitions(mode), config)
}

pub fn checkout_call(input: CartRef) -> DurableFunctionCall<CartRef, Done, NoError> {
    Checkout::call(input)
}

pub fn cart_session_call(input: CartRef) -> DurableFunctionCall<CartRef, String, NoError> {
    CartSession::call(input)
}

pub fn checkout_step_call(input: CartRef) -> TaskCall<CartRef, Done, NoError> {
    CheckoutStep::call(input)
}

pub fn email_call(input: CartRef) -> TaskCall<CartRef, Done, NoError> {
    Email::call(input)
}

pub type CheckoutRef = DurableRunRef<CartRef, Done, NoError>;
pub type CartSessionRef = DurableRunRef<CartRef, String, NoError>;
pub type CheckoutStepRef = TaskRunRef<CartRef, Done, NoError>;
pub type EmailRef = TaskRunRef<CartRef, Done, NoError>;

pub fn checkout_ref(id: perennial::WorkflowRunId) -> CheckoutRef {
    Checkout::ref_of(id)
}

pub fn cart_session_ref(id: perennial::WorkflowRunId) -> CartSessionRef {
    CartSession::ref_of(id)
}

pub fn checkout_step_ref(id: perennial::TaskRunId) -> CheckoutStepRef {
    CheckoutStep::ref_of(id)
}

pub fn email_ref(id: perennial::TaskRunId) -> EmailRef {
    Email::ref_of(id)
}
