//! The Acme app: its worker, its tasks and its order workflow.

use std::time::Duration;

use horsies::{
    AllOf, Attempt, AttemptStop, Client, Config, Database, Definitions, Execution, Graph,
    GraphBuilder, GraphEnd, GraphSpec, NoError, NodeValue, RunDeadline, SharedAsyncProcesses,
    SharedProcessSpec, Task, TaskSpec, Worker, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::domain::{AcmeCode, Order};
use crate::settings::{resolve_database_settings, SettingsError};
use crate::store::Store;

/// The worker that `acme worker` runs.
pub const WORKER_PROFILE: &str = "acme";

/// Why the showcase app was not built.
#[derive(Debug, thiserror::Error)]
pub enum ShowcaseAppError {
    #[error("settings: {0}")]
    Settings(SettingsError),
    #[error("horsies config: {0}")]
    Config(String),
}

pub struct ValidateOrder;

#[horsies::task]
impl Task for ValidateOrder {
    const NAME: &'static str = "validate_order";
    type Input = String;
    type Output = String;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, order_id: String) -> Result<String, AttemptStop<AcmeCode>> {
        let settings = resolve_database_settings().map_err(|_| AcmeCode::StoreUnavailable)?;
        let store = Store::connect(&settings)
            .await
            .map_err(|_| AcmeCode::StoreUnavailable)?;
        let order = store
            .get_order(&order_id)
            .await
            .map_err(|_| AcmeCode::StoreUnavailable)?;
        if order.is_none() {
            store.close().await;
            return Err(AcmeCode::OrderNotFound.into());
        }
        let status = crate::domain::ORDER_VALIDATED.to_owned();
        store
            .set_order_status(&order_id, &status)
            .await
            .map_err(|_| AcmeCode::StoreUnavailable)?;
        store.close().await;
        Ok(format!("order {order_id} validated"))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderIdInput {
    pub order_id: NodeValue<String>,
}

pub struct AuthorizePayment;

#[horsies::task]
impl Task for AuthorizePayment {
    const NAME: &'static str = "authorize_payment";
    type Input = OrderIdInput;
    type Output = String;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: OrderIdInput) -> Result<String, AttemptStop<AcmeCode>> {
        let order_id = input.order_id.into_inner();
        let settings = resolve_database_settings().map_err(|_| AcmeCode::StoreUnavailable)?;
        let store = Store::connect(&settings)
            .await
            .map_err(|_| AcmeCode::StoreUnavailable)?;
        let status = crate::domain::ORDER_AUTHORIZED.to_owned();
        store
            .set_order_status(&order_id, &status)
            .await
            .map_err(|_| AcmeCode::StoreUnavailable)?;
        store.close().await;
        Ok(format!("order {order_id} authorized"))
    }
}

pub struct SendOrderEmail;

#[horsies::task]
impl Task for SendOrderEmail {
    const NAME: &'static str = "send_order_email";
    type Input = OrderIdInput;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: OrderIdInput) -> Result<String, AttemptStop<NoError>> {
        let order_id = input.order_id.into_inner();
        Ok(format!("confirmation sent for {order_id}"))
    }
}

pub struct OrderFulfillment;

#[horsies::workflow]
impl Graph for OrderFulfillment {
    const NAME: &'static str = "order_fulfillment";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            "ACME-CHECK-0001".to_owned(),
        )
    }

    fn build(g: &mut GraphBuilder, order_id: String) -> GraphEnd<String> {
        let validate = g.task("validate_order", ValidateOrder::call(order_id));
        let authorize = g.task(
            "authorize_payment",
            AuthorizePayment::call(OrderIdInput {
                order_id: validate.value(),
            }),
        );
        let email = g.task(
            "send_order_email",
            SendOrderEmail::call(OrderIdInput {
                order_id: authorize.value(),
            }),
        );
        g.end(&email, AllOf::new().completed(&email))
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<ValidateOrder>()
        .task::<AuthorizePayment>()
        .task::<SendOrderEmail>()
        .graph::<OrderFulfillment>()
}

pub fn worker() -> Worker {
    let spec = SharedProcessSpec {
        count: 1,
        seats_per_process: 16,
        max_drain_time: Duration::from_secs(30),
    };
    Worker::new(WORKER_PROFILE)
        .shared_async(SharedAsyncProcesses::new(spec))
        .workflows(WorkflowPolicy::new(3))
}

pub fn build_app(url: &str) -> Result<Client, ShowcaseAppError> {
    let config = Config::new(Database::new(url)).worker(worker());
    Client::create(definitions(), config)
        .map_err(|error| ShowcaseAppError::Config(error.to_string()))
}

pub fn build_app_from_settings() -> Result<Client, ShowcaseAppError> {
    let settings = resolve_database_settings().map_err(ShowcaseAppError::Settings)?;
    build_app(settings.sqlx_url())
}

pub fn check_order() -> Order {
    Order {
        order_id: "ACME-CHECK-0001".to_owned(),
        customer_id: "CUS-0001".to_owned(),
        status: "placed".to_owned(),
        total_cents: 2_580,
        lines: Vec::new(),
        created_at: chrono::Utc::now(),
    }
}
