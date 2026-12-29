use std::time::Duration;

use perennial::{
    AppDatabase, Client, Config, Database, Definitions, InvalidConfig, RelayWake,
    SharedAsyncProcesses, SharedProcessSpec, Worker, WorkflowPolicy,
};

use super::orders::ORDERS_APP_DATABASE;
use super::tasks::{ReleaseStock, RequestPayment, ReserveStock, ShipOrder};
use super::workflow::CheckoutWorkflow;

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<ReserveStock>()
        .task::<RequestPayment>()
        .task::<ReleaseStock>()
        .task::<ShipOrder>()
        .durable_function::<CheckoutWorkflow>()
}

/// Sender-only web client (no worker) for saving orders, delivering payment webhooks,
/// and reading published checkout stages on the shop page.
pub fn create_web_client(
    perennial_db_url: &str,
    orders_db_url: &str,
) -> Result<Client, InvalidConfig> {
    let db = Database::new(perennial_db_url);
    let orders_db = AppDatabase::new(
        ORDERS_APP_DATABASE,
        orders_db_url,
        RelayWake::ListenOnDatabaseUrl,
    );
    let config = Config::new(db).app_database(orders_db);
    Client::create(definitions(), config)
}

pub fn create_worker_client(
    perennial_db_url: &str,
    orders_db_url: &str,
) -> Result<Client, InvalidConfig> {
    let spec = SharedProcessSpec {
        count: 4,
        seats_per_process: 64,
        max_drain_time: Duration::from_secs(45),
    };
    let worker = Worker::new("shop-checkout-worker")
        .shared_async(SharedAsyncProcesses::new(spec))
        .workflows(WorkflowPolicy::new(5))
        .shutdown_wait_limit(Duration::from_secs(120));
    let db = Database::new(perennial_db_url);
    let orders_db = AppDatabase::new(
        ORDERS_APP_DATABASE,
        orders_db_url,
        RelayWake::ListenOnDatabaseUrl,
    );
    let config = Config::new(db).app_database(orders_db).worker(worker);
    Client::create(definitions(), config)
}
