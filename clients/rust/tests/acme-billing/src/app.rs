//! The registry and the two client builders: a sender-only client for the HTTP server, and a worker client.

use std::time::Duration;

use horsies::{
    Client, Config, Database, Definitions, Scheduler, SharedAsyncProcesses, SharedProcessSpec,
    Worker, WorkflowPolicy,
};

use crate::schedules::{daily_reconcile, hourly_dunning_sweep};
use crate::tasks::payments::{
    ChargeCard, EmitInvoiceMetrics, RefundCharge, SendInvoiceEmail, SweepOverdueInvoices,
};
use crate::tasks::reconcile::{FinalizeReconciliation, VerifyLedgerRow};
use crate::workflows::invoice_lifecycle::InvoiceLifecycle;
use crate::workflows::nightly_reconcile::NightlyReconcile;

/// One pure registry for `horsies check`, the HTTP client, the worker client and the test runtime.
pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<ChargeCard>()
        .task::<RefundCharge>()
        .task::<SendInvoiceEmail>()
        .task::<SweepOverdueInvoices>()
        .task::<EmitInvoiceMetrics>()
        .task::<VerifyLedgerRow>()
        .task::<FinalizeReconciliation>()
        .durable_function::<InvoiceLifecycle>()
        .graph::<NightlyReconcile>()
        .schedule(daily_reconcile())
        .schedule(hourly_dunning_sweep())
}

/// Stops the process with a message (a configuration that cannot run).
pub fn exit_with(message: String) -> ! {
    eprintln!("{message}");
    std::process::exit(1)
}

pub fn database() -> Database {
    match std::env::var("DATABASE_URL") {
        Ok(url) => Database::new(url),
        Err(_) => exit_with("DATABASE_URL is not set".to_string()),
    }
}

/// What this worker decides: its capacity, its drain time, its crash limit and its shutdown wait. Every other setting
/// keeps its documented default.
pub fn worker() -> Worker {
    Worker::new("billing-default")
        .shared_async(SharedAsyncProcesses::new(SharedProcessSpec {
            count: 2,
            seats_per_process: 32,
            max_drain_time: Duration::from_secs(30),
        }))
        .workflows(WorkflowPolicy::new(3))
        .shutdown_wait_limit(Duration::from_secs(45))
}

/// The sender-only client of the HTTP server (no worker, no scheduler).
pub fn build_api_app() -> Client {
    match Client::create(definitions(), Config::new(database())) {
        Ok(app) => app,
        Err(invalid) => exit_with(format!(
            "invalid horsies config of the HTTP app: {:?}",
            invalid.problems
        )),
    }
}

/// The worker and scheduler client of the background process.
pub fn build_worker_app() -> Client {
    let config = Config::new(database())
        .worker(worker())
        .scheduler(Scheduler::new());
    match Client::create(definitions(), config) {
        Ok(app) => app,
        Err(invalid) => exit_with(format!(
            "invalid horsies config of the worker app: {:?}",
            invalid.problems
        )),
    }
}
