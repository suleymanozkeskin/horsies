//! The registry, the worker, and the two client builders: a sender-only client for the HTTP
//! server, and a worker client.

use std::time::Duration;

use perennial::{
    Client, Config, Database, Definitions, InvalidConfig, Retention, ScheduleSet, Scheduler,
    SharedAsyncProcesses, SharedProcessSpec, Worker, WorkflowPolicy,
};

use crate::schedules::{daily_reconcile, hourly_dunning_sweep};
use crate::tasks::payments::{
    ChargeCard, EmitInvoiceMetrics, PostPayment, RefundCharge, SendInvoiceEmail,
    SweepOverdueInvoices,
};
use crate::tasks::reconcile::{FinalizeReconciliation, VerifyLedgerRow};
use crate::workflows::invoice_lifecycle::InvoiceLifecycle;
use crate::workflows::nightly_reconcile::NightlyReconcile;

/// One pure registry for `perennial check`, the HTTP client, the worker client and the test
/// runtime. The queues, the run limit, the signal and the published values come from the
/// definitions.
pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<ChargeCard>()
        .task::<RefundCharge>()
        .task::<PostPayment>()
        .task::<SendInvoiceEmail>()
        .task::<SweepOverdueInvoices>()
        .task::<EmitInvoiceMetrics>()
        .task::<VerifyLedgerRow>()
        .task::<FinalizeReconciliation>()
        .durable_function::<InvoiceLifecycle>()
        .graph::<NightlyReconcile>()
        // The schedules have a name of their own, so another service on this database keeps its schedules.
        .schedules(
            ScheduleSet::new("billing")
                .schedule(daily_reconcile())
                .schedule(hourly_dunning_sweep()),
        )
        // The retention default of the app lives with the definitions, so `perennial check` prints
        // it.
        .default_retention(Retention::days(14))
}

/// Every definition is shared and implements the async trait (`Task`, not `BlockingTask`), so one
/// group of shared async processes serves them all.
pub fn worker() -> Worker {
    let processes = SharedProcessSpec {
        count: 2,
        seats_per_process: 32,
        max_drain_time: Duration::from_secs(30),
    };
    Worker::new("billing-default")
        .shared_async(SharedAsyncProcesses::new(processes))
        .workflows(WorkflowPolicy::new(3))
        .shutdown_wait_limit(Duration::from_secs(45))
}

/// A call of the HTTP client repeats a lost write and retries a passing fault for at most this
/// long, always with the same run id. After that: `NotSent` if no try can have written,
/// `MaybeSent` if one may have. The default is 5 seconds.
pub const HTTP_CALL_BOUND: Duration = Duration::from_secs(3);

/// The sender-only client of the HTTP server (no worker, no scheduler).
pub fn create_api_app(database_url: &str) -> Result<Client, InvalidConfig> {
    let config = Config::new(Database::new(database_url)).give_up_after(HTTP_CALL_BOUND);
    Client::create(definitions(), config)
}

/// The worker client of the background process. Its scheduler fires the schedules of the definitions.
pub fn create_worker_app(database_url: &str) -> Result<Client, InvalidConfig> {
    let config = Config::new(Database::new(database_url))
        .worker(worker())
        .scheduler(Scheduler::new());
    Client::create(definitions(), config)
}
