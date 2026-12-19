//! The definitions of each scenario, one module per program, and what every program shares.
//!
//! Each program offers the same three functions, whatever its seat mode: `definitions(mode)` is the definitions of a
//! worker and of the producer of the scenario; `worker(mode)` is the worker profile; the calls and the typed refs of
//! the program are plain functions of the mode. A body is a static function in Rust, so each seat mode has its own
//! types: an async program for the isolated and the shared async seats (written once, expanded for each of the two),
//! and a blocking program for the thread seats.

/// An async task whose body is the ledger core: it records its start, waits at its gate when it has one, applies its
/// effect under its business key, and gives the result. `key` and `result` are closures over the input.
macro_rules! async_effect_task {
    (
        $struct:ident, name = $name:literal, input = $input:ty, output = $output:ty, body = $body:literal,
        key = $key:expr, result = $result:expr, gate = $gate:expr, spec = $spec:expr $(,)?
    ) => {
        pub struct $struct;

        impl Task for $struct {
            const NAME: &'static str = $name;
            type Input = $input;
            type Output = $output;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                $spec
            }

            async fn run(attempt: Attempt, input: $input) -> Result<$output, AttemptStop<NoError>> {
                let key: String = ($key)(&input);
                $crate::programs::common::effect_core($body, &key, &attempt, $gate).await;
                Ok(($result)(input))
            }
        }
    };
}

/// A blocking task whose body is the ledger core (see `async_effect_task`).
macro_rules! blocking_effect_task {
    (
        $struct:ident, name = $name:literal, input = $input:ty, output = $output:ty, body = $body:literal,
        key = $key:expr, result = $result:expr, gate = $gate:expr, spec = $spec:expr $(,)?
    ) => {
        pub struct $struct;

        impl BlockingTask for $struct {
            const NAME: &'static str = $name;
            type Input = $input;
            type Output = $output;
            type Error = NoError;

            fn spec() -> BlockingTaskSpec<Self> {
                $spec
            }

            fn run(
                attempt: blocking::Attempt,
                input: $input,
            ) -> Result<$output, AttemptStop<NoError>> {
                let key: String = ($key)(&input);
                $crate::programs::common::effect_core_blocking($body, &key, &attempt, $gate);
                Ok(($result)(input))
            }
        }
    };
}

pub mod audit;
pub mod back_office;
pub mod batch_import;
pub mod books;
pub mod boot_faults;
pub mod capture;
pub mod checkout;
pub mod claim_flow;
pub mod claims;
pub mod common;
pub mod console;
pub mod deploy_check;
pub mod dock;
pub mod draining_nodes;
pub mod fulfilment;
pub mod intake;
pub mod limits;
pub mod loans;
pub mod long_inline;
pub mod lost_replies;
pub mod monthly_report;
pub mod noisy;
pub mod notifications;
pub mod observed_fulfilment;
pub mod onboarding;
pub mod one_seat;
pub mod orders;
pub mod poison_wake_up;
pub mod pricing;
pub mod queues;
pub mod records;
pub mod recovery_bound;
pub mod recovery_chain;
pub mod region_sync;
pub mod render_jobs;
pub mod rolling_restart;
pub mod sched_ops;
pub mod stops;
pub mod storefront;
pub mod sweep;
pub mod topologies;
pub mod worker_batch;
pub mod worker_lifecycle;

use horsies::{Client, Config, Database, InvalidConfig};

use crate::selection::{Program, Selection};

/// The client of a worker process: the definitions and the worker profile of the selection, on `database_url`.
pub fn worker_client(selection: Selection, database_url: &str) -> Result<Client, InvalidConfig> {
    if matches!(selection.program, Program::Storefront) {
        return storefront::create_worker_client(selection, database_url);
    }
    if matches!(selection.program, Program::Console) {
        let client = Client::create(
            console::definitions(selection.mode),
            Config::new(Database::new(database_url)).worker(console::worker(selection.mode)),
        )?;
        console::register_notice_handlers(&client);
        return Ok(client);
    }
    if matches!(selection.program, Program::BackOffice) {
        return back_office::create_worker_client(selection, database_url);
    }
    if matches!(selection.program, Program::SchedOps) {
        return sched_ops::create_worker_client(selection, database_url);
    }
    if matches!(selection.program, Program::ObservedFulfilment) {
        let config = observed_fulfilment::configure(
            Config::new(Database::new(database_url))
                .worker(observed_fulfilment::worker(selection.mode)),
        );
        return Client::create(observed_fulfilment::definitions(selection.mode), config);
    }
    let (definitions, worker) = match selection.program {
        Program::Onboarding => (
            onboarding::definitions(selection.mode),
            onboarding::worker(selection.mode),
        ),
        Program::Audit => (
            audit::definitions(selection.mode),
            audit::worker(selection.mode),
        ),
        Program::Orders => (
            orders::definitions(selection.mode),
            orders::worker(selection.mode),
        ),
        Program::RecoveryChain => (
            recovery_chain::definitions(selection.mode),
            recovery_chain::worker(selection.mode),
        ),
        Program::DrainingNodes => (
            draining_nodes::definitions(selection.mode),
            draining_nodes::worker(selection.mode),
        ),
        Program::RegionSync => (
            region_sync::definitions(selection.mode),
            region_sync::worker(selection.mode),
        ),
        Program::RecoveryBound => (recovery_bound::definitions(), recovery_bound::worker()),
        Program::BatchImport => (
            batch_import::definitions(selection.mode),
            batch_import::worker(selection.mode),
        ),
        Program::RollingRestart => (
            rolling_restart::definitions(selection.mode),
            rolling_restart::worker(selection.mode),
        ),
        Program::PoisonWakeUp => (
            poison_wake_up::definitions(selection.mode),
            poison_wake_up::worker(selection.mode),
        ),
        Program::LostReplies => (
            lost_replies::definitions_for(selection.mode),
            lost_replies::worker(selection.mode),
        ),
        Program::Sweep => (sweep::definitions(), sweep::worker()),
        Program::RenderJobs => (
            render_jobs::definitions(selection.mode),
            render_jobs::worker(selection.mode),
        ),
        Program::Noisy => (
            noisy::definitions(selection.mode),
            noisy::worker(selection.mode),
        ),
        Program::LongInline => (
            long_inline::definitions(selection.mode),
            long_inline::worker(selection.mode),
        ),
        Program::OneSeat => (
            one_seat::definitions(selection.mode),
            one_seat::worker(selection.mode),
        ),
        Program::Topologies => (
            topologies::definitions(selection.mode),
            topologies::worker(selection.mode),
        ),
        Program::BootFaults => (
            boot_faults::definitions(selection.mode),
            boot_faults::worker(selection.mode),
        ),
        Program::WorkerBatch => (
            worker_batch::definitions(selection.mode),
            worker_batch::worker(selection.mode),
        ),
        Program::WorkerLifecycle => (
            worker_lifecycle::definitions(selection.mode),
            worker_lifecycle::worker(selection.mode),
        ),
        Program::Intake => (
            intake::definitions(selection.mode),
            intake::worker(selection.mode),
        ),
        Program::Storefront => (
            storefront::definitions(selection.mode),
            storefront::worker(selection.mode),
        ),
        Program::Console => (
            console::definitions(selection.mode),
            console::worker(selection.mode),
        ),
        Program::DeployCheck => (
            deploy_check::definitions(selection.mode, selection.build),
            deploy_check::worker(selection.mode, selection.build),
        ),
        Program::ObservedFulfilment => (
            observed_fulfilment::definitions(selection.mode),
            observed_fulfilment::worker(selection.mode),
        ),
        Program::Loans => (
            loans::definitions(selection.mode, selection.build),
            loans::worker(selection.mode),
        ),
        Program::ClaimFlow => (
            claim_flow::definitions(selection.mode, selection.build),
            claim_flow::worker(selection.mode),
        ),
        Program::Pricing => (
            pricing::definitions(selection.mode, selection.build),
            pricing::worker(selection.mode),
        ),
        Program::MonthlyReport => (
            monthly_report::definitions(selection.mode, selection.build),
            monthly_report::worker(selection.mode),
        ),
        Program::Claims => (
            claims::definitions(selection.mode),
            claims::worker(selection.mode),
        ),
        Program::Books => (
            books::definitions(selection.mode),
            books::worker(selection.mode),
        ),
        Program::Stops => (
            stops::definitions(selection.mode),
            stops::worker(selection.mode),
        ),
        Program::Limits => (
            limits::definitions(selection.mode),
            limits::worker(selection.mode),
        ),
        Program::Dock => (
            dock::definitions(selection.mode),
            dock::worker(selection.mode),
        ),
        Program::Checkout => (
            checkout::definitions(selection.mode),
            checkout::worker(selection.mode),
        ),
        Program::Queues => (
            queues::definitions(selection.mode),
            queues::worker(selection.mode, selection.build),
        ),
        Program::BackOffice => (
            back_office::definitions(selection.mode),
            back_office::worker(selection.mode),
        ),
        Program::SchedOps => (
            sched_ops::definitions(selection.mode),
            sched_ops::worker(selection.mode),
        ),
        Program::Capture => (
            capture::definitions(selection.mode),
            capture::worker(selection.mode),
        ),
        Program::Records => (
            records::definitions(selection.mode),
            records::worker(selection.mode),
        ),
        Program::Notifications => (
            notifications::definitions(selection.mode),
            notifications::worker(selection.mode),
        ),
    };
    Client::create(
        definitions,
        Config::new(Database::new(database_url)).worker(worker),
    )
}
