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

        #[perennial::task]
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

        #[perennial::task]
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

pub mod app_database_identity;
pub mod approvals;
pub mod audit;
pub mod back_office;
pub mod batch_import;
pub mod begins_at_once;
pub mod body_guards;
pub mod books;
pub mod boot_faults;
pub mod campaign;
pub mod capture;
pub mod catalog_import;
pub mod checkout;
pub mod claim_flow;
pub mod claim_order;
pub mod claims;
pub mod claims_desk;
pub mod command_line;
pub mod common;
pub mod console;
pub mod deploy_check;
pub mod deploy_refusals;
pub mod digest;
pub mod dock;
pub mod draining_nodes;
pub mod ending_poison;
pub mod failures;
pub mod fault_on_signal;
pub mod fleet;
pub mod fleet_churn;
pub mod fulfilment;
pub mod ignored_stop;
pub mod imports;
pub mod intake;
pub mod invoices;
pub mod joins;
pub mod ledger_posting;
pub mod limits;
pub mod linger_and_suspend;
pub mod load_point;
pub mod loans;
pub mod long_inline;
pub mod lost_replies;
pub mod many_open_steps;
pub mod member_places;
pub mod meter;
pub mod metering;
pub mod monthly_report;
pub mod nested_waits;
pub mod noisy;
pub mod notifications;
pub mod observed_blocked;
pub mod observed_fulfilment;
pub mod observed_logs;
pub mod observed_metrics;
pub mod onboarding;
pub mod one_key;
pub mod one_seat;
pub mod orders;
pub mod org_chart;
pub mod parked_step;
pub mod payouts;
pub mod pipeline;
pub mod poison_wake_up;
pub mod price_watch;
pub mod pricing;
pub mod publish_node;
pub mod queue_claims;
pub mod queue_places;
pub mod queue_wakes;
pub mod queues;
pub mod quotes;
pub mod raced_waits;
pub mod records;
pub mod recovery_bound;
pub mod recovery_chain;
pub mod refunds;
pub mod region_sync;
pub mod release_train;
pub mod render_jobs;
pub mod repricing;
pub mod rerun_desk;
pub mod retention;
pub mod retention_periods;
pub mod retry_route;
pub mod reviews;
pub mod rolling_restart;
pub mod sch_fire;
pub mod sched_ops;
pub mod schedule_sets;
pub mod settlement;
pub mod siblings;
pub mod signal_window;
pub mod stops;
pub mod storefront;
pub mod surface_codes;
pub mod surface_ops;
pub mod surface_reasons;
pub mod survey;
pub mod sweep;
pub mod task_timeout;
pub mod tickets;
pub mod topologies;
pub mod version_refusal;
pub mod wait_bounds;
pub mod wake_up_seats;
pub mod web_ui;
pub mod whole_key;
pub mod worker_batch;
pub mod worker_facts;
pub mod worker_lifecycle;

use perennial::{Client, Config, Database, InvalidConfig};

use crate::selection::{Program, Selection};

/// The client of a worker process: the definitions and the worker profile of the selection, on `database_url`.
pub fn worker_client(selection: Selection, database_url: &str) -> Result<Client, InvalidConfig> {
    if matches!(selection.program, Program::Storefront) {
        return storefront::create_worker_client(selection, database_url);
    }
    if matches!(selection.program, Program::RerunDesk) {
        return rerun_desk::create_worker_client(selection, database_url);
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
    if let Program::ScheduleSets(build) = selection.program {
        return Client::create(
            schedule_sets::definitions(build),
            schedule_sets::config(build, database_url),
        );
    }
    if matches!(selection.program, Program::SchedOps) {
        return sched_ops::create_worker_client(selection, database_url);
    }
    if matches!(selection.program, Program::FireAtomic | Program::FireDaily) {
        return sch_fire::create_worker_client(selection, database_url);
    }
    if matches!(selection.program, Program::AppDatabaseIdentity) {
        let app_url = std::env::var(app_database_identity::APP_DATABASE_URL_VARIABLE)
            .unwrap_or_else(|_| {
                panic!(
                    "{} is not set in this process",
                    app_database_identity::APP_DATABASE_URL_VARIABLE
                )
            });
        return app_database_identity::client(
            app_database_identity::definitions(),
            database_url,
            &app_url,
        );
    }
    if matches!(selection.program, Program::SurfaceCodesOutbox) {
        return surface_codes::create_outbox_client(database_url);
    }
    if matches!(
        selection.program,
        Program::SurfaceReasons
            | Program::SurfaceReasonsCrashOne
            | Program::SurfaceReasonsDrainClock
            | Program::SurfaceReasonsSubset
            | Program::SurfaceReasonsOutbox
    ) {
        return surface_reasons::create_worker_client(selection, database_url);
    }
    if matches!(selection.program, Program::ObservedLogs) {
        return observed_logs::client(selection.mode, database_url);
    }
    if matches!(selection.program, Program::ObservedMetrics) {
        return observed_metrics::client(
            selection.mode,
            database_url,
            observed_metrics::port_from_environment(),
        );
    }
    if matches!(selection.program, Program::ObservedBlocked) {
        return observed_blocked::client(database_url, observed_metrics::port_from_environment());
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
        Program::SignalWindow => (signal_window::definitions(), signal_window::worker()),
        Program::ManyOpenSteps => (many_open_steps::definitions(), many_open_steps::worker()),
        Program::Tickets => (
            tickets::definitions(selection.mode),
            tickets::worker(selection.mode),
        ),
        Program::Metering => (
            metering::definitions(selection.mode),
            metering::worker(selection.mode),
        ),
        Program::CatalogImport => (
            catalog_import::definitions(selection.mode),
            catalog_import::worker(selection.mode),
        ),
        Program::Campaign => (
            campaign::definitions(selection.mode),
            campaign::worker(selection.mode),
        ),
        Program::ReleaseTrain => (
            release_train::definitions(selection.mode),
            release_train::worker(selection.mode),
        ),
        Program::Repricing => (
            repricing::definitions(selection.mode),
            repricing::worker(selection.mode),
        ),
        Program::RacedWaits => (
            raced_waits::definitions(selection.mode),
            raced_waits::worker(selection.mode),
        ),
        Program::MemberPlaces => (member_places::definitions(), member_places::worker()),
        Program::RetryRoute => (retry_route::definitions(), retry_route::worker()),
        Program::LoadPoint => (
            load_point::definitions(selection.mode),
            load_point::worker(selection.mode),
        ),
        Program::WaitBounds => (
            wait_bounds::definitions(selection.mode),
            wait_bounds::worker(selection.mode),
        ),
        Program::WaitBoundsLongLinger => (
            wait_bounds::definitions(selection.mode),
            wait_bounds::long_linger_worker(selection.mode),
        ),
        Program::PriceWatch => (
            price_watch::definitions(selection.mode),
            price_watch::worker(selection.mode),
        ),
        Program::FulfilmentIsolated => (
            fulfilment::definitions(fulfilment::Plan::Isolated),
            fulfilment::worker(fulfilment::Plan::Isolated),
        ),
        Program::FulfilmentSharedAsync => (
            fulfilment::definitions(fulfilment::Plan::SharedAsync),
            fulfilment::worker(fulfilment::Plan::SharedAsync),
        ),
        Program::FulfilmentSharedThread => (
            fulfilment::definitions(fulfilment::Plan::SharedThread),
            fulfilment::worker(fulfilment::Plan::SharedThread),
        ),
        Program::FulfilmentMixed => (
            fulfilment::definitions(fulfilment::Plan::Mixed),
            fulfilment::worker(fulfilment::Plan::Mixed),
        ),
        Program::Settlement => (
            settlement::definitions(selection.mode),
            settlement::worker(selection.mode),
        ),
        Program::OrgChart => (
            org_chart::definitions(selection.mode),
            org_chart::worker(selection.mode),
        ),
        Program::Digest => (
            digest::definitions(selection.mode),
            digest::worker(selection.mode),
        ),
        Program::Meter => (
            meter::definitions(selection.mode),
            meter::worker(selection.mode),
        ),
        Program::MeterLarge => (
            meter::definitions_large(selection.mode),
            meter::worker(selection.mode),
        ),
        Program::LedgerPosting => (
            ledger_posting::definitions(selection.mode),
            ledger_posting::worker(selection.mode),
        ),
        Program::Approvals => (
            approvals::definitions(selection.mode),
            approvals::worker(selection.mode),
        ),
        Program::ApprovalsOneSeat => (
            approvals::definitions(selection.mode),
            approvals::one_seat_worker(),
        ),
        Program::Quotes => (
            quotes::definitions(selection.mode),
            quotes::worker(selection.mode),
        ),
        Program::Failures => (
            failures::definitions(selection.mode),
            failures::worker(selection.mode),
        ),
        Program::Imports => (
            imports::definitions(selection.mode),
            imports::worker(selection.mode),
        ),
        Program::Invoices => (
            invoices::definitions(selection.mode),
            invoices::worker(selection.mode),
        ),
        Program::PublishNode => (
            publish_node::definitions(selection.mode),
            publish_node::worker(selection.mode),
        ),
        Program::ParkedPrefetch => (
            parked_step::definitions(),
            parked_step::worker("parked-prefetch", true),
        ),
        Program::ParkedNoPrefetch => (
            parked_step::definitions(),
            parked_step::worker("parked-no-prefetch", false),
        ),
        Program::QueueClaimOneSeat => {
            (queue_claims::definitions(), queue_claims::one_seat_worker())
        }
        Program::QueueClaimPrefetch => {
            (queue_claims::definitions(), queue_claims::prefetch_worker())
        }
        Program::QueueClaimPrefetchLongLease => (
            queue_claims::definitions(),
            queue_claims::prefetch_long_lease_worker(),
        ),
        Program::QueueClaimPrefetchTwoPatient => (
            queue_claims::definitions(),
            queue_claims::prefetch_two_patient_worker(),
        ),
        Program::QueueClaimPeer => (
            queue_claims::peer_definitions(),
            queue_claims::peer_worker(),
        ),
        Program::QueueClaimPeerPatient => (
            queue_claims::peer_definitions(),
            queue_claims::patient_peer_worker(),
        ),
        Program::TaskTimeout => (task_timeout::definitions(), task_timeout::worker()),
        Program::IgnoredStop => (ignored_stop::definitions(), ignored_stop::worker()),
        Program::FleetChurnMixed => (fleet_churn::definitions(), fleet_churn::worker_mixed()),
        Program::FleetChurnIsolated => (fleet_churn::definitions(), fleet_churn::worker_isolated()),
        Program::FleetChurnShared => (fleet_churn::definitions(), fleet_churn::worker_shared()),
        Program::Joins => (
            joins::definitions(selection.mode),
            joins::worker(selection.mode),
        ),
        Program::JoinsOneSeat => (
            joins::definitions(selection.mode),
            joins::worker_one_seat(selection.mode),
        ),
        Program::Pipeline => (
            pipeline::definitions(selection.mode),
            pipeline::worker(selection.mode),
        ),
        Program::Payouts => (
            payouts::definitions(selection.mode),
            payouts::worker(selection.mode),
        ),
        Program::Reviews => (
            reviews::definitions(selection.mode),
            reviews::worker(selection.mode),
        ),
        Program::ClaimsDesk => (
            claims_desk::definitions(selection.mode, true),
            claims_desk::worker(selection.mode, true),
        ),
        Program::ClaimsStubborn => (
            claims_desk::definitions(selection.mode, false),
            claims_desk::worker(selection.mode, false),
        ),
        Program::FleetCallerQueued => (
            fleet::definitions(selection.mode, false, false),
            fleet::worker(selection.mode, false, false),
        ),
        Program::FleetSupervisorQueued => (
            fleet::definitions(selection.mode, true, false),
            fleet::worker(selection.mode, true, false),
        ),
        Program::FleetCallerInline => (
            fleet::definitions(selection.mode, false, true),
            fleet::worker(selection.mode, false, true),
        ),
        Program::Refunds => (
            refunds::definitions(selection.mode),
            refunds::worker(selection.mode),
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
        Program::ShortLinger => (
            linger_and_suspend::definitions(selection.mode),
            linger_and_suspend::worker(selection.mode, linger_and_suspend::SHORT_LINGER),
        ),
        Program::LongLinger => (
            linger_and_suspend::definitions(selection.mode),
            linger_and_suspend::worker(selection.mode, linger_and_suspend::LONG_LINGER),
        ),
        Program::Topologies => (
            topologies::definitions(selection.mode),
            topologies::worker(selection.mode),
        ),
        Program::WakeUpSeats => (wake_up_seats::definitions(), wake_up_seats::worker()),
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
        Program::VersionRefusal => (version_refusal::definitions(), version_refusal::worker()),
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
        Program::BodyGuards => (
            body_guards::definitions(selection.mode),
            body_guards::worker(selection.mode),
        ),
        Program::EndingPoison => (
            ending_poison::definitions(selection.mode),
            ending_poison::worker(selection.mode),
        ),
        Program::DeployRefusalsSubset => (
            deploy_refusals::subset_definitions(),
            deploy_refusals::worker(),
        ),
        Program::DeployRefusalsConflict => (
            deploy_refusals::conflict_definitions(),
            deploy_refusals::worker(),
        ),
        Program::ScheduleSets(build) => {
            (schedule_sets::definitions(build), schedule_sets::worker())
        }
        Program::SurfaceCodes => (surface_codes::definitions(), surface_codes::worker()),
        Program::SurfaceCodesInline => {
            (surface_codes::definitions(), surface_codes::inline_worker())
        }
        Program::SurfaceCodesCluster => (
            surface_codes::definitions_with_other_cluster_settings(),
            surface_codes::cluster_worker("surface-codes-cluster"),
        ),
        Program::SurfaceCodesIsolatedOne => (
            surface_codes::definitions(),
            surface_codes::isolated_one_worker(),
        ),
        Program::AppDatabaseIdentity
        | Program::ObservedLogs
        | Program::ObservedMetrics
        | Program::ObservedBlocked
        | Program::SurfaceCodesOutbox => {
            panic!("this program is handled before the standard worker config")
        }
        Program::FactsClaimed
        | Program::FactsSplit
        | Program::FactsFull
        | Program::FactsWithoutQuick
        | Program::FactsDrain => (
            worker_facts::definitions(selection.program),
            worker_facts::worker(selection.program),
        ),
        Program::WebUi => (web_ui::definitions(), web_ui::worker()),
        Program::Retention => (retention::definitions(), retention::worker()),
        Program::RetentionPeriods => (
            retention_periods::definitions(),
            retention_periods::worker(),
        ),
        Program::SurfaceReasons
        | Program::SurfaceReasonsCrashOne
        | Program::SurfaceReasonsDrainClock
        | Program::SurfaceReasonsSubset
        | Program::SurfaceReasonsOutbox => {
            panic!("this program is handled before the standard worker config")
        }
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
        Program::QueueWakes => (queue_wakes::definitions(), queue_wakes::worker()),
        Program::ClaimOrder => (claim_order::definitions(), claim_order::worker()),
        Program::BeginsAtOnce => (begins_at_once::definitions(), begins_at_once::worker()),
        Program::QueuePlacesClaimsAhead => (
            queue_places::definitions(),
            queue_places::worker(queue_places::WorkerKind::ClaimsAhead),
        ),
        Program::QueuePlacesFreeTaskSeats => (
            queue_places::definitions(),
            queue_places::worker(queue_places::WorkerKind::FreeTaskSeats),
        ),
        Program::BackOffice => (
            back_office::definitions(selection.mode),
            back_office::worker(selection.mode),
        ),
        Program::FireAtomic | Program::FireDaily => {
            (sch_fire::definitions(selection.program), sch_fire::worker())
        }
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
        Program::RerunDesk => (
            rerun_desk::definitions(selection.mode),
            rerun_desk::worker(selection.mode),
        ),
        Program::OneKey => (
            one_key::definitions(selection.mode),
            one_key::worker(selection.mode),
        ),
        Program::WholeKey => (
            whole_key::definitions(selection.mode),
            whole_key::worker(selection.mode),
        ),
        Program::SurfaceOps => (surface_ops::definitions(), surface_ops::worker()),
        Program::Survey => (survey::definitions(), survey::worker()),
        Program::NestedWaits => (nested_waits::definitions(), nested_waits::worker()),
        Program::Siblings => (siblings::definitions(), siblings::worker()),
        Program::FaultOnSignal => (fault_on_signal::definitions(), fault_on_signal::worker()),
    };
    Client::create(
        definitions,
        Config::new(Database::new(database_url)).worker(worker),
    )
}
