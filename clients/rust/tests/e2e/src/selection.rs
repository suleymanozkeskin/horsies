//! What a worker process serves: the program, the seat mode and the build. The harness writes the selection into the
//! environment of a worker process; the worker binary reads it back. A core child process of the worker inherits the
//! environment and starts the same binary again, so the child serves the same selection: the command line of a child
//! belongs to the core and carries no selection.

use std::fmt;

use perennial::Execution;

use crate::programs::schedule_sets::SetBuild;

pub const PROGRAM_VARIABLE: &str = "PERENNIAL_E2E_PROGRAM";
pub const MODE_VARIABLE: &str = "PERENNIAL_E2E_MODE";
pub const BUILD_VARIABLE: &str = "PERENNIAL_E2E_BUILD";

/// The scenario programs that a worker can serve.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Program {
    /// CMP-02: tenant onboarding three levels deep.
    Onboarding,
    /// CMP-03: a graph whose children end every way.
    Audit,
    /// DUR-01: order fulfilment.
    Orders,
    /// DUR-01: a member end or a timer against a signal.
    SignalWindow,
    /// CTL-05: more waiting steps than the engine ends in one batch.
    ManyOpenSteps,
    /// SIG-01: support tickets.
    Tickets,
    /// SIG-02: usage metering.
    Metering,
    /// CMP-05: catalog import, a deploy bug and its bulk repair.
    CatalogImport,
    /// CMP-06: campaign launch, a returning parent with keep and cancel children.
    Campaign,
    /// CMP-08: release train joins, skips and nested failures.
    ReleaseTrain,
    /// DUR-03: bulk re-pricing under a per-creating-run limit.
    Repricing,
    /// DUR-03: a first wait whose other members are stopped, or go on.
    RacedWaits,
    /// DUR-03: members of one creating run that end one at a time.
    MemberPlaces,
    /// DUR-03: a step whose first attempt does not end well, on one shared seat.
    RetryRoute,
    /// DUR-07: the wait_all load point of 1,000 members.
    LoadPoint,
    /// DUR-01: waits for events outside the run, each with an `until` bound.
    WaitBounds,
    /// DUR-01: the same waits on a worker whose wake-ups linger for longer than the bound.
    WaitBoundsLongLinger,
    /// DUR-04: recorded values, published values and change waits.
    PriceWatch,
    /// CMP-01: batch fulfilment on uniform isolated seats.
    FulfilmentIsolated,
    /// CMP-01: batch fulfilment on uniform shared async seats.
    FulfilmentSharedAsync,
    /// CMP-01: batch fulfilment on uniform shared thread seats.
    FulfilmentSharedThread,
    /// CMP-01: batch fulfilment with mixed seats.
    FulfilmentMixed,
    /// CMP-04: account settlement, children end every way through a worker kill.
    Settlement,
    /// CMP-07: org-chart recursion and an end-hook chain at the tree depth limit.
    OrgChart,
    /// CMP-09: nightly digest, runs that runs make and never wait for.
    Digest,
    /// DUR-05: a meter rolls into a new segment on version 2.
    Meter,
    /// DUR-05: the greedy run with a raised segment limit.
    MeterLarge,
    /// DUR-02: ledger posting through inline and database steps.
    LedgerPosting,
    /// SIG-03: expense approval graph with signal-wait nodes.
    Approvals,
    /// SIG-03: the approval graphs on a worker with one shared async seat.
    ApprovalsOneSeat,
    /// SIG-04: quote negotiation with signal replies.
    Quotes,
    /// DUR-06: failure catalogue of step body ends.
    Failures,
    /// SIG-05: graceful shutdown of import jobs.
    Imports,
    /// GRF-01: invoice graphs.
    Invoices,
    /// GRF-01: a graph node that publishes its value with its node completion.
    PublishNode,
    /// CTL-05: parked steps with a prefetch buffer of one.
    ParkedPrefetch,
    /// CTL-05: parked steps without a prefetch buffer.
    ParkedNoPrefetch,
    /// QUE-01: queue claim tasks with one isolated child and no claim ahead.
    QueueClaimOneSeat,
    /// QUE-01: queue claim tasks with a prefetch buffer of one claimed task.
    QueueClaimPrefetch,
    /// QUE-01: the same with a claim lease that does not end during a scenario.
    QueueClaimPrefetchLongLease,
    /// QUE-01: queue claim tasks with a prefetch buffer of two, on a worker that stops itself only after minutes.
    QueueClaimPrefetchTwoPatient,
    /// QUE-01: a peer that recovers the work of other workers and takes none.
    QueueClaimPeer,
    /// QUE-01: the same peer, which declares a silent worker dead only after minutes.
    QueueClaimPeerPatient,
    /// ADP-01: a task whose child process exits slowly when its timeout kills it.
    TaskTimeout,
    /// An async body on a shared seat that never reads its stop request.
    IgnoredStop,
    /// FLT-10: fleet churn with a mixed worker.
    FleetChurnMixed,
    /// FLT-10: fleet churn with an isolated-only worker.
    FleetChurnIsolated,
    /// FLT-10: fleet churn with a shared-only worker.
    FleetChurnShared,
    /// GRF-02: graph join edge cases.
    Joins,
    /// GRF-02: graph join edge cases on a worker with one seat.
    JoinsOneSeat,
    /// CTL-01: the data pipeline.
    Pipeline,
    /// CTL-02 and CTL-03: batch payouts.
    Payouts,
    /// CTL-04: fraud review task cancel scopes.
    Reviews,
    /// CTL-05: claims desk pause, signals and timers.
    ClaimsDesk,
    /// CTL-05: claims desk on bodies that ignore their stop request.
    ClaimsStubborn,
    /// CTL-06: fleet supervisor, queued checkpoint, caller signals the listener.
    FleetCallerQueued,
    /// CTL-06: fleet supervisor, queued checkpoint, the supervisor signals the listener.
    FleetSupervisorQueued,
    /// CTL-06: fleet supervisor, inline checkpoint, caller signals the listener.
    FleetCallerInline,
    /// CTL-07: refund desk reruns.
    Refunds,
    /// FLT-01: recovery chain.
    RecoveryChain,
    /// FLT-02: draining nodes.
    DrainingNodes,
    /// FLT-03: region sync under database outages.
    RegionSync,
    /// FLT-09: recovery bound.
    RecoveryBound,
    /// FLT-04: frozen worker.
    BatchImport,
    /// FLT-05: rolling restart.
    RollingRestart,
    /// FLT-06: poison wake-up.
    PoisonWakeUp,
    /// FLT-08: lost replies on the test runtime.
    LostReplies,
    /// FLT-07: crash point sweep on the test runtime.
    Sweep,
    /// MOD-01: render jobs.
    RenderJobs,
    /// MOD-02: noisy neighbours.
    Noisy,
    /// MOD-03: long inline step.
    LongInline,
    /// MOD-04: one seat.
    OneSeat,
    /// MOD-04: a wake-up that lingers a short time beside a free seat.
    ShortLinger,
    /// MOD-04: a wake-up that lingers far longer than its steps work.
    LongLinger,
    /// MOD-05: worker topologies.
    Topologies,
    /// MOD-05: durable functions that tell where their code runs.
    WakeUpSeats,
    /// MOD-06: child boot faults.
    BootFaults,
    /// WRK-01: worker entries.
    WorkerBatch,
    /// WRK-02: worker lifecycle.
    WorkerLifecycle,
    /// TXN-01: order intake.
    Intake,
    /// TXN-02: storefront on its own database.
    Storefront,
    /// OBS-01: operations console.
    Console,
    /// OBS-02: deploy checks.
    DeployCheck,
    /// OBS-03: trace tree.
    ObservedFulfilment,
    /// VER-01: loans.
    Loans,
    /// VER-02: claims.
    ClaimFlow,
    /// VER-02: body guards.
    BodyGuards,
    /// VER-02: ending poison.
    EndingPoison,
    /// REF-01: deployment refusals with a subset worker.
    DeployRefusalsSubset,
    /// REF-01: deployment refusals with a conflicting worker.
    DeployRefusalsConflict,
    /// SCH-03: two services with two schedule sets.
    ScheduleSets(SetBuild),
    /// VER-03: pricing.
    Pricing,
    /// VER-04: reports.
    MonthlyReport,
    /// MIX-01: claims intake across seat kinds.
    Claims,
    /// MIX-02: ledger graph across seat kinds.
    Books,
    /// MIX-03: dispatch across seat kinds.
    Stops,
    /// LIM-01: vendor API quotas.
    Limits,
    /// LIM-02: warehouse dock slots.
    Dock,
    /// LIM-03: checkout keys.
    Checkout,
    /// QUE-01: shared infrastructure queues.
    Queues,
    /// QUE-01: queue wakes on a capped queue.
    QueueWakes,
    /// QUE-01: the claim order of one queue on one task seat.
    ClaimOrder,
    /// Concurrent wake-up begins on one queue with 80 shared async seats.
    BeginsAtOnce,
    /// QUE-01: the places of a capped queue, on a worker that claims one task ahead of its one seat.
    QueuePlacesClaimsAhead,
    /// QUE-01: the places of a capped queue, on a worker with free task seats.
    QueuePlacesFreeTaskSeats,
    /// OBS-01: JSON worker log lines.
    ObservedLogs,
    /// OBS-01: the worker metrics endpoint.
    ObservedMetrics,
    /// OBS-01: a blocked run and a refused fire with a metrics endpoint.
    ObservedBlocked,
    /// OBS-01: a version move that the recorded steps refuse.
    VersionRefusal,
    /// Worker facts: a claim-ahead place.
    FactsClaimed,
    /// Worker facts: an isolated and two shared async children.
    FactsSplit,
    /// Worker facts: every task registered.
    FactsFull,
    /// Worker facts: one task without a body.
    FactsWithoutQuick,
    /// Worker facts: a draining thread child.
    FactsDrain,
    /// OBS-02: the app database identity checks.
    AppDatabaseIdentity,
    /// OBS-04: the web UI routes and read views of a live graph, durable function, task and quarantine.
    WebUi,
    /// RET-01: retention under a live worker.
    Retention,
    /// RET-01: one record for each retention period.
    RetentionPeriods,
    /// SURFACE-02: refusal reasons of the durable and operator surfaces.
    SurfaceReasons,
    /// SURFACE-02: the worker with one wake-up crash.
    SurfaceReasonsCrashOne,
    /// SURFACE-02: the worker with a long thread drain window.
    SurfaceReasonsDrainClock,
    /// SURFACE-02: the worker that registers `sr_echo` only.
    SurfaceReasonsSubset,
    /// SURFACE-02: the subset worker with the outbox app database.
    SurfaceReasonsOutbox,
    /// Feature codes on live runs: the base worker profile.
    SurfaceCodes,
    /// Feature codes: the short wake-up time limit of the inline step probe.
    SurfaceCodesInline,
    /// Feature codes: the cluster settings that differ from the base profile.
    SurfaceCodesCluster,
    /// Feature codes: one isolated child process.
    SurfaceCodesIsolatedOne,
    /// Feature codes: the worker of an app with a separate app database.
    SurfaceCodesOutbox,
    /// SCH-01: back office schedules.
    BackOffice,
    /// SCH-02: schedule operations.
    SchedOps,
    /// SCH-02: a worker killed mid fire.
    FireAtomic,
    /// SCH-02: due fires by the database clock.
    FireDaily,
    /// TSK-01: payment capture.
    Capture,
    /// DAT-01: customer records.
    Records,
    /// HOK-01: end hooks.
    Notifications,
    /// TXN-03: payout desk, a keyed task rerun through the outbox relay.
    RerunDesk,
    /// LIM-04: one limit key on every path that makes a run.
    OneKey,
    /// LIM-05: whole-value graph node with a keyed run limit.
    WholeKey,
    /// ADP-24: the feature surface.
    SurfaceOps,
    /// CMP-02: a survey whose parts are known only while it runs.
    Survey,
    /// CMP-02: a wait whose members are runs that wait themselves.
    NestedWaits,
    /// GRF-02: siblings of every kind that one wake-up makes ready.
    Siblings,
    /// ADP-24: a durable function that fails at a signal.
    FaultOnSignal,
}

impl Program {
    pub fn name(self) -> &'static str {
        match self {
            Program::Onboarding => "onboarding",
            Program::Audit => "audit",
            Program::Orders => "orders",
            Program::SignalWindow => "signal_window",
            Program::ManyOpenSteps => "many_open_steps",
            Program::Tickets => "tickets",
            Program::Metering => "metering",
            Program::CatalogImport => "catalog_import",
            Program::Campaign => "campaign",
            Program::ReleaseTrain => "release_train",
            Program::Repricing => "repricing",
            Program::RacedWaits => "raced_waits",
            Program::MemberPlaces => "member_places",
            Program::RetryRoute => "retry_route",
            Program::LoadPoint => "load_point",
            Program::WaitBounds => "wait_bounds",
            Program::WaitBoundsLongLinger => "wait_bounds_long_linger",
            Program::PriceWatch => "price_watch",
            Program::FulfilmentIsolated => "fulfilment_isolated",
            Program::FulfilmentSharedAsync => "fulfilment_shared_async",
            Program::FulfilmentSharedThread => "fulfilment_shared_thread",
            Program::FulfilmentMixed => "fulfilment_mixed",
            Program::Settlement => "settlement",
            Program::OrgChart => "org_chart",
            Program::Digest => "digest",
            Program::Meter => "dur05_meter",
            Program::MeterLarge => "dur05_meter_large",
            Program::LedgerPosting => "ledger_posting",
            Program::Approvals => "approvals",
            Program::ApprovalsOneSeat => "approvals_one_seat",
            Program::Quotes => "quotes",
            Program::Failures => "failures",
            Program::Imports => "imports",
            Program::Invoices => "invoices",
            Program::PublishNode => "publish_node",
            Program::ParkedPrefetch => "parked_prefetch",
            Program::ParkedNoPrefetch => "parked_no_prefetch",
            Program::QueueClaimOneSeat => "queue_claim_one_seat",
            Program::QueueClaimPrefetch => "queue_claim_prefetch",
            Program::QueueClaimPrefetchLongLease => "queue_claim_prefetch_long_lease",
            Program::QueueClaimPrefetchTwoPatient => "queue_claim_prefetch_two_patient",
            Program::QueueClaimPeer => "queue_claim_peer",
            Program::QueueClaimPeerPatient => "queue_claim_peer_patient",
            Program::TaskTimeout => "task_timeout",
            Program::IgnoredStop => "ignored_stop",
            Program::FleetChurnMixed => "fleet_churn_mixed",
            Program::FleetChurnIsolated => "fleet_churn_isolated",
            Program::FleetChurnShared => "fleet_churn_shared",
            Program::Joins => "joins",
            Program::JoinsOneSeat => "joins_one_seat",
            Program::Pipeline => "pipeline",
            Program::Payouts => "payouts",
            Program::Reviews => "reviews",
            Program::ClaimsDesk => "claims_desk",
            Program::ClaimsStubborn => "claims_stubborn",
            Program::FleetCallerQueued => "fleet_caller_queued",
            Program::FleetSupervisorQueued => "fleet_supervisor_queued",
            Program::FleetCallerInline => "fleet_caller_inline",
            Program::Refunds => "refunds",
            Program::RecoveryChain => "recovery_chain",
            Program::DrainingNodes => "draining_nodes",
            Program::RegionSync => "region_sync",
            Program::RecoveryBound => "recovery_bound",
            Program::BatchImport => "batch_import",
            Program::RollingRestart => "rolling_restart",
            Program::PoisonWakeUp => "poison_wake_up",
            Program::LostReplies => "lost_replies",
            Program::Sweep => "sweep",
            Program::RenderJobs => "render_jobs",
            Program::Noisy => "noisy",
            Program::LongInline => "long_inline",
            Program::OneSeat => "one_seat",
            Program::ShortLinger => "short_linger",
            Program::LongLinger => "long_linger",
            Program::Topologies => "topologies",
            Program::WakeUpSeats => "wake_up_seats",
            Program::BootFaults => "boot_faults",
            Program::WorkerBatch => "worker_batch",
            Program::WorkerLifecycle => "worker_lifecycle",
            Program::Intake => "intake",
            Program::Storefront => "storefront",
            Program::Console => "console",
            Program::DeployCheck => "deploy_check",
            Program::ObservedFulfilment => "observed_fulfilment",
            Program::Loans => "loans",
            Program::ClaimFlow => "claim_flow",
            Program::BodyGuards => "body_guards",
            Program::EndingPoison => "ending_poison",
            Program::DeployRefusalsSubset => "deploy_refusals_subset",
            Program::DeployRefusalsConflict => "deploy_refusals_conflict",
            Program::ScheduleSets(build) => build.program_name(),
            Program::Pricing => "pricing",
            Program::MonthlyReport => "monthly_report",
            Program::Claims => "claims",
            Program::Books => "books",
            Program::Stops => "stops",
            Program::Limits => "limits",
            Program::Dock => "dock",
            Program::Checkout => "checkout",
            Program::Queues => "queues",
            Program::QueueWakes => "queue_wakes",
            Program::ClaimOrder => "claim_order",
            Program::BeginsAtOnce => "begins_at_once",
            Program::QueuePlacesClaimsAhead => "queue_places_claims_ahead",
            Program::QueuePlacesFreeTaskSeats => "queue_places_free_task_seats",
            Program::ObservedLogs => "observed_logs",
            Program::ObservedMetrics => "observed_metrics",
            Program::ObservedBlocked => "observed_blocked",
            Program::VersionRefusal => "version_refusal",
            Program::FactsClaimed => "facts_claimed",
            Program::FactsSplit => "facts_split",
            Program::FactsFull => "facts_full",
            Program::FactsWithoutQuick => "facts_without_quick",
            Program::FactsDrain => "facts_drain",
            Program::AppDatabaseIdentity => "app_database_identity",
            Program::WebUi => "web_ui",
            Program::Retention => "retention",
            Program::RetentionPeriods => "retention_periods",
            Program::SurfaceReasons => "surface_reasons",
            Program::SurfaceReasonsCrashOne => "surface_reasons_crash_one",
            Program::SurfaceReasonsDrainClock => "surface_reasons_drain_clock",
            Program::SurfaceReasonsSubset => "surface_reasons_subset",
            Program::SurfaceReasonsOutbox => "surface_reasons_outbox",
            Program::SurfaceCodes => "surface_codes",
            Program::SurfaceCodesInline => "surface_codes_inline",
            Program::SurfaceCodesCluster => "surface_codes_cluster",
            Program::SurfaceCodesIsolatedOne => "surface_codes_iso_one",
            Program::SurfaceCodesOutbox => "surface_codes_outbox",
            Program::BackOffice => "back_office",
            Program::SchedOps => "sched_ops",
            Program::FireAtomic => "sch_fire_atomic",
            Program::FireDaily => "sch_fire_daily",
            Program::Capture => "capture",
            Program::Records => "records",
            Program::Notifications => "notifications",
            Program::RerunDesk => "rerun_desk",
            Program::OneKey => "one_key",
            Program::WholeKey => "whole_key",
            Program::SurfaceOps => "surface_ops",
            Program::Survey => "survey",
            Program::NestedWaits => "nested_waits",
            Program::Siblings => "siblings",
            Program::FaultOnSignal => "fault_on_signal",
        }
    }

    fn parse(text: &str) -> Result<Program, SelectionError> {
        match text {
            "onboarding" => Ok(Program::Onboarding),
            "audit" => Ok(Program::Audit),
            "orders" => Ok(Program::Orders),
            "signal_window" => Ok(Program::SignalWindow),
            "many_open_steps" => Ok(Program::ManyOpenSteps),
            "tickets" => Ok(Program::Tickets),
            "metering" => Ok(Program::Metering),
            "catalog_import" => Ok(Program::CatalogImport),
            "campaign" => Ok(Program::Campaign),
            "release_train" => Ok(Program::ReleaseTrain),
            "repricing" => Ok(Program::Repricing),
            "raced_waits" => Ok(Program::RacedWaits),
            "member_places" => Ok(Program::MemberPlaces),
            "retry_route" => Ok(Program::RetryRoute),
            "load_point" => Ok(Program::LoadPoint),
            "wait_bounds" => Ok(Program::WaitBounds),
            "wait_bounds_long_linger" => Ok(Program::WaitBoundsLongLinger),
            "price_watch" => Ok(Program::PriceWatch),
            "fulfilment_isolated" => Ok(Program::FulfilmentIsolated),
            "fulfilment_shared_async" => Ok(Program::FulfilmentSharedAsync),
            "fulfilment_shared_thread" => Ok(Program::FulfilmentSharedThread),
            "fulfilment_mixed" => Ok(Program::FulfilmentMixed),
            "settlement" => Ok(Program::Settlement),
            "org_chart" => Ok(Program::OrgChart),
            "digest" => Ok(Program::Digest),
            "dur05_meter" => Ok(Program::Meter),
            "dur05_meter_large" => Ok(Program::MeterLarge),
            "ledger_posting" => Ok(Program::LedgerPosting),
            "approvals" => Ok(Program::Approvals),
            "approvals_one_seat" => Ok(Program::ApprovalsOneSeat),
            "quotes" => Ok(Program::Quotes),
            "failures" => Ok(Program::Failures),
            "imports" => Ok(Program::Imports),
            "invoices" => Ok(Program::Invoices),
            "publish_node" => Ok(Program::PublishNode),
            "parked_prefetch" => Ok(Program::ParkedPrefetch),
            "parked_no_prefetch" => Ok(Program::ParkedNoPrefetch),
            "queue_claim_one_seat" => Ok(Program::QueueClaimOneSeat),
            "queue_claim_prefetch" => Ok(Program::QueueClaimPrefetch),
            "queue_claim_prefetch_long_lease" => Ok(Program::QueueClaimPrefetchLongLease),
            "queue_claim_prefetch_two_patient" => Ok(Program::QueueClaimPrefetchTwoPatient),
            "queue_claim_peer" => Ok(Program::QueueClaimPeer),
            "queue_claim_peer_patient" => Ok(Program::QueueClaimPeerPatient),
            "task_timeout" => Ok(Program::TaskTimeout),
            "ignored_stop" => Ok(Program::IgnoredStop),
            "fleet_churn_mixed" => Ok(Program::FleetChurnMixed),
            "fleet_churn_isolated" => Ok(Program::FleetChurnIsolated),
            "fleet_churn_shared" => Ok(Program::FleetChurnShared),
            "joins" => Ok(Program::Joins),
            "joins_one_seat" => Ok(Program::JoinsOneSeat),
            "pipeline" => Ok(Program::Pipeline),
            "payouts" => Ok(Program::Payouts),
            "reviews" => Ok(Program::Reviews),
            "claims_desk" => Ok(Program::ClaimsDesk),
            "claims_stubborn" => Ok(Program::ClaimsStubborn),
            "fleet_caller_queued" => Ok(Program::FleetCallerQueued),
            "fleet_supervisor_queued" => Ok(Program::FleetSupervisorQueued),
            "fleet_caller_inline" => Ok(Program::FleetCallerInline),
            "refunds" => Ok(Program::Refunds),
            "recovery_chain" => Ok(Program::RecoveryChain),
            "draining_nodes" => Ok(Program::DrainingNodes),
            "region_sync" => Ok(Program::RegionSync),
            "recovery_bound" => Ok(Program::RecoveryBound),
            "batch_import" => Ok(Program::BatchImport),
            "rolling_restart" => Ok(Program::RollingRestart),
            "poison_wake_up" => Ok(Program::PoisonWakeUp),
            "lost_replies" => Ok(Program::LostReplies),
            "sweep" => Ok(Program::Sweep),
            "render_jobs" => Ok(Program::RenderJobs),
            "noisy" => Ok(Program::Noisy),
            "long_inline" => Ok(Program::LongInline),
            "one_seat" => Ok(Program::OneSeat),
            "short_linger" => Ok(Program::ShortLinger),
            "long_linger" => Ok(Program::LongLinger),
            "topologies" => Ok(Program::Topologies),
            "wake_up_seats" => Ok(Program::WakeUpSeats),
            "boot_faults" => Ok(Program::BootFaults),
            "worker_batch" => Ok(Program::WorkerBatch),
            "worker_lifecycle" => Ok(Program::WorkerLifecycle),
            "intake" => Ok(Program::Intake),
            "storefront" => Ok(Program::Storefront),
            "console" => Ok(Program::Console),
            "deploy_check" => Ok(Program::DeployCheck),
            "observed_fulfilment" => Ok(Program::ObservedFulfilment),
            "loans" => Ok(Program::Loans),
            "claim_flow" => Ok(Program::ClaimFlow),
            "body_guards" => Ok(Program::BodyGuards),
            "ending_poison" => Ok(Program::EndingPoison),
            "deploy_refusals_subset" => Ok(Program::DeployRefusalsSubset),
            "deploy_refusals_conflict" => Ok(Program::DeployRefusalsConflict),
            "pricing" => Ok(Program::Pricing),
            "monthly_report" => Ok(Program::MonthlyReport),
            "claims" => Ok(Program::Claims),
            "books" => Ok(Program::Books),
            "stops" => Ok(Program::Stops),
            "limits" => Ok(Program::Limits),
            "dock" => Ok(Program::Dock),
            "checkout" => Ok(Program::Checkout),
            "queues" => Ok(Program::Queues),
            "queue_wakes" => Ok(Program::QueueWakes),
            "claim_order" => Ok(Program::ClaimOrder),
            "begins_at_once" => Ok(Program::BeginsAtOnce),
            "queue_places_claims_ahead" => Ok(Program::QueuePlacesClaimsAhead),
            "queue_places_free_task_seats" => Ok(Program::QueuePlacesFreeTaskSeats),
            "observed_logs" => Ok(Program::ObservedLogs),
            "observed_metrics" => Ok(Program::ObservedMetrics),
            "observed_blocked" => Ok(Program::ObservedBlocked),
            "version_refusal" => Ok(Program::VersionRefusal),
            "facts_claimed" => Ok(Program::FactsClaimed),
            "facts_split" => Ok(Program::FactsSplit),
            "facts_full" => Ok(Program::FactsFull),
            "facts_without_quick" => Ok(Program::FactsWithoutQuick),
            "facts_drain" => Ok(Program::FactsDrain),
            "app_database_identity" => Ok(Program::AppDatabaseIdentity),
            "web_ui" => Ok(Program::WebUi),
            "retention" => Ok(Program::Retention),
            "retention_periods" => Ok(Program::RetentionPeriods),
            "surface_reasons" => Ok(Program::SurfaceReasons),
            "surface_reasons_crash_one" => Ok(Program::SurfaceReasonsCrashOne),
            "surface_reasons_drain_clock" => Ok(Program::SurfaceReasonsDrainClock),
            "surface_reasons_subset" => Ok(Program::SurfaceReasonsSubset),
            "surface_reasons_outbox" => Ok(Program::SurfaceReasonsOutbox),
            "surface_codes" => Ok(Program::SurfaceCodes),
            "surface_codes_inline" => Ok(Program::SurfaceCodesInline),
            "surface_codes_cluster" => Ok(Program::SurfaceCodesCluster),
            "surface_codes_iso_one" => Ok(Program::SurfaceCodesIsolatedOne),
            "surface_codes_outbox" => Ok(Program::SurfaceCodesOutbox),
            "back_office" => Ok(Program::BackOffice),
            "sched_ops" => Ok(Program::SchedOps),
            "sch_fire_atomic" => Ok(Program::FireAtomic),
            "sch_fire_daily" => Ok(Program::FireDaily),
            "capture" => Ok(Program::Capture),
            "records" => Ok(Program::Records),
            "notifications" => Ok(Program::Notifications),
            "rerun_desk" => Ok(Program::RerunDesk),
            "one_key" => Ok(Program::OneKey),
            "whole_key" => Ok(Program::WholeKey),
            "surface_ops" => Ok(Program::SurfaceOps),
            "survey" => Ok(Program::Survey),
            "nested_waits" => Ok(Program::NestedWaits),
            "siblings" => Ok(Program::Siblings),
            "fault_on_signal" => Ok(Program::FaultOnSignal),
            other => SetBuild::ALL
                .into_iter()
                .find(|build| build.program_name() == other)
                .map(Program::ScheduleSets)
                .ok_or_else(|| SelectionError::Unknown {
                    variable: PROGRAM_VARIABLE,
                    text: other.to_owned(),
                }),
        }
    }
}

/// The seat kind of the work under test (catalog dimension `mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Mode {
    /// Every attempt and every wake-up runs in a child process of its own.
    Isolated,
    /// Async bodies on the async seats of a shared child process.
    SharedAsync,
    /// Blocking bodies on the thread seats of a shared child process.
    SharedThread,
}

impl Mode {
    pub const ALL: [Mode; 3] = [Mode::Isolated, Mode::SharedAsync, Mode::SharedThread];

    pub fn name(self) -> &'static str {
        match self {
            Mode::Isolated => "isolated",
            Mode::SharedAsync => "shared_async",
            Mode::SharedThread => "shared_thread",
        }
    }

    /// The execution word of the definitions of this mode.
    pub fn execution(self) -> Execution {
        match self {
            Mode::Isolated => Execution::Isolated,
            Mode::SharedAsync | Mode::SharedThread => Execution::Shared,
        }
    }

    fn parse(text: &str) -> Result<Mode, SelectionError> {
        match text {
            "isolated" => Ok(Mode::Isolated),
            "shared_async" => Ok(Mode::SharedAsync),
            "shared_thread" => Ok(Mode::SharedThread),
            other => Err(SelectionError::Unknown {
                variable: MODE_VARIABLE,
                text: other.to_owned(),
            }),
        }
    }
}

/// Which build of the definitions a worker serves. Later scenarios add the builds of a version change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Build {
    Standard,
    /// The build with the deploy bug of the scenario.
    Bug,
    /// The fixed build of the scenario.
    Fixed,
    DeployPermit,
    DeployNotice,
    DeploySharedWorker,
    LoansUnpatched,
    LoansPatched,
    ClaimFirst,
    ClaimReordered,
    ClaimFixed,
    ClaimChangedInput,
    ClaimEarlyReturn,
    ClaimChangedOutput,
    /// `ver02_claim_flow` with an input type that does not read a stored `Claim`.
    ClaimBadRunInput,
    /// A new member with a default in the output of `assess`.
    ClaimCompatibleOutput,
    /// Only the task `intake`, with an input type that does not read a stored `Claim`.
    ClaimBadStepInput,
    PricingVersions1,
    PricingVersions12,
    PricingVersions123,
    ReportThreeSections,
    ReportFourSections,
    ReportNoReport,
    /// `ver04_monthly_report` with an input type that does not read a stored `Month`.
    ReportBadInput,
    QueOneSeat,
    QueManySeat,
}

impl Build {
    pub fn name(self) -> &'static str {
        match self {
            Build::Standard => "standard",
            Build::Bug => "bug",
            Build::Fixed => "fixed",
            Build::DeployPermit => "deploy_permit",
            Build::DeployNotice => "deploy_notice",
            Build::DeploySharedWorker => "deploy_shared_worker",
            Build::LoansUnpatched => "loans_unpatched",
            Build::LoansPatched => "loans_patched",
            Build::ClaimFirst => "claim_first",
            Build::ClaimReordered => "claim_reordered",
            Build::ClaimFixed => "claim_fixed",
            Build::ClaimChangedInput => "claim_changed_input",
            Build::ClaimEarlyReturn => "claim_early_return",
            Build::ClaimChangedOutput => "claim_changed_output",
            Build::ClaimBadRunInput => "claim_bad_run_input",
            Build::ClaimCompatibleOutput => "claim_compatible_output",
            Build::ClaimBadStepInput => "claim_bad_step_input",
            Build::PricingVersions1 => "pricing_versions_1",
            Build::PricingVersions12 => "pricing_versions_12",
            Build::PricingVersions123 => "pricing_versions_123",
            Build::ReportThreeSections => "report_three_sections",
            Build::ReportFourSections => "report_four_sections",
            Build::ReportNoReport => "report_no_report",
            Build::ReportBadInput => "report_bad_input",
            Build::QueOneSeat => "que_one_seat",
            Build::QueManySeat => "que_many_seat",
        }
    }

    fn parse(text: &str) -> Result<Build, SelectionError> {
        match text {
            "standard" => Ok(Build::Standard),
            "bug" => Ok(Build::Bug),
            "fixed" => Ok(Build::Fixed),
            "deploy_permit" => Ok(Build::DeployPermit),
            "deploy_notice" => Ok(Build::DeployNotice),
            "deploy_shared_worker" => Ok(Build::DeploySharedWorker),
            "loans_unpatched" => Ok(Build::LoansUnpatched),
            "loans_patched" => Ok(Build::LoansPatched),
            "claim_first" => Ok(Build::ClaimFirst),
            "claim_reordered" => Ok(Build::ClaimReordered),
            "claim_fixed" => Ok(Build::ClaimFixed),
            "claim_changed_input" => Ok(Build::ClaimChangedInput),
            "claim_early_return" => Ok(Build::ClaimEarlyReturn),
            "claim_changed_output" => Ok(Build::ClaimChangedOutput),
            "claim_bad_run_input" => Ok(Build::ClaimBadRunInput),
            "claim_compatible_output" => Ok(Build::ClaimCompatibleOutput),
            "claim_bad_step_input" => Ok(Build::ClaimBadStepInput),
            "pricing_versions_1" => Ok(Build::PricingVersions1),
            "pricing_versions_12" => Ok(Build::PricingVersions12),
            "pricing_versions_123" => Ok(Build::PricingVersions123),
            "report_three_sections" => Ok(Build::ReportThreeSections),
            "report_four_sections" => Ok(Build::ReportFourSections),
            "report_no_report" => Ok(Build::ReportNoReport),
            "report_bad_input" => Ok(Build::ReportBadInput),
            "que_one_seat" => Ok(Build::QueOneSeat),
            "que_many_seat" => Ok(Build::QueManySeat),
            other => Err(SelectionError::Unknown {
                variable: BUILD_VARIABLE,
                text: other.to_owned(),
            }),
        }
    }
}

/// One worker selection: the three environment variables of a worker process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Selection {
    pub program: Program,
    pub mode: Mode,
    pub build: Build,
}

/// Why the environment holds no selection. Nothing was started.
#[derive(Debug, PartialEq, Eq)]
pub enum SelectionError {
    /// The variable is not set (or is not UTF-8 text).
    Missing { variable: &'static str },
    /// The variable names no program, mode or build.
    Unknown {
        variable: &'static str,
        text: String,
    },
}

impl fmt::Display for SelectionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SelectionError::Missing { variable } => write!(formatter, "{variable} is not set"),
            SelectionError::Unknown { variable, text } => {
                write!(formatter, "{variable}={text:?} names nothing")
            }
        }
    }
}

impl std::error::Error for SelectionError {}

fn read_variable(variable: &'static str) -> Result<String, SelectionError> {
    std::env::var(variable).map_err(|_| SelectionError::Missing { variable })
}

impl Selection {
    pub fn standard(program: Program, mode: Mode) -> Selection {
        Selection {
            program,
            mode,
            build: Build::Standard,
        }
    }

    /// The environment of the worker process that serves this selection.
    pub fn environment(self) -> [(&'static str, &'static str); 3] {
        [
            (PROGRAM_VARIABLE, self.program.name()),
            (MODE_VARIABLE, self.mode.name()),
            (BUILD_VARIABLE, self.build.name()),
        ]
    }

    pub fn from_environment() -> Result<Selection, SelectionError> {
        Ok(Selection {
            program: Program::parse(&read_variable(PROGRAM_VARIABLE)?)?,
            mode: Mode::parse(&read_variable(MODE_VARIABLE)?)?,
            build: Build::parse(&read_variable(BUILD_VARIABLE)?)?,
        })
    }
}
