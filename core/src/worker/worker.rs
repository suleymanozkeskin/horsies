//! The worker: claims rows, runs each task in a child process of the
//! executor, and writes how each attempt ended.
//!
//! User code never runs in the worker process. The worker starts the
//! children of its profile before any database work, then claims with the
//! budgets of the children in service, submits each row to the pool of its
//! kind, and settles each end with the outcome writer. In soft-cap mode a
//! row of a capped queue waits in the parent until its queue's count leaves
//! room (`queue_cap_hold`).

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;
use std::time::Duration;

use chrono::Utc;
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, Notify};
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::attempt_writes::ClaimHolder;
use crate::broker::claims::{
    ClaimClasses, ClaimPassRequest, ClaimRead, ClaimedRow, LocalTaken, SkippedTaskNames,
    MAX_SKIPPED_TASK_NAMES,
};
use crate::broker::health::WORKER_PING_CHANNEL;
use crate::broker::process_listener::{default_payload_capacity, fixed_channel};
use crate::broker::release_line::{
    LineCheckError, LineRole, ReleaseLineRefusal, StoredLine, RELEASE_LINE,
};
use crate::broker::stale_recovery::{mark_worker_draining, requeue_own_claims_at_stop, DrainMark};
use crate::broker::{BrokerError, PostgresBroker, SchemaInitializationMode};
use crate::core::config::app::AppConfig;
use crate::core::config::worker_profile::{describe_task_limit, SelectedProfile, TaskLimitSetting};
use crate::core::history::maintenance::coverage::{CoverageRequest, StartupCoverageOutcome};
use crate::db::{
    ChannelName, CheckoutClass, ConnectPlan, ParameterType, PayloadEvent, PayloadFilter,
    PayloadSubscription, Reserve, TypedStatement, WakeEvent, WakeSubscription,
    WORST_END_AFTER_DEADLINE,
};
use crate::process_exit::ProcessExit;
use crate::telemetry::labels::{ClaimPassResult, ReleaseReason};
use crate::telemetry::worker::{EventQueue, TelemetryOn, WorkerTelemetry};
use crate::worker::backoff::RetryBackoff;
use crate::worker::cancel_router::{spawn_cancel_router, BrokerClaimStates, CANCEL_CHANNEL};
use crate::worker::children::{
    attempt_end, baseline_limits, claim_budget, exit_not_seen, finalize_queue_bound,
    handler_child_config, pending_task_limit, plan_placement, preload_plan, ChildLaunch,
    ChildrenStopped, PoolFacts, WorkerChildren,
};
use crate::worker::claim_pass::{
    claim_for_dispatch, BrokerClaimSteps, ClaimBatchLimit, ClaimPassCounts, ClaimPassEnd,
    EndpointStepTurn, NameAnswer, RegisteredClasses,
};
use crate::worker::claim_skips::{LearnedSkips, SKIP_SPAN};
use crate::worker::config::WorkerConfig;
use crate::worker::end_write_span::{EndHolding, HeldSpan, SingleSendSpan};
use crate::worker::error::WorkerError;
use crate::worker::executor::handler_child::{
    HandlerChildMetrics, HandlerChildRun, HandlerChildStopped, HandlerChildView,
};
use crate::worker::executor::placement::WorkerThreads;
use crate::worker::executor::protocol::TaskInputText;
use crate::worker::executor::slots::outcome::EndWrites;
use crate::worker::executor::slots::route::ClaimPlan;
use crate::worker::executor::slots::{
    describe_claim_plan, guard_new_kind_baselines, start_children, unserved_classes_line,
    watched_placement, AttemptEnd, BaselineOverLimit, ChildrenStart, ChildrenStartFailed,
    ClaimRoute, Claimed, ClaimedTask, NotRunCause, OrphanSelfHeal, OutcomeWriter, PlacementReceipt,
    PoolBoard, PoolFailure, PoolStopReport, RetryFacts, Settlement, Submitted,
};
use crate::worker::executor::supervisor::{
    PreloadMode, PreloadStart, PreloadUnsupported, Spawner, SpawnerHandle, SpawnerStopReport,
    CHILD_KILL_WAIT,
};
use crate::worker::finalize_batch::statement::WorkerPoolSuccessWrite;
use crate::worker::finalize_batch::stop::{drain_then_close, DrainEnd, OutcomeWritesStopped};
use crate::worker::finalize_batch::{CloseReport, FinalizeBatcher, FlusherBound};
use crate::worker::heartbeat::spawn_claimer_heartbeat;
use crate::worker::held_ends::{claim_gate, ClaimGate, HeldEnds, HeldEndsCapacity};
use crate::worker::liveness::{
    liveness_connect_plan, start_liveness_lock, CapabilityTooLarge, HeldWork, LeftWork,
    LivenessEnd, LivenessExitFacts, LivenessLineRefusal, LivenessRecord, LivenessRule,
    LivenessStartError, LockHoldView, RideThrough, StartedLivenessLock, StopOutcome,
    WorkerCapability, RELEASE_LINE_SUPERSEDED_EXIT_CODE,
};
use crate::worker::metrics_endpoint::WorkerEndpoint;
use crate::worker::name_waits::{log_waits_learned, NameWaits};
use crate::worker::profile_fit::{log_connection_fit_at_boot, log_memory_fit_at_boot};
use crate::worker::queue_cap_hold::{admit_held_rows, QueueCapHold, StartCheckCaps, StartCount};
use crate::worker::recovery::early_coverage::EarlyCoverageWake;
use crate::worker::recovery::{new_reaper_health, spawn_reaper, ReaperHealth};
use crate::worker::retry::read_stored_options;
use crate::worker::run_end::{
    run_end_of, RunPhase, SupersededReason, WorkerRunCompleted, WorkerRunEnd,
};
use crate::worker::runner_beats::{
    launch_runner_beats, runner_beat_pool, BeatSender, FailClosedState, FailClosedStop,
    LiveDispatches, RunnerBeatWatch, StaleRunningRecovery,
};
use crate::worker::stop_bounds::{
    ClaimPassBound, EndWriteBounds, OwnClaimsRelease, StopBounds, StopClaims,
};
use crate::worker::worker_state::ClaimColumns;
use crate::workflow_engine::child_spec::ChildSpecSource;

/// How one turn of the claim loop's pass ended.
#[derive(Debug)]
enum ClaimTurn {
    /// The pass ran: what it did.
    Passed(ClaimPassCounts),
    /// The stop cut the pass after the statement it was in: its `claimed`
    /// rows were not dispatched.
    CutAtStop { claimed: usize },
    /// The return of unregistered claims failed: the registered rows of the
    /// pass were dispatched, and the unregistered claims stay with this
    /// worker. The loop treats `error` as a failed pass (its backoff).
    ReturnFailed {
        counts: ClaimPassCounts,
        error: WorkerError,
    },
}

impl ClaimTurn {
    /// The rows the claim statement of the pass took.
    fn claimed(&self) -> usize {
        match self {
            ClaimTurn::Passed(counts) | ClaimTurn::ReturnFailed { counts, .. } => counts.claimed,
            ClaimTurn::CutAtStop { claimed } => *claimed,
        }
    }
}

/// How long the stop waits for the spawner thread to reap every child.
pub const SPAWNER_STOP_WAIT: Duration = CHILD_KILL_WAIT;

/// The error text of a failed start hook (Python `_HOOK_FAILURE_MESSAGE`).
pub const CHILD_HOOK_FAILURE_MESSAGE: &str = "on_child_start hook failed in a worker \
     child (see the child log line above for the hook name); fix the hook, the worker will not \
     restart-loop on it";

/// Decode a liveness ping and reply when it is a broadcast or addressed to
/// this worker.
///
/// A reply proves this worker's event loop is responsive and that it can reach
/// Postgres (the pong travels through `pool`). Malformed pings and pings
/// addressed to another worker are dropped silently. Mirrors Python's
/// `_handle_ping`.
/// Derive a stable 64-bit advisory key from a label (first 8 bytes of SHA-256).
fn advisory_key_from(label: &str) -> i64 {
    let mut hasher = Sha256::new();
    hasher.update(label.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    i64::from_be_bytes(bytes)
}

/// The global claim-serialization key.
///
/// A constant key (not derived from the DSN) so every worker on the same database
/// contends on the same lock regardless of DSN spelling (host vs IP, pooler
/// frontend vs direct). Parity with horsies PR #101 c1c9e2d8.
fn advisory_key_global() -> i64 {
    advisory_key_from("horsies:claim:v1")
}

/// A per-queue claim-serialization key (separate hash namespace from the global
/// key so the two families never collide). Parity with horsies PR #125.
fn advisory_key_queue(queue: &str) -> i64 {
    advisory_key_from(&format!("horsies:claim:queue:v1:{}", queue))
}

/// Advisory lock keys a claim pass must hold for consistent cap accounting.
///
/// The lock exists only to make cap accounting consistent across workers; when no
/// cap applies, `FOR UPDATE SKIP LOCKED` alone prevents double-claims (empty result).
///
/// - `cluster_wide_cap` set → the single global key (the global in-flight count is
///   a cluster invariant that subsumes per-queue caps).
/// - else → one key per **capped queue in the actual claim list** (a queue present
///   in `queue_max_concurrency`), sorted ascending so multi-key acquisition is
///   deadlock-free, and deduped. Workers claiming disjoint capped queues do not
///   serialize against each other.
/// - else (no caps configured) → no keys.
///
/// Per-queue caps are keyed on `queue_max_concurrency` membership, independent of
/// `queue_priorities`, so a cap is enforced in both round-robin and priority modes.
/// Rolling-deploy skew: old workers (global key) and new workers (per-queue keys)
/// don't contend, so a per-queue cap can briefly overshoot by up to one pass's
/// batch during a rollout.
/// Queues a claim pass services, in claim order.
///
/// Round-robin mode (no `queue_priorities`) keeps the configured order and
/// services every listed queue; per-queue caps are enforced downstream via
/// `queue_max_concurrency` membership, so no filtering is needed. Priority
/// mode keeps queues carrying a priority OR a max_concurrency cap and sorts
/// by priority — a cap-only queue sorts into the default priority bucket
/// (100) so its cap is enforced rather than the queue being silently starved
/// (parity with horsies PR #166; sort is stable, ties keep configured order).
///
/// Divergence from Python #166: a cap-only config (caps set, no priorities)
/// stays in round-robin mode here and still services uncapped queues; Python
/// switches to custom mode and drops them. Rust's cap accounting is keyed on
/// `queue_max_concurrency` alone, so caps are enforced in both modes.
/// The lease of every claim: `claim_lease_ms`, or [`DEFAULT_CLAIM_LEASE_MS`]
/// when it is not set. Every claim is lease-bounded, in hard-cap and soft-cap
/// mode alike, so a crashed worker's claims become reclaimable.
fn effective_claim_lease_ms(app_config: &AppConfig) -> u32 {
    app_config
        .claim_lease_ms
        .unwrap_or(crate::core::defaults::DEFAULT_CLAIM_LEASE_MS)
}

/// The lease of a claim pass. The config refuses a zero `claim_lease_ms` when
/// it is loaded, and the default is positive, so zero here is a defect.
fn claim_lease(app_config: &AppConfig) -> std::num::NonZeroU32 {
    match std::num::NonZeroU32::new(effective_claim_lease_ms(app_config)) {
        Some(lease) => lease,
        None => unreachable!("claim_lease_ms of 0 is refused when the config is loaded"),
    }
}

/// The bound of each check of a worker start that runs no DDL: the client
/// family read, and the release line read of a handle that installs no
/// schema. The schema install and the coverage pass have no bound of the
/// start: each of their steps has its own ([`Worker::start_database`]), so
/// a migration that runs longer than this bound is not cut and retried.
const START_CHECK_TIMEOUT: Duration = Duration::from_secs(30);

/// How the worker start ended without an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartOutcome {
    /// The database steps completed; the worker goes on to listen and claim.
    Started,
    /// A stop was requested while a retry waited; the worker does not start.
    StopRequested,
}

/// How one attempt of the database start steps ([`Worker::start_database`])
/// ended without an error.
#[derive(Debug, Clone, PartialEq, Eq)]
enum DatabaseStart {
    /// A heartbeat leaf covers the present instant: the worker goes on.
    Ready,
    /// The startup coverage found the coverage gate held by another process,
    /// and no heartbeat leaf for the present instant
    /// ([`StartupCoverageOutcome::GateBusy`]). The start tries again after a
    /// backoff.
    CoverageGateBusy,
    /// The startup coverage found the heartbeat leaf `leaf_name` busy on
    /// each try, and no heartbeat leaf for the present instant
    /// ([`StartupCoverageOutcome::HeartbeatLeafBusy`]). The start tries
    /// again after a backoff.
    HeartbeatLeafBusy { leaf_name: String },
}

/// Why an attempt of the database start did not start the worker, when the
/// start can try again.
#[derive(Debug)]
enum StartRetryCause {
    /// [`DatabaseStart::CoverageGateBusy`].
    CoverageGateBusy,
    /// [`DatabaseStart::HeartbeatLeafBusy`].
    HeartbeatLeafBusy { leaf_name: String },
    /// A retryable error, or a check that runs no DDL over
    /// [`START_CHECK_TIMEOUT`] ([`WorkerError::StartTimedOut`]). Boxed: the
    /// error is large, and this value lives only for one retry.
    Failed(Box<WorkerError>),
}

impl StartRetryCause {
    /// The error of the start when no retry is left. `waited` is the time
    /// since the first attempt, and `attempts` counts the attempts.
    fn into_final_error(self, waited: Duration, attempts: u64) -> WorkerError {
        match self {
            Self::CoverageGateBusy => WorkerError::CoverageGateBusy { waited, attempts },
            Self::HeartbeatLeafBusy { leaf_name } => WorkerError::HeartbeatLeafBusy {
                leaf_name,
                waited,
                attempts,
            },
            Self::Failed(error) => *error,
        }
    }

    /// The one log line of a retry: an info line for the busy coverage gate,
    /// which another process holds while it creates the leaves, and for a
    /// busy heartbeat leaf, whose lock another session holds; an error line
    /// for an error. `attempt` counts the retries so far.
    fn log_retry(&self, wait: Duration, attempt: u64) {
        match self {
            Self::CoverageGateBusy => tracing::info!(
                attempt,
                retry_in_ms = wait.as_millis(),
                "Worker start waits for the partition coverage gate: another process creates \
                 the history partitions (coverage_gate_busy). Trying again in {} ms",
                wait.as_millis(),
            ),
            Self::HeartbeatLeafBusy { leaf_name } => tracing::info!(
                attempt,
                leaf_name = %leaf_name,
                retry_in_ms = wait.as_millis(),
                "Worker start waits for the heartbeat leaf {leaf_name}: another session holds \
                 its lock (heartbeat_leaf_busy). Trying again in {} ms",
                wait.as_millis(),
            ),
            Self::Failed(error) => tracing::error!(
                %error,
                attempt,
                delay_s = format!("{:.1}", wait.as_secs_f64()),
                "Worker start failed: {error}. Retrying in {:.1}s (attempt {attempt})",
                wait.as_secs_f64(),
            ),
        }
    }
}

/// Run `check`, one check of the worker start that runs no DDL, within
/// `bound`. A check over the bound is dropped: its connection closes, and
/// the server rolls back what it did not commit.
///
/// Errors: the broker error of the check; [`WorkerError::StartTimedOut`]
/// when the check did not end within `bound` (retryable).
async fn bounded_start_check(
    bound: Duration,
    check: impl Future<Output = Result<(), BrokerError>>,
) -> Result<(), WorkerError> {
    match tokio::time::timeout(bound, check).await {
        Ok(checked) => Ok(checked?),
        Err(_elapsed) => Err(WorkerError::StartTimedOut { bound }),
    }
}

/// The worker error of `failed`, a take of the liveness lock that did not
/// start.
///
/// - The line refused the take as not yet advanced, and the stored line
///   migrates: one read of the failure record of the advance. A recorded
///   failure is [`WorkerError::Broker`] with
///   [`BrokerError::ReleaseLineMigrationFailed`]; no record, or a read that
///   fails (logged), keeps [`WorkerError::LivenessLock`].
/// - Every other failure is [`WorkerError::LivenessLock`], with no read.
///
/// Reads only. Nothing was written.
async fn liveness_start_error(broker: &PostgresBroker, failed: LivenessStartError) -> WorkerError {
    match failed {
        LivenessStartError::ReleaseLine(
            refusal @ LivenessLineRefusal::NotYetAdvanced { own_line, stored },
        ) => {
            let line_refusal = ReleaseLineRefusal::NotYetAdvanced {
                stored: StoredLine::Stage(stored),
                own_line,
            };
            match broker.refused_with_record(line_refusal).await {
                LineCheckError::MigrationFailed(failure) => {
                    WorkerError::Broker(BrokerError::ReleaseLineMigrationFailed(failure))
                }
                LineCheckError::Refused(_)
                | LineCheckError::Changed
                | LineCheckError::InstallLock { .. }
                | LineCheckError::Statement(_)
                | LineCheckError::RowDecode(_) => {
                    WorkerError::LivenessLock(LivenessStartError::ReleaseLine(refusal))
                }
            }
        }
        other @ (LivenessStartError::ReleaseLine(LivenessLineRefusal::Superseded { .. })
        | LivenessStartError::Plan(_)
        | LivenessStartError::Lock(_)
        | LivenessStartError::WatchThread(_)) => WorkerError::LivenessLock(other),
    }
}

fn compute_ordered_queues(
    queues: &[String],
    queue_priorities: &std::collections::HashMap<String, i32>,
    queue_max_concurrency: &std::collections::HashMap<String, u32>,
) -> Vec<String> {
    if queue_priorities.is_empty() {
        return queues.to_vec();
    }
    let mut kept: Vec<String> = queues
        .iter()
        .filter(|q| queue_priorities.contains_key(*q) || queue_max_concurrency.contains_key(*q))
        .cloned()
        .collect();
    kept.sort_by_key(|q| queue_priorities.get(q).copied().unwrap_or(100));
    kept
}

fn compute_claim_lock_keys(
    cluster_wide_cap: Option<u32>,
    ordered_queues: &[String],
    queue_max_concurrency: &std::collections::HashMap<String, u32>,
) -> Vec<i64> {
    if cluster_wide_cap.is_some() {
        return vec![advisory_key_global()];
    }
    let mut keys: Vec<i64> = ordered_queues
        .iter()
        .filter(|q| queue_max_concurrency.contains_key(*q))
        .map(|q| advisory_key_queue(q))
        .collect();
    keys.sort_unstable();
    keys.dedup();
    keys
}

/// The pong of a ping: `$1` the reply channel of the request, `$2` the pong
/// JSON.
static NOTIFY_WORKER_PONG: TypedStatement = TypedStatement::new(
    "notify_worker_pong",
    "SELECT set_config('synchronous_commit', 'off', true), pg_notify($1, $2)",
    &[ParameterType::Text, ParameterType::Text],
);

/// Answer one ping addressed to this worker (or to every worker) with one
/// `pg_notify` on the main core pool of `broker`, in autocommit. A payload
/// that does not parse, or a ping for another worker, is answered with
/// nothing.
///
/// Errors: `BrokerError::Serialization` for a pong that does not encode;
/// `BrokerError::PoolSettings` when a closed handle cannot open its pools
/// again; `BrokerError::Statement` for a failed `pg_notify`. The sender of
/// an unanswered ping times out.
async fn handle_worker_ping(
    broker: &PostgresBroker,
    worker_id: &str,
    hostname: &str,
    pid: i32,
    raw_payload: &str,
) -> Result<(), crate::broker::BrokerError> {
    let request: crate::broker::health::WorkerPingRequest = match serde_json::from_str(raw_payload)
    {
        Ok(request) => request,
        Err(e) => {
            tracing::warn!(error = %e, "Discarding invalid ping payload: {e}");
            return Ok(());
        }
    };

    if let Some(target) = &request.target_worker_id {
        if target != worker_id {
            return Ok(()); // addressed to a different worker
        }
    }

    let pong = crate::broker::health::WorkerPongPayload {
        correlation_id: request.correlation_id,
        worker_id: worker_id.to_owned(),
        hostname: hostname.to_owned(),
        pid,
    };
    let payload =
        serde_json::to_string(&pong).map_err(crate::broker::BrokerError::Serialization)?;

    let (open, _notice) = broker.core_pools_for_notice()?;
    let statement = &NOTIFY_WORKER_PONG;
    let bound = statement
        .bind()
        .value(&request.reply_channel)
        .value(&payload)
        .finish();
    broker.statement_log().log(statement);
    let _notified = open
        .main()
        .execute(
            CheckoutClass::Batch,
            &bound,
            open.main().worker_parent_work_deadline(),
        )
        .await?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
enum ClaimWake {
    Cancelled,
    CapacityReleased,
    /// A child became ready to take a task after a boot: a recycled child,
    /// a replacement after a loss, or a slot back from down (#1148).
    ChildReady,
    DatabaseNotification,
    /// The listener reconnected: a notification may have been lost, so the
    /// loop claims at once.
    ListenerGap,
    /// The liveness lock is confirmed held again after a loss: the gate that
    /// it closed is open again.
    LivenessRegained,
    ListenerClosed,
    PollElapsed,
}

impl ClaimWake {
    fn from_listener(event: WakeEvent) -> ClaimWake {
        match event {
            WakeEvent::Notified => ClaimWake::DatabaseNotification,
            WakeEvent::Gap => ClaimWake::ListenerGap,
            WakeEvent::Stopped => ClaimWake::ListenerClosed,
        }
    }
}

/// One pending wait of [`ClaimWakes::next`].
type QueueWait<'a> = Pin<Box<dyn Future<Output = WakeEvent> + Send + 'a>>;

/// The claim wakes of a worker: one wake subscription per queue channel
/// `task_queue_<queue>` on the broker's listener. A wake subscription holds
/// at most one pending signal, so a burst of inserts on one queue wakes the
/// claim loop once.
struct ClaimWakes {
    subscriptions: Vec<WakeSubscription>,
}

impl ClaimWakes {
    /// The next event of any queue. Cancel-safe: a subscription's `recv`
    /// keeps its signal when it is dropped before it returns. With no
    /// subscription it never returns.
    async fn next(&self) -> WakeEvent {
        let mut waits: Vec<QueueWait<'_>> = self
            .subscriptions
            .iter()
            .map(|subscription| Box::pin(subscription.recv()) as QueueWait<'_>)
            .collect();
        std::future::poll_fn(|context| {
            for wait in waits.iter_mut() {
                if let Poll::Ready(event) = wait.as_mut().poll(context) {
                    return Poll::Ready(event);
                }
            }
            Poll::Pending
        })
        .await
    }

    /// Takes at most `limit` signals that are already pending on the queues,
    /// so one claim pass answers a burst on several queues (Python's
    /// `coalesce_notifies`). Waits for nothing. A stop is not taken: a stopped
    /// subscription reads `Stopped` again at the next wait.
    async fn drain_pending(&self, limit: u32) {
        let mut drained: u32 = 0;
        for subscription in &self.subscriptions {
            if drained >= limit {
                return;
            }
            match tokio::time::timeout(Duration::ZERO, subscription.recv()).await {
                Ok(WakeEvent::Notified | WakeEvent::Gap) => drained += 1,
                Ok(WakeEvent::Stopped) | Err(_) => {}
            }
        }
    }
}

/// Runs `settle`, the write of the end of one dispatched run, then takes the
/// run out of the start check (`count`) and wakes the claim loop
/// (`capacity_released`, Python `_capacity_released`, which every finalizer
/// sets). Every end of a run, a success, a failure or a run that reached no
/// child, ends with this wake, so a free slot or seat is claimed again before
/// the poll interval. The run leaves the start check before the wake, so the
/// pass that the wake runs counts without it.
async fn settle_then_release(
    settle: impl Future<Output = ()>,
    count: StartCount,
    capacity_released: Arc<Notify>,
) {
    settle.await;
    drop(count);
    capacity_released.notify_one();
}

/// The next wake of the claim loop: a stop, the end of an outcome write
/// (`capacity_released`), a child ready after a boot (`board`), a queue
/// notification, or the poll interval.
async fn wait_for_claim_wake(
    cancel: &CancellationToken,
    capacity_released: &Notify,
    board: &PoolBoard,
    claim_wakes: &ClaimWakes,
    poll_interval: Duration,
) -> ClaimWake {
    tokio::select! {
        _ = cancel.cancelled() => ClaimWake::Cancelled,
        _ = capacity_released.notified() => ClaimWake::CapacityReleased,
        () = board.child_ready() => ClaimWake::ChildReady,
        event = claim_wakes.next() => ClaimWake::from_listener(event),
        _ = tokio::time::sleep(poll_interval) => ClaimWake::PollElapsed,
    }
}

/// What the claim gate of the claim loop reads ([`claim_gate`]).
#[derive(Clone, Copy)]
struct ClaimGateInputs<'a> {
    /// The liveness lock as its holder last found it.
    lock: &'a LockHoldView,
    /// The ends whose writes wait.
    held_ends: &'a HeldEnds,
}

/// Whether the claim loop last found its gate open or closed: the gate is
/// logged when it changes, not at each turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GateSeen {
    Open,
    Closed,
}

/// Log the change from `previous` to `gate`, and return what was seen now.
/// A closed gate that changes its cause is not logged again.
fn note_claim_gate(previous: GateSeen, gate: ClaimGate) -> GateSeen {
    match (previous, gate) {
        (GateSeen::Open, ClaimGate::Open) => GateSeen::Open,
        (GateSeen::Closed, ClaimGate::Open) => {
            tracing::info!("the claim gate is open again; the worker claims again");
            GateSeen::Open
        }
        (GateSeen::Open, ClaimGate::LivenessNotHeld) => {
            tracing::warn!(
                "the worker liveness lock is not confirmed held; the worker claims nothing \
                 until it holds the lock again",
            );
            GateSeen::Closed
        }
        (GateSeen::Open, ClaimGate::HeldEndsFull { held }) => {
            tracing::warn!(
                held_ends = held.get(),
                "the worker holds {held} ends whose writes wait, its most; it claims nothing \
                 until one is written or given up",
            );
            GateSeen::Closed
        }
        (GateSeen::Open, ClaimGate::HeldBytesFull { held_bytes, budget }) => {
            tracing::warn!(
                held_bytes = held_bytes.size_bytes(),
                budget_bytes = budget.size().size_bytes(),
                "the held ends hold {} of {} bytes of results whose writes wait; the free part \
                 of held_results_budget is below one seat's share, so the worker claims nothing \
                 until results are written or given up",
                held_bytes.size_bytes(),
                budget.size().size_bytes(),
            );
            GateSeen::Closed
        }
        (
            GateSeen::Closed,
            ClaimGate::LivenessNotHeld
            | ClaimGate::HeldEndsFull { .. }
            | ClaimGate::HeldBytesFull { .. },
        ) => GateSeen::Closed,
    }
}

/// Why the children stopped the worker while it ran (Python
/// `_slot_failure_loop`, `_stop_for_baseline`).
#[derive(Debug, Clone, PartialEq)]
enum ChildrenStop {
    /// A start hook failed in a replacement child: a graceful stop, with no
    /// restart loop (Python `_stop_for_child_hook_failure`).
    HookFailed,
    /// No replacement child can start: the worker exits non-zero.
    PoolFailed(PoolFailure),
    /// The first child of a kind that was down at the first start has a
    /// baseline at or above the memory limit of its kind.
    BaselineOverLimit(BaselineOverLimit),
}

/// The first reason the children gave to stop the worker.
#[derive(Clone, Default)]
struct ChildrenStopCell(Arc<Mutex<Option<ChildrenStop>>>);

impl ChildrenStopCell {
    /// Keep `stop` when no reason is kept yet, then stop the worker.
    fn stop_worker(&self, stop: ChildrenStop, cancel: &CancellationToken) {
        {
            let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            if kept.is_none() {
                *kept = Some(stop);
            }
        }
        cancel.cancel();
    }

    fn take(&self) -> Option<ChildrenStop> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).take()
    }
}

/// End the worker when no replacement child can start (Python
/// `_slot_failure_loop`). A failed start hook stops it gracefully; any other
/// failure makes the worker exit non-zero. Returns at the stop.
async fn watch_pool_failure(
    board: Arc<PoolBoard>,
    stops: ChildrenStopCell,
    cancel: CancellationToken,
) {
    tokio::select! {
        () = cancel.cancelled() => {}
        failure = board.wait_failed() => {
            let stop = match failure {
                PoolFailure::ChildHookFailed => {
                    tracing::error!("Stopping worker: {CHILD_HOOK_FAILURE_MESSAGE}");
                    ChildrenStop::HookFailed
                }
                failure @ (PoolFailure::BootAttemptsExhausted { .. }
                | PoolFailure::SlotDefectsRepeated { .. }) => {
                    tracing::error!(
                        "Background task 'slot-failure-watch' hit a process-fatal error; \
                         stopping worker: worker child start failed: {failure}"
                    );
                    ChildrenStop::PoolFailed(failure)
                }
            };
            stops.stop_worker(stop, &cancel);
        }
    }
}

/// Run the memory baseline guard on the first child of each kind that was
/// down at the first start (Python `_new_kind_baseline_loop`). A breach stops
/// the worker, which exits non-zero after the drain. Returns at the stop.
async fn watch_new_kind_baselines(
    board: Arc<PoolBoard>,
    limits: crate::worker::executor::slots::BaselineLimits,
    stops: ChildrenStopCell,
    cancel: CancellationToken,
) {
    tokio::select! {
        () = cancel.cancelled() => {}
        over = guard_new_kind_baselines(&board, &limits) => {
            stops.stop_worker(ChildrenStop::BaselineOverLimit(over), &cancel);
        }
    }
}

/// What the start of the preload process means for the worker (Python
/// `SlotPool._start_preload`). Only the `app` mode refuses: the user chose
/// it, so its failure is reported. In the `library` mode a failure costs
/// child start time, so children use `exec` and the worker goes on.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PreloadOutcome {
    /// Children fork from the preload process.
    Forks,
    /// Children use `exec`; `warning` is logged when there is one.
    Exec { warning: Option<String> },
    /// The worker fails before any child starts.
    Refused { reason: String },
}

/// The outcome of a preload start in `mode`. Pure.
fn preload_outcome(mode: PreloadMode, start: PreloadStart) -> PreloadOutcome {
    match (mode, start) {
        (_, PreloadStart::Ready { .. }) => PreloadOutcome::Forks,
        #[cfg(any(test, not(target_os = "linux")))]
        (
            PreloadMode::App,
            PreloadStart::Unsupported(PreloadUnsupported::NotLinux { platform }),
        ) => PreloadOutcome::Exec {
            warning: Some(format!(
                "App preload needs Linux, this is {platform}. Using exec."
            )),
        },
        #[cfg(any(test, not(target_os = "linux")))]
        (PreloadMode::Library, PreloadStart::Unsupported(PreloadUnsupported::NotLinux { .. })) => {
            PreloadOutcome::Exec { warning: None }
        }
        #[cfg(any(test, target_os = "linux"))]
        (_, PreloadStart::Unsupported(PreloadUnsupported::MissingKernelSupport { reason })) => {
            PreloadOutcome::Exec {
                warning: Some(format!(
                    "Child preload cannot run on this host: {reason}. Using exec."
                )),
            }
        }
        (PreloadMode::App, PreloadStart::Refused { reason })
        | (PreloadMode::App, PreloadStart::StartFailed { detail: reason }) => {
            PreloadOutcome::Refused { reason }
        }
        (PreloadMode::Library, PreloadStart::Refused { reason }) => PreloadOutcome::Exec {
            warning: Some(format!(
                "No preload parent, using exec: the preload process refused: {reason}"
            )),
        },
        (PreloadMode::Library, PreloadStart::StartFailed { detail }) => PreloadOutcome::Exec {
            warning: Some(format!("No preload parent, using exec: {detail}")),
        },
        (_, PreloadStart::SpawnerStopped) => PreloadOutcome::Exec {
            warning: Some(
                "No preload parent, using exec: the spawner stopped during the preload start"
                    .to_owned(),
            ),
        },
    }
}

/// What the liveness lock of a worker starts from: the plan of its session
/// connection and the ride-through of the worker. Built before the worker
/// starts anything.
struct LivenessSetup {
    plan: Arc<ConnectPlan>,
    ride_through: RideThrough,
}

/// What each take of the liveness lock writes beyond the ride-through: the
/// bound of the stop until the lock is free, and the worker's capability.
struct LivenessTake<'a> {
    lock_release_bound: Duration,
    capability: &'a WorkerCapability,
}

/// The children of a started worker, the spawner thread that starts them,
/// the registry of the tasks that children hold, and the handler child.
struct RunningChildren {
    children: WorkerChildren,
    spawner: Spawner,
    live: LiveDispatches,
    handler: RunningHandlerChild,
}

/// The handler child of a worker, chosen when the worker is built.
pub(crate) enum HandlerChildSetup {
    /// No event handler and no worker-ended span: no child and no event
    /// queue.
    NoHandlerChild,
    /// One handler child, which reads the event queue of the telemetry
    /// value of the worker.
    HandlerChild(std::sync::Mutex<HandlerChildStart>),
}

/// The parts of the handler child before and after its start.
pub(crate) enum HandlerChildStart {
    /// The child has not started: the reader's end of the event queue and
    /// the metric handles of the child.
    NotStarted {
        queue: EventQueue,
        metrics: HandlerChildMetrics,
    },
    /// A run of this worker started the child. The queue went with it, so a
    /// later run of the same worker has no handler child.
    Started,
}

/// The handler child of a run.
enum RunningHandlerChild {
    /// The worker has no handler child, or an earlier run of it took the
    /// child.
    NotRun,
    Running(HandlerChildRun),
}

impl RunningHandlerChild {
    /// The state of the child, for the worker snapshot.
    fn view(&self) -> HandlerChildView {
        match self {
            Self::NotRun => HandlerChildView::off(),
            Self::Running(run) => run.view(),
        }
    }

    /// Wait for the end of the first boot of the child, at most its ready
    /// bound, or for the stop. The worker claims after it in every case.
    async fn first_boot(&self, cancel: &CancellationToken) {
        match self {
            Self::NotRun => {}
            Self::Running(run) => {
                tokio::select! {
                    _state = run.first_boot() => {}
                    () = cancel.cancelled() => {}
                }
            }
        }
    }

    /// Stop the child within its stop bounds; never fails. A supervision
    /// past its bounds is aborted and logged by the stop.
    async fn stop(self) {
        match self {
            Self::NotRun => {}
            Self::Running(run) => match run.stop().await {
                HandlerChildStopped::Ended | HandlerChildStopped::Aborted => {}
            },
        }
    }
}

impl RunningChildren {
    /// Stop the pools with `drain` (Python `SlotPool.stop`), then the
    /// spawner thread. Logs the tasks whose children the drain deadline
    /// killed (Python `Worker.stop`).
    async fn stop_pools(children: WorkerChildren, drain: Duration) {
        let ChildrenStopped { report } = children.stop(drain).await;
        let killed = match report {
            PoolStopReport::Drained => Vec::new(),
            PoolStopReport::KilledAtDrainDeadline { killed }
            | PoolStopReport::AbortedAfterDrain { killed } => killed,
        };
        if let Some(line) = drain_kill_line(drain, &killed) {
            tracing::error!("{line}");
        }
        tracing::info!("Worker child processes stopped");
    }

    /// Stop the spawner thread after the pools stopped. Never raises.
    async fn stop_spawner(spawner: Spawner) {
        match tokio::task::spawn_blocking(move || spawner.stop(SPAWNER_STOP_WAIT)).await {
            Ok(SpawnerStopReport::AllReaped) => {}
            Ok(SpawnerStopReport::BoundPassed) => tracing::warn!(
                "the spawner thread did not reap every child within {:.0}s",
                SPAWNER_STOP_WAIT.as_secs_f64()
            ),
            Err(error) => tracing::error!(
                error = %error,
                "stopping the spawner thread failed: {error}",
            ),
        }
    }

    /// Stop a start that did not reach the claim loop: the pools at once,
    /// then the spawner (Python `_cleanup_after_failed_start`,
    /// `pool.stop(0)`).
    async fn stop_after_failed_start(self) {
        Self::stop_pools(self.children, Duration::ZERO).await;
        self.handler.stop().await;
        Self::stop_spawner(self.spawner).await;
    }
}

/// The line for the tasks whose children the drain deadline killed, as
/// `Worker.stop` in `core/worker/worker.py` of the `v0.7.0` package wrote it
/// (`'Drain exceeded %.0fs (hung task?); killed tasks: %s'` with the list of
/// the task ids), or `None` when it killed none: the line needs an id. Pure.
fn drain_kill_line(drain: Duration, killed: &[Uuid]) -> Option<String> {
    match killed.is_empty() {
        true => None,
        false => {
            let ids: Vec<String> = killed
                .iter()
                .map(|task_id| format!("'{task_id}'"))
                .collect();
            Some(format!(
                "Drain exceeded {:.0}s (hung task?); killed tasks: [{}]",
                drain.as_secs_f64(),
                ids.join(", ")
            ))
        }
    }
}

/// The service loops of a serving worker, as the stop needs them.
struct Services {
    /// The deaths of the service loops that no stop requested.
    fatal_rx: mpsc::UnboundedReceiver<crate::worker::supervision::ServiceExit>,
    /// Stops the runner heartbeat writer, after the outcome writes.
    beats_cancel: CancellationToken,
    runner_beat_watch: RunnerBeatWatch,
    fail_closed_stop: FailClosedStop,
}

/// The service loops after the runner heartbeats stopped.
struct ServicesStopped {
    fatal_rx: mpsc::UnboundedReceiver<crate::worker::supervision::ServiceExit>,
    fail_closed_stop: FailClosedStop,
}

impl Services {
    /// Stop the runner heartbeat writer and its watchdog thread (Python
    /// `_stop_runner_heartbeat`, the last step of the stop). Never raises.
    async fn stop_runner_beats(self) -> ServicesStopped {
        self.beats_cancel.cancel();
        let watch = self.runner_beat_watch;
        if tokio::task::spawn_blocking(move || watch.stop())
            .await
            .is_err()
        {
            tracing::error!("stopping the runner heartbeat watchdog failed");
        }
        ServicesStopped {
            fatal_rx: self.fatal_rx,
            fail_closed_stop: self.fail_closed_stop,
        }
    }
}

/// The claimed task and its input, from a claimed row. The stored options
/// are read once, here.
fn claimed_of(row: ClaimedRow) -> Claimed {
    Claimed {
        task: ClaimedTask {
            task_id: row.id,
            task_name: row.task_name,
            queue_name: row.queue_name,
            claimed_at: row.claimed_at,
            execution: row.execution,
            task_origin: row.task_origin,
            retry: RetryFacts {
                retry_count: row.retry_count,
                max_retries: row.max_retries,
            },
            options: read_stored_options(row.task_options.as_deref()),
            trace: row.trace,
            trace_id: row.trace_id,
        },
        input: TaskInputText::new(row.input),
    }
}

/// Follow one submitted attempt to the end of its write: its placement on a
/// child, its end, and the write of the end, with the lifecycle points of
/// `telemetry` at each step: `AttemptPlaced`, then `AttemptEnded` (or
/// `AttemptNotStarted`, or `ClaimReleased` for a task that reached no
/// child), then `AttemptRecorded`. The result envelope of a reported end is
/// read once, by `writer`. `read` is when the worker read the claim result
/// of the task; the attempt row of the end keeps the slot wait from `read`
/// to the placement (`ChildPlacement::attempt_placement`). Returns how the
/// write settled.
///
/// A placed attempt comes with its hand-over of the held ends, taken when
/// the child took the run. It drops only after `writer` read the end and
/// took its hold: so from the dispatch to the end of the write, the liveness
/// watchdog sees the attempt held at every moment. The hold of the end drops
/// inside the write, so it is given back before this returns.
pub(crate) async fn follow_attempt<W: EndWrites>(
    writer: &W,
    telemetry: &WorkerTelemetry,
    task: &ClaimedTask,
    read: ClaimRead,
    receipt: PlacementReceipt,
    submitted: Submitted,
) -> Settlement {
    let received = receipt.placement().await;
    let placement = received.placement();
    telemetry.attempt_placed(task, read, &placement);
    let end = attempt_end(submitted).await;
    let read_end = writer.read_end(task, end);
    // The end is held (or will get its one send) from here on: the hand-over
    // ends after the read.
    drop(received);
    let noted = telemetry.attempt_ended(task, &placement, W::view(&read_end));
    let cancel_log = EndWriteCancelLog { task };
    let settled = writer
        .write_end(task, read_end, placement.attempt_placement(read))
        .await;
    // The write returned: nothing to log.
    std::mem::forget(cancel_log);
    telemetry.attempt_recorded(task, noted, settled);
    settled
}

/// Logs each end write that the worker stop cancels: the write future of
/// [`follow_attempt`] drops while it holds this guard. Forgotten when the
/// write returns. The drain line of the stop says whether an end that was
/// not settled was among the cancelled writes (a defect of the drain bound).
struct EndWriteCancelLog<'a> {
    task: &'a ClaimedTask,
}

impl Drop for EndWriteCancelLog<'_> {
    fn drop(&mut self) {
        // A panic of the write is raised by the stop with its own message.
        if std::thread::panicking() {
            return;
        }
        let task = self.task;
        tracing::warn!(
            task_id = %task.task_id,
            attempt = task.retry.attempt().get(),
            trace_id = task.trace_id.log_field(),
            "the worker stop cancelled the end write of task {} after the outcome write drain: \
             stale RUNNING recovery ends its row when its end was not settled, and phase-2 \
             recovery applies its phase 2 when only that was left",
            task.task_id,
        );
    }
}

/// How the release of the rows still claimed by a stopping worker ended.
#[derive(Debug)]
enum OwnClaimsReleased {
    /// A requeue statement came back short: no claimed row was left.
    Drained { requeued: usize },
    /// Every statement of the release came back full: more rows were claimed
    /// than the claim budget allows. The rows left go back when their lease
    /// expires.
    StatementsSpent { requeued: usize },
    /// A requeue statement failed. The rows it did not requeue go back when
    /// their lease expires.
    Failed {
        requeued: usize,
        error: crate::broker::BrokerError,
    },
}

/// Return the rows still CLAIMED by `worker_id` to their queue, at the stop
/// (`horsies_requeue_stale_claims`, evidence `OWNER_GONE` for the worker
/// itself). Runs after the claim loop ended, the pools stopped, the held
/// rows went back and the outcome writes drained: no part of the worker
/// starts a claimed row any more. So the rows are those of a claim pass
/// that the stop cut, of a claim statement whose commit was unknown and
/// that committed by then, and of a release that failed. At most
/// [`OwnClaimsRelease::statements`] statements of
/// [`OwnClaimsRelease::batch`] rows, each within the deadline of a unit of
/// parent work; each statement wakes the queue of the rows it returned.
/// `telemetry` gets one `ClaimReleased` (`PoolStopping`) per returned row.
/// A workflow task whose node is not runnable stays for the orphan audit; a
/// row another transaction holds is skipped.
///
/// What it does not cover: a claim statement whose cancel did not reach the
/// server (core statements carry no server `statement_timeout`) can still
/// commit after this release. Its rows wait for their claim lease
/// (`claim_lease_ms` after the claim, 60 s by default); then any claim pass
/// takes them again, and owner-gone recovery and the claimer-beat requeue
/// are the backups.
async fn release_own_claims(
    broker: &PostgresBroker,
    worker_id: &str,
    release: OwnClaimsRelease,
    telemetry: &WorkerTelemetry,
) -> OwnClaimsReleased {
    let batch = usize::try_from(release.batch().get()).unwrap_or(usize::MAX);
    let mut requeued: usize = 0;
    for _statement in 0..release.statements().get() {
        let sent = match broker.core_pools_for_write() {
            Ok((open, _write)) => {
                requeue_own_claims_at_stop(
                    open.main(),
                    broker.statement_log(),
                    worker_id,
                    release.batch(),
                )
                .await
            }
            Err(error) => Err(error),
        };
        match sent {
            Ok(rows) => {
                requeued = requeued.saturating_add(rows.len());
                for row in &rows {
                    telemetry.released(
                        row.task_id,
                        &row.task_name,
                        &row.queue_name,
                        ReleaseReason::PoolStopping,
                    );
                }
                if rows.len() < batch {
                    return OwnClaimsReleased::Drained { requeued };
                }
            }
            Err(error) => return OwnClaimsReleased::Failed { requeued, error },
        }
    }
    OwnClaimsReleased::StatementsSpent { requeued }
}

/// What the stop left, from the stop of the outcome writes, the release of
/// the rows still claimed and the runner heartbeats. Pure.
///
/// [`StopOutcome::Clean`] only when the drain cancelled no write with an
/// unsettled end, the batcher close drained its flushers, the release ended
/// with no claimed row left, and the runner heartbeats did not fail closed.
fn worker_stop_of(
    writes: OutcomeWritesStopped,
    claims: &OwnClaimsReleased,
    beats: &FailClosedState,
) -> StopOutcome {
    match beats {
        FailClosedState::FailedClosed { .. } => {
            return StopOutcome::LeftWork(LeftWork::RunnerBeatsFailedClosed);
        }
        FailClosedState::Watching => {}
    }
    match writes.drain {
        DrainEnd::UnsettledEndsCancelled { .. } => {
            return StopOutcome::LeftWork(LeftWork::UnsettledEnds);
        }
        DrainEnd::EveryWriteEnded | DrainEnd::SettledWritesCancelled { .. } => {}
    }
    match writes.close {
        CloseReport::FlushersCancelled { .. } => {
            return StopOutcome::LeftWork(LeftWork::BatchRowsLeft);
        }
        CloseReport::FlushersDrained => {}
    }
    match claims {
        OwnClaimsReleased::Drained { .. } => StopOutcome::Clean,
        OwnClaimsReleased::StatementsSpent { .. } | OwnClaimsReleased::Failed { .. } => {
            StopOutcome::LeftWork(LeftWork::ClaimsLeft)
        }
    }
}

/// The drain flag write of a stopping worker.
enum DrainMarkWrite {
    /// The write runs on its own task. It ends by itself by `ends_by`: the
    /// deadline of one unit of parent work plus the cancel grace
    /// ([`WORST_END_AFTER_DEADLINE`]), from its start.
    Running {
        task: JoinHandle<()>,
        ends_by: tokio::time::Instant,
    },
    /// The core pools were not open: no write ran (logged).
    NotStarted,
}

/// How the wait for the drain flag write ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainMarkEnd {
    /// The write ended (its outcome is logged by the write).
    Ended,
    /// The write had not ended by its bound: it was cancelled; its commit is
    /// unknown.
    CutAtBound,
    /// The task of the write panicked or was cancelled.
    TaskFailed,
    /// No write ran.
    NotStarted,
}

/// Start the drain flag write of `worker_id` (`horsies_mark_worker_draining`)
/// on the main core pool of `broker`, on its own task, beside the stop. A
/// write that cannot start (the core pools are not open) is logged.
fn start_drain_mark(broker: &Arc<PostgresBroker>, worker_id: &str) -> DrainMarkWrite {
    match broker.core_pools_for_write() {
        Ok((open, write)) => {
            let bound = open
                .main()
                .worker_parent_work_bound()
                .saturating_add(WORST_END_AFTER_DEADLINE);
            let ends_by = tokio::time::Instant::now() + bound;
            let log = broker.statement_log();
            let worker_id = worker_id.to_owned();
            let task = tokio::spawn(async move {
                let _write = write;
                let marked = mark_worker_draining(open.main(), log, &worker_id).await;
                log_drain_mark(&worker_id, marked);
            });
            DrainMarkWrite::Running { task, ends_by }
        }
        Err(error) => {
            log_drain_mark(worker_id, Err(error));
            DrainMarkWrite::NotStarted
        }
    }
}

/// The end of `serve` for `liveness`, the end of its liveness lock, and
/// `result`, the result of its stop. Pure.
///
/// - A worker whose line watch saw the database move past its line, and
///   whose stop ended before the watchdog acted, completes
///   [`WorkerRunCompleted::Superseded`] with
///   [`SupersededReason::AdvancedWhileRunning`], also after a stop error: the
///   stop error of such a worker is expected (its writes meet a schema in
///   change), and the watchdog would have ended it with 82 too, so one fault
///   gives one exit. The stop error is logged ([`log_serve_end`]).
/// - Any other stop error ends `serve` with that error.
/// - A worker that an advance request of its line superseded, with no stop
///   error, completes [`WorkerRunCompleted::Superseded`] with
///   [`SupersededReason::AdvanceRequested`]: its client exits with
///   [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`] after its own log flush.
/// - A worker whose line watch read a line that does not admit it ends with
///   the refusal of that line ([`ReleaseLineRefusal::NotYetAdvanced`]), the
///   refusal that its start would meet.
/// - A released lock keeps the stop result: [`WorkerRunCompleted::Stopped`].
fn serve_end(
    liveness: LivenessEnd,
    result: Result<(), WorkerError>,
) -> Result<WorkerRunCompleted, WorkerError> {
    match (liveness, result) {
        (LivenessEnd::AdvancedWhileRunning { to_line, .. }, Ok(()) | Err(_)) => {
            Ok(WorkerRunCompleted::Superseded {
                to_line,
                reason: SupersededReason::AdvancedWhileRunning,
            })
        }
        (
            LivenessEnd::Released
            | LivenessEnd::Superseded { .. }
            | LivenessEnd::LineNotAdmitted { .. },
            Err(error),
        ) => Err(error),
        (LivenessEnd::Superseded { to }, Ok(())) => Ok(WorkerRunCompleted::Superseded {
            to_line: to,
            reason: SupersededReason::AdvanceRequested,
        }),
        (LivenessEnd::LineNotAdmitted { stored }, Ok(())) => Err(WorkerError::Broker(
            crate::broker::BrokerError::ReleaseLine(ReleaseLineRefusal::NotYetAdvanced {
                stored: StoredLine::Stage(stored),
                own_line: RELEASE_LINE,
            }),
        )),
        (LivenessEnd::Released, Ok(())) => Ok(WorkerRunCompleted::Stopped),
    }
}

/// The end `ended` of `serve`, with the failure record of the advance that
/// a refusal as not yet advanced names: a worker whose line watch (or whose
/// last write) met the line as not yet advanced, while the advance to its
/// line migrates from a line below it, reads the failure record of that
/// advance once ([`PostgresBroker::refused_with_record`]). A recorded failed
/// migration ends the run with [`BrokerError::ReleaseLineMigrationFailed`]
/// (not retryable); no record, a read that fails and pools that cannot open
/// (logged) keep the refusal. Every other end is returned as it is, with no
/// read. Reads only.
async fn serve_end_with_record(
    broker: &PostgresBroker,
    ended: Result<WorkerRunCompleted, WorkerError>,
) -> Result<WorkerRunCompleted, WorkerError> {
    match ended {
        Err(WorkerError::Broker(BrokerError::ReleaseLine(
            refusal @ ReleaseLineRefusal::NotYetAdvanced { .. },
        ))) => match broker.refused_with_record(refusal).await {
            LineCheckError::MigrationFailed(failed) => Err(WorkerError::Broker(
                BrokerError::ReleaseLineMigrationFailed(failed),
            )),
            LineCheckError::Refused(_)
            | LineCheckError::Changed
            | LineCheckError::InstallLock { .. }
            | LineCheckError::Statement(_)
            | LineCheckError::RowDecode(_) => {
                Err(WorkerError::Broker(BrokerError::ReleaseLine(refusal)))
            }
        },
        other => other,
    }
}

/// Log the end of `serve`: `ended`, which [`serve_end`] gave for `liveness`
/// and a stop that failed with the text `stop_error` (`None`: the stop
/// returned no error). A superseded end names its target
/// line and the exit 82 of the client; a stop error that the superseded end
/// replaced is logged with it. Other ends log nothing here (the run end is
/// logged by its caller).
fn log_serve_end(
    worker_id: &str,
    liveness: LivenessEnd,
    stop_error: Option<&str>,
    ended: &Result<WorkerRunCompleted, WorkerError>,
) {
    let (to_line, reason) = match ended {
        Ok(WorkerRunCompleted::Superseded { to_line, reason }) => (*to_line, *reason),
        Ok(WorkerRunCompleted::Stopped) | Err(_) => return,
    };
    match (liveness, stop_error) {
        (LivenessEnd::AdvancedWhileRunning { stored, .. }, Some(error)) => tracing::warn!(
            worker_id,
            stored = %stored,
            error = %error,
            "the stop of the worker failed after the database moved past its release line \
             ({stored}): {error}; the run ends superseded, not with that error",
        ),
        (_, None)
        | (
            LivenessEnd::Released
            | LivenessEnd::Superseded { .. }
            | LivenessEnd::LineNotAdmitted { .. },
            Some(_),
        ) => {}
    }
    tracing::warn!(
        worker_id,
        release_line = %RELEASE_LINE,
        target_line = %to_line,
        reason = reason.as_str(),
        exit_code = RELEASE_LINE_SUPERSEDED_EXIT_CODE,
        "the worker of release line {RELEASE_LINE} is superseded by release line {to_line} \
         ({}): it stopped; its client exits with {RELEASE_LINE_SUPERSEDED_EXIT_CODE}; restart it \
         with backoff: a restart of this build is refused while the advance runs, and starts \
         again once the request is withdrawn",
        reason.as_str(),
    );
}

/// Wait for the drain flag write until it ends, at most until its own
/// bound, which runs from the start of the write. So the wait releases the
/// liveness lock no later than the steps of the stop or one statement bound
/// after the stop began, whichever is later; both fit in the lock release
/// bound. A write cut at its bound is cancelled and logged: peers may then
/// count this worker as able to run its task names until its lock is free.
async fn finish_drain_mark(write: DrainMarkWrite) -> DrainMarkEnd {
    match write {
        DrainMarkWrite::NotStarted => DrainMarkEnd::NotStarted,
        DrainMarkWrite::Running { mut task, ends_by } => {
            match tokio::time::timeout_at(ends_by, &mut task).await {
                Ok(Ok(())) => DrainMarkEnd::Ended,
                Ok(Err(join_error)) => {
                    tracing::warn!(
                        error = %join_error,
                        "the drain flag write ended with no outcome: {join_error}",
                    );
                    DrainMarkEnd::TaskFailed
                }
                Err(_elapsed) => {
                    task.abort();
                    tracing::warn!(
                        "the drain flag write did not end within its statement bound; it is \
                         cancelled, and its commit is unknown",
                    );
                    DrainMarkEnd::CutAtBound
                }
            }
        }
    }
}

/// Log what the drain flag write of `worker_id` did. A failed write leaves
/// the worker counted as able to run its task names until its liveness row
/// ends with the stop.
fn log_drain_mark(worker_id: &str, marked: Result<DrainMark, crate::broker::BrokerError>) {
    match marked {
        Ok(DrainMark::Draining) => {
            tracing::debug!(worker_id, "the liveness row is marked draining");
        }
        Ok(DrainMark::NoLivenessRow) => tracing::info!(
            worker_id,
            "the drain flag found no liveness row of this worker; the next take of the lock \
             writes a row that is not draining",
        ),
        Err(error) => tracing::warn!(
            worker_id,
            error = %error,
            "marking the liveness row draining failed: {error}; until the stop ends, peers may \
             return rows of this worker's task names to the queue for it",
        ),
    }
}

/// Apply the name answers of one claim pass to `skips`, and log what
/// changed. A name that the full list refused is not skipped: its rows are
/// claimed and returned again at each pass.
fn learn_skips(skips: &mut LearnedSkips, learned: &[(String, NameAnswer)]) {
    let counts = skips.learn(learned, tokio::time::Instant::now());
    if counts.skipped > 0 || counts.ended > 0 {
        tracing::debug!(
            skipped = counts.skipped,
            ended = counts.ended,
            "claims skip {} task names that another worker runs, for {}s each; {} skips ended \
             because no worker can run their rows",
            counts.skipped,
            SKIP_SPAN.as_secs(),
            counts.ended,
        );
    }
    if counts.refused > 0 {
        tracing::warn!(
            refused = counts.refused,
            "the skip list holds {MAX_SKIPPED_TASK_NAMES} task names that this worker does not \
             register; {} more such names are claimed and returned to the queue at each pass. \
             Give worker images with different task sets their own queues",
            counts.refused,
        );
    }
}

/// Log how the release of the rows still claimed at the stop ended.
fn log_own_claims_released(released: &OwnClaimsReleased) {
    match released {
        OwnClaimsReleased::Drained { requeued: 0 } => {}
        OwnClaimsReleased::Drained { requeued } => tracing::info!(
            requeued,
            "the stop returned {requeued} claimed rows that no child started to their queue",
        ),
        OwnClaimsReleased::StatementsSpent { requeued } => tracing::warn!(
            requeued,
            "the stop returned {requeued} claimed rows to their queue, and more rows are claimed \
             than the claim budget allows; the rows left go back when their claim lease expires",
        ),
        OwnClaimsReleased::Failed { requeued, error } => tracing::warn!(
            requeued,
            error = %error,
            "the stop returned {requeued} claimed rows to their queue, then the release failed: \
             {error}; the rows left go back when their claim lease expires",
        ),
    }
}

/// Return each row that waited for its queue cap to the queue, at the stop
/// (Python `_return_held_rows`). Runs after the claim loop ended and the
/// pools stopped. Each row is one release write of the outcome writer
/// (`NotDispatched(HeldForQueueCap)`), spawned with the outcome writes, so
/// the drain of the writes bounds it, and one `ClaimReleased` of
/// `telemetry`. A row the release cannot return goes back when its lease
/// expires.
fn return_held_rows(
    hold: &mut QueueCapHold,
    writer: &Arc<OutcomeWriter>,
    writes: &mut JoinSet<()>,
    telemetry: &WorkerTelemetry,
) {
    for row in hold.drain() {
        let task = claimed_of(row).task;
        telemetry.released(
            task.task_id,
            &task.task_name,
            &task.queue_name,
            ReleaseReason::HeldForQueueCap,
        );
        let writer = Arc::clone(writer);
        writes.spawn(async move {
            let settled = writer
                .settle(
                    &task,
                    AttemptEnd::NotDispatched(NotRunCause::HeldForQueueCap),
                )
                .await;
            tracing::debug!(task_id = %task.task_id, attempt = task.retry.attempt().get(), trace_id = task.trace_id.log_field(), settlement = ?settled, "held row returned");
        });
    }
}

/// What the ping responder needs to answer a ping.
#[derive(Clone)]
struct PingResponder {
    broker: Arc<PostgresBroker>,
    worker_id: String,
    hostname: String,
    pid: i32,
}

/// Answers liveness pings from the worker's ping subscription until a stop
/// request or until the listener stops. Each ping is answered in its own
/// task, so a slow reply does not hold the next ping. Pings sent while the
/// listener reconnected, or dropped by a full queue, are lost; their senders
/// time out.
fn spawn_ping_responder(
    pings: PayloadSubscription,
    responder: PingResponder,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let event = tokio::select! {
                _ = cancel.cancelled() => return,
                event = pings.recv() => event,
            };
            match event {
                PayloadEvent::Payload(payload) => {
                    let responder = responder.clone();
                    let _reply = tokio::spawn(async move {
                        if let Err(error) = handle_worker_ping(
                            &responder.broker,
                            &responder.worker_id,
                            &responder.hostname,
                            responder.pid,
                            &payload,
                        )
                        .await
                        {
                            tracing::error!(error = %error, "Ping responder error: {error}");
                        }
                    });
                }
                PayloadEvent::Gap | PayloadEvent::Overflowed => {
                    tracing::debug!("pings may have been lost; their senders time out");
                }
                PayloadEvent::Stopped => {
                    tracing::warn!("the listener stopped; the ping responder ends");
                    return;
                }
            }
        }
    })
}

/// The tasks and subscriptions of the broker's listener that the service
/// loops take: the running ping responder, and the cancel notices for the
/// cancel router.
struct ServiceListeners {
    ping_responder: JoinHandle<()>,
    cancel_notices: PayloadSubscription,
}

/// The listener subscriptions of a running worker.
struct WorkerSubscriptions {
    claim_wakes: ClaimWakes,
    pings: PayloadSubscription,
    /// The cancel notices of RUNNING tasks ([`CANCEL_CHANNEL`]), for the
    /// cancel router.
    cancel_notices: PayloadSubscription,
}

/// The claim wake channel of a queue: `task_queue_<queue>`. A queue name
/// whose channel passes PostgreSQL's 63-byte limit is a configuration error.
fn queue_channel(queue: &str) -> Result<ChannelName, WorkerError> {
    ChannelName::parse(&format!("task_queue_{queue}")).map_err(|refused| {
        WorkerError::Config(format!(
            "queue {queue:?} cannot be listened on: the channel task_queue_{queue}: {refused}"
        ))
    })
}

/// The hook of a host that a worker calls once per run, after its start and
/// before its first claim (Python `run_forever`, `freeze_startup_objects`).
#[derive(Clone)]
pub enum OnStarted {
    /// No hook.
    Nothing,
    /// The host's hook. It must not fail: it handles and logs its own
    /// failure, and the worker runs on.
    Call(Arc<dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>),
}

/// Asks a worker to stop, from any thread, before or during its run.
/// Clones ask the same worker.
#[derive(Clone, Default)]
pub struct WorkerStop {
    cancel: CancellationToken,
}

impl WorkerStop {
    pub fn new() -> Self {
        Self::default()
    }

    /// Ask for the stop. Idempotent; returns at once; never blocks.
    pub fn request_stop(&self) {
        self.cancel.cancel();
    }
}

/// Task queue worker.
///
/// Claims tasks from PostgreSQL with the budgets of its children, runs each
/// in a child process of the executor, and writes how each attempt ended.
pub struct Worker {
    broker: Arc<PostgresBroker>,
    /// Where the workflow steps of the worker get the spec of a
    /// sub-workflow child: the parent advances of phase 2, workflow recovery
    /// and phase-2 recovery.
    child_specs: Arc<dyn ChildSpecSource>,
    app_config: AppConfig,
    worker_config: WorkerConfig,
    /// The profile the worker runs: its children, claim limits, drain
    /// timeout and CPU placement.
    profile: SelectedProfile,
    /// What every child runs.
    launch: ChildLaunch,
    /// The class of each task the host registered, for the row class check.
    registered: RegisteredClasses,
    worker_id: String,
    /// Woken when an outcome write ends: a slot or seat is free again.
    capacity_released: Arc<Notify>,
    cancel: CancellationToken,
    hostname: String,
    on_started: OnStarted,
    /// Set when the start ended and the claim loop begins.
    serving: AtomicBool,
    /// The metrics and the events of the lifecycle points; off unless the
    /// host turns it on.
    telemetry: WorkerTelemetry,
    /// The metrics endpoint of `--metrics-listen`; none unless the host
    /// turns it on.
    endpoint: WorkerEndpoint,
    /// The handler child; none unless the host turns it on.
    handler_child: HandlerChildSetup,
    /// How the liveness and runner heartbeat watches end the process when
    /// they fail closed (exits 79 and 77).
    process_exit: ProcessExit,
    /// The wake of the early coverage pass: the outcome writer requests it
    /// for an end write refused because a history leaf is missing, and the
    /// reaper runs the pass.
    coverage_wake: EarlyCoverageWake,
}

impl Worker {
    /// Create a worker that runs `profile`, the profile that the worker
    /// manifest selects ([`crate::worker_manifest::WorkerManifest::selected_profile`],
    /// [`crate::core::config::worker_profile::select_worker_profile`]).
    /// `launch` names what every child runs; `registered` the class of each
    /// task of the app. The sub-workflow children of the worker's workflow
    /// steps are built by `child_specs`, the child spec source of the client.
    ///
    /// Errors: [`WorkerError::Config`] for a worker config that does not
    /// validate, a profile that starts no child (AppConfig validation
    /// refuses such a profile; Python `execution_settings`), or a profile
    /// name that breaks the profile name rule (the profile selection refuses
    /// it; each worker snapshot stores the name, and the table refuses such
    /// a name).
    pub(crate) fn of_child_specs(
        broker: Arc<PostgresBroker>,
        child_specs: Arc<dyn ChildSpecSource>,
        app_config: AppConfig,
        worker_config: WorkerConfig,
        profile: SelectedProfile,
        launch: ChildLaunch,
        registered: RegisteredClasses,
    ) -> Result<Self, WorkerError> {
        worker_config.validate().map_err(WorkerError::Config)?;
        match crate::core::config::worker_profile::is_valid_profile_name(&profile.name) {
            true => {}
            false => {
                return Err(WorkerError::Config(format!(
                    "{}: the profile name is not valid; a name has 1 to {} characters: letters, \
                     digits, '_', '.' and '-', and the first character is not '.' or '-'",
                    crate::core::config::worker_profile::profile_path(&profile.name),
                    crate::core::config::worker_profile::PROFILE_NAME_MAX_LENGTH,
                )));
            }
        }
        if profile.profile.child_count() == 0 {
            return Err(WorkerError::Config(format!(
                "{}: the profile starts no children; a worker needs at least one child to run \
                 a task",
                crate::core::config::worker_profile::profile_path(&profile.name)
            )));
        }

        let hostname = gethostname::gethostname()
            .into_string()
            .unwrap_or_else(|_| "unknown".to_owned());

        Ok(Self {
            capacity_released: Arc::new(Notify::new()),
            broker,
            child_specs,
            app_config,
            worker_config,
            profile,
            launch,
            registered,
            worker_id: Uuid::new_v4().to_string(),
            cancel: CancellationToken::new(),
            hostname,
            on_started: OnStarted::Nothing,
            serving: AtomicBool::new(false),
            telemetry: WorkerTelemetry::Off,
            endpoint: WorkerEndpoint::NoMetricsEndpoint,
            handler_child: HandlerChildSetup::NoHandlerChild,
            process_exit: ProcessExit::Standard,
            coverage_wake: EarlyCoverageWake::new(),
        })
    }

    /// This worker with `process_exit` as the way its fail-closed watches
    /// end the process. A worker built here has [`ProcessExit::Standard`];
    /// [`Worker::from_plan`] sets the exit of its client.
    pub(crate) fn with_process_exit(self, process_exit: ProcessExit) -> Self {
        Self {
            process_exit,
            ..self
        }
    }

    /// This worker with `on_started` as its start hook.
    pub fn with_on_started(self, on_started: OnStarted) -> Self {
        Self { on_started, ..self }
    }

    /// This worker with `telemetry` at its lifecycle points.
    pub fn with_telemetry(self, telemetry: WorkerTelemetry) -> Self {
        Self { telemetry, ..self }
    }

    /// This worker with `telemetry` at its lifecycle points and a metrics
    /// endpoint on `address` that serves the registry of `telemetry`
    /// (`--metrics-listen HOST:PORT`).
    ///
    /// The run starts the endpoint thread first and stops it last, after
    /// the drain. A bind that fails never stops the worker: the thread binds
    /// again with the slot backoff, and the snapshot shows the endpoint
    /// down with its cause. `GET /livez` and `GET /readyz` answer once the
    /// address is bound (`crate::worker::probes`).
    #[cfg(feature = "metrics-endpoint")]
    pub fn with_metrics_endpoint(
        self,
        address: crate::telemetry::listen::ListenAddress,
        telemetry: Arc<crate::telemetry::worker::TelemetryOn>,
    ) -> Self {
        let endpoint = crate::worker::metrics_endpoint::ListenEndpoint::new(
            address,
            Arc::clone(telemetry.registry()),
        );
        Self {
            telemetry: WorkerTelemetry::On(telemetry),
            endpoint: WorkerEndpoint::Listen(Arc::new(endpoint)),
            ..self
        }
    }

    /// The facts of the `horsies.worker.info` series of this worker: the
    /// version of the core, the profile, the worker id.
    pub fn worker_facts(&self) -> crate::telemetry::registry::WorkerFacts {
        crate::telemetry::registry::WorkerFacts {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            profile: self.profile.name.clone(),
            worker_id: self.worker_id.clone(),
        }
    }

    /// This worker with a handler child: `telemetry` at its lifecycle
    /// points, whose events go to `queue`, and the handler child that reads
    /// the queue and records in `metrics`. `telemetry` and `queue` are the
    /// two ends of one `TelemetryOn::with_event_queue`; a worker with a
    /// metrics endpoint gives both builders the same telemetry value.
    ///
    /// The run starts the child after the first generation of the task
    /// children and waits for its ready frame at most its ready bound before
    /// the first claim; it stops the child after the outcome writes
    /// drained. Nothing of the child stops the worker
    /// (`crate::worker::executor::handler_child`).
    pub fn with_handler_child(
        self,
        telemetry: Arc<TelemetryOn>,
        queue: EventQueue,
        metrics: HandlerChildMetrics,
    ) -> Self {
        let start = HandlerChildStart::NotStarted { queue, metrics };
        Self {
            telemetry: WorkerTelemetry::On(telemetry),
            handler_child: HandlerChildSetup::HandlerChild(std::sync::Mutex::new(start)),
            ..self
        }
    }

    /// The telemetry value and the handler child of this worker, for the
    /// tests of the plan that built it.
    #[cfg(test)]
    pub(crate) fn telemetry_setup(&self) -> (&WorkerTelemetry, &HandlerChildSetup) {
        (&self.telemetry, &self.handler_child)
    }

    /// How the fail-closed watches of this worker end the process, for the
    /// tests of the plan that built it.
    #[cfg(test)]
    pub(crate) fn process_exit(&self) -> &ProcessExit {
        &self.process_exit
    }

    /// The broker of this worker, for the tests of the plan that built it.
    #[cfg(test)]
    pub(crate) fn broker(&self) -> &PostgresBroker {
        &self.broker
    }

    /// Start the handler child of this worker on `spawner`, on the CPUs of
    /// the children of `placement`: nothing when the worker has none.
    fn start_handler_child(
        &self,
        spawner: SpawnerHandle,
        placement: &crate::worker::executor::placement::CpuPlacement,
    ) -> RunningHandlerChild {
        let start = match &self.handler_child {
            HandlerChildSetup::NoHandlerChild => return RunningHandlerChild::NotRun,
            HandlerChildSetup::HandlerChild(start) => start,
        };
        let taken = {
            let mut start = start.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::replace(&mut *start, HandlerChildStart::Started)
        };
        match taken {
            HandlerChildStart::NotStarted { queue, metrics } => {
                let config = handler_child_config(&self.launch, placement);
                RunningHandlerChild::Running(HandlerChildRun::start(
                    config, queue, metrics, spawner,
                ))
            }
            HandlerChildStart::Started => {
                tracing::error!(
                    "the handler child of this worker started in an earlier run, with its event \
                     queue; this run has no handler child"
                );
                RunningHandlerChild::NotRun
            }
        }
    }

    /// This worker stopped by `stop`: a request through it, also one made
    /// before the run, ends the run as [`Worker::request_stop`] does.
    pub fn with_stop(self, stop: &WorkerStop) -> Self {
        Self {
            cancel: stop.cancel.clone(),
            ..self
        }
    }

    /// Run the worker ([`Worker::run`]) and name how the run ended. A failed
    /// run's error is logged with its subject and cause before this
    /// returns.
    pub async fn run_to_end(&self) -> WorkerRunEnd {
        let result = self.run().await;
        if let Err(error) = &result {
            tracing::error!("worker run ended: {error}");
        }
        let phase = match self.serving.load(Ordering::Acquire) {
            true => RunPhase::Serving,
            false => RunPhase::Starting,
        };
        run_end_of(result, phase)
    }

    /// Run the worker with automatic SIGINT/SIGTERM signal handling.
    ///
    /// Convenience wrapper around `run()` that sets up signal handlers
    /// to trigger graceful shutdown on CTRL+C or SIGTERM.
    pub async fn run_with_signals(&self) -> Result<WorkerRunCompleted, WorkerError> {
        let cancel = self.cancel.clone();
        tokio::spawn(async move {
            tokio::signal::ctrl_c().await.ok();
            cancel.cancel();
        });

        #[cfg(unix)]
        {
            let cancel = self.cancel.clone();
            tokio::spawn(async move {
                use tokio::signal::unix::{signal, SignalKind};
                match signal(SignalKind::terminate()) {
                    Ok(mut sig) => {
                        sig.recv().await;
                        cancel.cancel();
                    }
                    Err(e) => {
                        tracing::warn!(
                            error = %e,
                            "failed to register SIGTERM handler: {e}; graceful shutdown via \
                             SIGTERM unavailable",
                        );
                    }
                }
            });
        }

        self.run().await
    }

    /// The facts that every pool of this worker shares.
    fn pool_facts(&self, placement: crate::worker::executor::placement::CpuPlacement) -> PoolFacts {
        PoolFacts {
            worker_id: self.worker_id.clone(),
            orphan_self_heal: OrphanSelfHeal::of_recovery_flag(
                self.app_config.recovery.terminate_orphaned_workflow_tasks,
            ),
            pending_limit: pending_task_limit(
                &self.profile.profile,
                self.app_config.prefetch_buffer,
            ),
            exit_not_seen: exit_not_seen(&self.app_config.recovery),
            placement,
            telemetry: self.telemetry.clone(),
        }
    }

    /// Start the children before any database work, so a bad app or hook
    /// fails at once (Python `start`, `_start_slots`): the CPU plan, the
    /// spawner thread, the preload process of the profile, one pool per
    /// kind, then the wait for the first generation, the placement of the
    /// worker's threads and the memory baseline guard. A stop during the
    /// start ends it with `Ok(None)`.
    ///
    /// Errors: [`WorkerError::PlacementRefused`], [`WorkerError::SpawnerStart`],
    /// [`WorkerError::PreloadRefused`], [`WorkerError::ChildHookFailed`]
    /// (never retried), [`WorkerError::ChildrenStartFailed`]. The pools and
    /// the spawner are stopped before an error returns.
    async fn start_pools(&self) -> Result<Option<RunningChildren>, WorkerError> {
        let profile = &self.profile.profile;
        let placement =
            plan_placement(profile.parent_cpu).map_err(WorkerError::PlacementRefused)?;
        // The spawner thread starts from a blocking thread, not from a task
        // of the core runtime (`Spawner::start`).
        let spawner = match tokio::task::spawn_blocking(Spawner::start).await {
            Ok(started) => started.map_err(WorkerError::SpawnerStart)?,
            Err(joined) => std::panic::resume_unwind(joined.into_panic()),
        };
        // The preload process starts before the first child, so the first
        // generation forks from it (Python `SlotPool.start`).
        if let Some(plan) = preload_plan(profile, &self.launch) {
            let mode = plan.mode;
            match preload_outcome(mode, spawner.handle().start_preload(plan).await) {
                PreloadOutcome::Forks | PreloadOutcome::Exec { warning: None } => {}
                PreloadOutcome::Exec {
                    warning: Some(warning),
                } => tracing::warn!("{warning}"),
                PreloadOutcome::Refused { reason } => {
                    RunningChildren::stop_spawner(spawner).await;
                    return Err(WorkerError::PreloadRefused { reason });
                }
            }
        }
        let live = LiveDispatches::default();
        let children = WorkerChildren::start(
            profile,
            &self.launch,
            &self.pool_facts(placement.clone()),
            &spawner.handle(),
            &live,
        );
        let running = RunningChildren {
            children,
            spawner,
            live,
            handler: RunningHandlerChild::NotRun,
        };
        let limits = baseline_limits(profile);
        let threads = WorkerThreads::of_this_process();
        let board = Arc::clone(running.children.board());
        let start = start_children(&board, &placement, &threads, &limits);
        tokio::pin!(start);
        let started = tokio::select! {
            started = &mut start => started,
            () = self.cancel.cancelled() => {
                board.begin_stop();
                start.await
            }
        };
        match started {
            Ok(ChildrenStart::Started { .. }) => {
                // After the task children, before the database steps: the
                // handler child boots while the worker starts.
                let handler = self.start_handler_child(running.spawner.handle(), &placement);
                Ok(Some(RunningChildren { handler, ..running }))
            }
            Ok(ChildrenStart::Stopped) => {
                running.stop_after_failed_start().await;
                Ok(None)
            }
            Err(ChildrenStartFailed::Pool(PoolFailure::ChildHookFailed)) => {
                running.stop_after_failed_start().await;
                Err(WorkerError::ChildHookFailed)
            }
            Err(failed) => {
                running.stop_after_failed_start().await;
                Err(WorkerError::ChildrenStartFailed(failed))
            }
        }
    }

    /// Authorize the schema, check the client family, and ensure the
    /// partition coverage of the current period: the database steps of the
    /// worker start. It does not retry.
    ///
    /// Bounds: no one bound covers the attempt; each step has its own.
    /// - The schema install of a handle that installs the schema: at most
    ///   `INSTALL_MAX_ATTEMPTS` (5) runs; in each run the wait for the install
    ///   lock is at most `INSTALL_LOCK_WAIT` (300 s), each lock wait of a
    ///   migration is at most the caller work bound of the pool
    ///   (`pool_timeout_seconds`), and each other statement ends by the
    ///   deadline of its unit. The text of a migration and its index builds
    ///   run with no deadline (`run_schema_change`): an index build takes as
    ///   long as its table needs, and a concurrent index build (`CREATE
    ///   INDEX CONCURRENTLY`, `DROP INDEX CONCURRENTLY`) first waits, with no
    ///   bound, for every older transaction of other sessions. The TCP user
    ///   timeout ends a lost connection. The install ends with the coverage
    ///   pass of its request, bounded as below.
    /// - Each check that runs no DDL: `check_bound` ([`START_CHECK_TIMEOUT`]
    ///   in a start). These are the client family read, and the release line
    ///   read of a handle that installs no schema.
    /// - The coverage pass: one worker parent unit for each probe, the gate,
    ///   the registration and the final publication; for each damaged leaf at
    ///   most `LEAF_BUSY_ATTEMPTS` (3) tries of one leaf creation deadline
    ///   (`LEAF_CREATE_LOCK_STEPS` (5) lock waits of `LEAF_CREATE_LOCK_WAIT`
    ///   (2 s), then one unit of work); at most `LEAF_REPAIR_ROUNDS` (2)
    ///   rounds.
    ///
    /// These constants bound the waits of an attempt, except the wait of a
    /// concurrent index build for older transactions, which has no bound;
    /// the work of a migration is bounded only by the progress of the
    /// server. A stop request ends an attempt at any time
    /// ([`Worker::start_database_with_resilience`]).
    ///
    /// Outcomes: `Ready` when a heartbeat leaf covers the present instant;
    /// `CoverageGateBusy` when the startup coverage found the coverage gate
    /// held by another process and no such leaf; `HeartbeatLeafBusy` when it
    /// found a heartbeat leaf busy on each try and no such leaf. Errors: the
    /// schema, family and coverage errors of the broker (the error of a
    /// heartbeat leaf transaction among them, with its own retry rule);
    /// [`WorkerError::StartTimedOut`] for a check over `check_bound`;
    /// [`WorkerError::Config`] for every other startup coverage refusal (not
    /// retryable).
    async fn start_database(&self, check_bound: Duration) -> Result<DatabaseStart, WorkerError> {
        // The release line is read once before any migration: a worker of a
        // line that drains or migrates away is refused, and an abandoned
        // advance request of its own line is withdrawn.
        self.install_or_check_schema(check_bound).await?;
        // The startup coverage and the reaper's partition maintenance are the
        // worker's maintenance writes. The handle checks its client family
        // once, before the first of them; a database of the other family or
        // with no family row refuses the start, not retryable.
        bounded_start_check(check_bound, self.broker.ensure_client_family_for_write()).await?;
        let declared_periods = self.app_config.retention.registrable_periods();
        let request = CoverageRequest::new(
            self.app_config.retention.history_leaf_horizon_days,
            self.app_config.retention.heartbeat_leaf_horizon_hours,
            &declared_periods,
        )?;
        match self.broker.ensure_startup_coverage(&request).await? {
            StartupCoverageOutcome::Ready(outcome) => {
                tracing::info!(outcome = ?outcome, "task-history startup coverage ready");
                Ok(DatabaseStart::Ready)
            }
            StartupCoverageOutcome::GateBusy(_busy) => Ok(DatabaseStart::CoverageGateBusy),
            StartupCoverageOutcome::HeartbeatLeafBusy { leaf_name } => {
                Ok(DatabaseStart::HeartbeatLeafBusy { leaf_name })
            }
            StartupCoverageOutcome::Refused(outcome) => Err(WorkerError::Config(format!(
                "task-history startup coverage refused: {outcome:?}"
            ))),
        }
    }

    /// The schema step of the start, as a worker ([`LineRole::Worker`]). A
    /// handle that installs the schema runs the install with no bound of the
    /// start: its steps have their own ([`Worker::start_database`]). A handle
    /// that installs no schema only reads the release line, a check bounded
    /// by `check_bound`.
    ///
    /// Errors: the schema errors of the broker; [`WorkerError::StartTimedOut`]
    /// for a release line read over `check_bound`.
    async fn install_or_check_schema(&self, check_bound: Duration) -> Result<(), WorkerError> {
        let schema = self.broker.ensure_schema_initialized_as(LineRole::Worker);
        match self.broker.schema_initialization_mode() {
            SchemaInitializationMode::MigrateAndValidate => Ok(schema.await?),
            SchemaInitializationMode::ObserveOnly => bounded_start_check(check_bound, schema).await,
        }
    }

    /// Run [`Worker::start_database`] until the start ends. A busy coverage
    /// gate, a busy heartbeat leaf, a check over [`START_CHECK_TIMEOUT`] and
    /// a retryable error are retried with the resilience backoff, each wait
    /// with one log line ([`StartRetryCause::log_retry`]). A refusal is
    /// returned at once; so is every refusal of the release line, also the
    /// retryable one of a line that the database does not admit yet. After
    /// the retry budget, a retryable error is returned, a busy gate is
    /// [`WorkerError::CoverageGateBusy`], and a busy heartbeat leaf is
    /// [`WorkerError::HeartbeatLeafBusy`]. A stop request during an attempt
    /// or during a backoff wait ends the start without an error. A stop that
    /// cuts a running schema change sends a cancel request within
    /// `CANCEL_REQUEST_BOUND` (`PooledConnection::run_schema_change`): the
    /// server ends the statement, rolls back the open migration and releases
    /// its locks, the install lock among them; the next install replaces an
    /// index build that the stop left invalid. A stop that cuts any other
    /// statement drops its connection and sends no cancel: the server runs
    /// that statement to its end, then rolls back its open transaction.
    async fn start_database_with_resilience(&self) -> Result<StartOutcome, WorkerError> {
        let mut backoff = RetryBackoff::from_config(&self.app_config.resilience);
        let first_attempt = std::time::Instant::now();
        loop {
            let attempt = tokio::select! {
                biased;
                () = self.cancel.cancelled() => return Ok(StartOutcome::StopRequested),
                attempt = self.start_database(START_CHECK_TIMEOUT) => attempt,
            };
            let cause = match attempt {
                Ok(DatabaseStart::Ready) => return Ok(StartOutcome::Started),
                Ok(DatabaseStart::CoverageGateBusy) => StartRetryCause::CoverageGateBusy,
                Ok(DatabaseStart::HeartbeatLeafBusy { leaf_name }) => {
                    StartRetryCause::HeartbeatLeafBusy { leaf_name }
                }
                // The release line refuses at once, also a line that the
                // database does not admit yet (retryable for a producer): an
                // orchestrator restarts the worker after the settle.
                Err(error @ WorkerError::Broker(BrokerError::ReleaseLine(_))) => return Err(error),
                Err(error) if !error.is_retryable() => return Err(error),
                Err(error) => StartRetryCause::Failed(Box::new(error)),
            };
            if !backoff.can_retry() {
                // The first attempt and one attempt after each retry wait.
                let attempts = backoff.attempts() + 1;
                let error = cause.into_final_error(first_attempt.elapsed(), attempts);
                tracing::error!(
                    %error,
                    attempts,
                    "Worker start failed after {attempts} attempts: {error}",
                );
                return Err(error);
            }
            let wait = Duration::from_secs_f64(backoff.next_delay_seconds());
            cause.log_retry(wait, backoff.attempts());
            tokio::select! {
                _ = self.cancel.cancelled() => return Ok(StartOutcome::StopRequested),
                _ = tokio::time::sleep(wait) => {}
            }
        }
    }

    /// The reaper of this worker: the cluster gate, the recovery steps, the
    /// retention cleanup and the fleet check on the worker profile pool,
    /// partition maintenance on the session-work pool.
    fn spawn_reaper_loop(&self, health: ReaperHealth) -> tokio::task::JoinHandle<()> {
        // The reaper's gate and pass check out as reserved work, which the
        // batch users of the worker profile pool cannot exhaust.
        spawn_reaper(
            Arc::clone(&self.broker),
            Arc::clone(&self.child_specs),
            self.app_config.recovery.clone(),
            self.app_config.retention.clone(),
            health,
            self.telemetry.clone(),
            self.coverage_wake.clone(),
            self.cancel.clone(),
        )
    }

    /// Run the worker until it is stopped or a fatal error occurs (Python
    /// `run_forever`).
    ///
    /// Order: the memory fit of the profile (a log line), the children and
    /// their first generation, the database start (retried with backoff), the
    /// connection fit (a log line), then the listener, the service loops and
    /// the claim loop. The stop runs in Python's order: the claim loop and
    /// the service loops, the pools with the profile's drain timeout, the
    /// outcome writes and the finalize batcher, the runner heartbeats last,
    /// then the spawner thread.
    ///
    /// With a metrics endpoint (`Worker::with_metrics_endpoint`), its
    /// thread starts before every step and stops after the last one, so the
    /// probes answer during the start and the last scrape sees the drain.
    ///
    /// Completes [`WorkerRunCompleted::Stopped`] at a stop request, and
    /// [`WorkerRunCompleted::Superseded`] when an advance of the release line
    /// superseded the worker and its stop ended clean: the caller exits with
    /// [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`] after its own log flush. The
    /// worker never ends the process for that end itself.
    pub async fn run(&self) -> Result<WorkerRunCompleted, WorkerError> {
        let endpoint = self.endpoint.start();
        let ended = self.run_steps().await;
        endpoint.stop().await;
        ended
    }

    /// The steps of [`Worker::run`], from the memory fit to the stop.
    async fn run_steps(&self) -> Result<WorkerRunCompleted, WorkerError> {
        // The outage tolerance against this worker's window and session
        // URL: a refusal starts nothing.
        let liveness_setup = self.liveness_setup()?;
        // Machine facts of the profile: a warning, never a refusal (Python
        // `_log_memory_fit`, before the schema step).
        let _logged = log_memory_fit_at_boot(&self.profile);
        let Some(running) = self.start_pools().await? else {
            return Ok(WorkerRunCompleted::Stopped);
        };
        // Fleet authorization and partition coverage precede every runtime
        // surface: no LISTEN, heartbeat, or claim may race an incomplete
        // install or a missing current-hour heartbeat leaf. A transient
        // failure or a slow attempt is retried with backoff (Python
        // `_start_with_resilience_config`).
        match self.start_database_with_resilience().await {
            Ok(StartOutcome::Started) => {}
            Ok(StartOutcome::StopRequested) => {
                running.stop_after_failed_start().await;
                return Ok(WorkerRunCompleted::Stopped);
            }
            Err(error) => {
                running.stop_after_failed_start().await;
                return Err(error);
            }
        }
        // Server facts of the profile, before any claim: a warning, never a
        // refusal (Python `_log_connection_fit`).
        let _logged =
            log_connection_fit_at_boot(&self.profile, &self.app_config.database, &self.broker)
                .await;
        let batcher = match self.finalize_batcher() {
            Ok(batcher) => batcher,
            Err(error) => {
                running.stop_after_failed_start().await;
                return Err(error);
            }
        };
        let claims = match self.stop_claims() {
            Ok(claims) => claims,
            Err(error) => {
                running.stop_after_failed_start().await;
                return Err(error);
            }
        };
        self.serve(running, batcher, claims, liveness_setup).await
    }

    /// The claim work that the stop of this worker bounds ([`StopClaims`]):
    /// from its claim budget, and the bound of the deadline of a unit of
    /// parent work on the main pool of the broker, which runs the claim pass
    /// and the release of the claimed rows.
    ///
    /// Errors: the [`WorkerError`] of a broker whose core pools cannot be
    /// built.
    fn stop_claims(&self) -> Result<StopClaims, WorkerError> {
        // The core handle gives its main pool with a write token only; the
        // token ends with this function and no statement runs under it.
        let (open, _write) = self.broker.core_pools_for_write()?;
        Ok(StopClaims::of_worker(
            claim_budget(&self.profile.profile, self.app_config.prefetch_buffer),
            open.main().worker_parent_work_bound(),
        ))
    }

    /// The finalize batcher of the plain successes, on the worker pool of
    /// the broker: as many flushers as its batch connections leave after the
    /// claim pass, the queue bound [`finalize_queue_bound`] (strictly above
    /// the held ends and the tasks in flight), and the uncut end-write
    /// deadline of the pool as its statement bound.
    ///
    /// Errors: [`WorkerError::Broker`] when the broker's core pools cannot
    /// be built; [`WorkerError::Config`] when its main pool keeps no reserve
    /// (a broker not built with the worker pool, as [`Worker::from_plan`]
    /// builds it), or leaves no connection for a flusher.
    fn finalize_batcher(&self) -> Result<FinalizeBatcher<WorkerPoolSuccessWrite>, WorkerError> {
        // The core handle gives its main pool with a write token only; the
        // token ends with this function and no statement runs under it.
        let (open, _write) = self.broker.core_pools_for_write()?;
        let sizing = open.main().sizing();
        match sizing.reserve() {
            Reserve::KeepFree(_) => {}
            Reserve::NoReserve => {
                return Err(WorkerError::Config(
                    "the broker of a worker needs the worker pool, which keeps connections free \
                     for the per-task writes, and the loops of the worker parent, which bound \
                     its work by the runner heartbeat interval; build the worker with \
                     Worker::from_plan, which connects its broker with both"
                        .to_owned(),
                ))
            }
        }
        let flushers = FlusherBound::of_worker_pool(&sizing)
            .map_err(|refused| WorkerError::Config(refused.to_string()))?;
        Ok(FinalizeBatcher::new(
            WorkerPoolSuccessWrite::new(Arc::clone(&self.broker), self.worker_id.clone()),
            open.main().end_write_bound(),
            finalize_queue_bound(&self.profile.profile, self.app_config.prefetch_buffer),
            flushers,
        ))
    }

    /// Log the settings of the claim (Python `start`: the concurrency line
    /// and `_log_claim_plan`).
    fn log_claim_settings(&self, children: &WorkerChildren) {
        let profile = &self.profile.profile;
        let claim = ClaimColumns::of_profile(profile);
        tracing::info!(
            "Concurrency config: processes={}, shared_async_children={}, \
             shared_thread_children={}, seats={}, cluster_wide_cap={}, max_claim_per_worker={}, \
             max_claim_batch={}",
            profile.isolated.child_count(),
            profile.shared_async.child_count(),
            profile.shared_thread.child_count(),
            profile.seat_count(),
            self.app_config
                .cluster_wide_cap
                .claim_parameter()
                .map_or_else(|| "unlimited".to_owned(), |cap| cap.to_string()),
            describe_task_limit(claim.claim.claimed_per_worker),
            describe_task_limit(claim.claim.per_queue_per_pass),
        );
        let plan = children.service().plan();
        tracing::info!("Claim plan: {}", describe_claim_plan(plan));
        if let Some(line) = unserved_classes_line(plan) {
            tracing::info!("{line}");
        }
    }

    /// The claim limit of a task count of the profile; no limit is 0, the
    /// value the claim function reads as none.
    fn claim_limit(setting: TaskLimitSetting) -> u32 {
        match setting {
            TaskLimitSetting::TaskLimit { tasks } => tasks.get(),
            TaskLimitSetting::NoTaskLimit {} => 0,
        }
    }

    /// Whether `max_claim_batch` caps a pass.
    fn claim_batch_limit(&self) -> ClaimBatchLimit {
        match self.profile.profile.claim.per_queue_per_pass {
            TaskLimitSetting::TaskLimit { .. } => ClaimBatchLimit::CapsThePass,
            TaskLimitSetting::NoTaskLimit {} => ClaimBatchLimit::NoCap,
        }
    }

    /// The arguments of one claim pass with `classes`, the budgets and
    /// routes of the slots now (Python `_claim_params`), the task names
    /// that this worker skips now (`skipped_task_names`), and what is taken
    /// on this worker now (`local_taken`).
    fn claim_request(
        &self,
        classes: ClaimClasses,
        skipped_task_names: SkippedTaskNames,
        local_taken: LocalTaken,
    ) -> ClaimPassRequest {
        let ordered = self.ordered_queues();
        let queue_priority: std::collections::HashMap<String, i32> = ordered
            .iter()
            .map(|queue| {
                let priority = self
                    .worker_config
                    .queue_priorities
                    .get(queue)
                    .copied()
                    .unwrap_or(100);
                (queue.clone(), priority)
            })
            .collect();
        let queue_max_concurrency: std::collections::HashMap<String, u32> = ordered
            .iter()
            .filter_map(|queue| {
                self.worker_config
                    .queue_max_concurrency
                    .get(queue)
                    .map(|&cap| (queue.clone(), cap))
            })
            .collect();
        let claim = &self.profile.profile.claim;
        ClaimPassRequest {
            worker_id: self.worker_id.clone(),
            lock_keys: self.claim_lock_keys(&ordered),
            queues: ordered,
            queue_priority,
            queue_max_concurrency,
            hard_cap_mode: self.app_config.prefetch_buffer == 0,
            classes,
            prefetch_buffer: self.app_config.prefetch_buffer,
            max_claim_per_worker: Self::claim_limit(claim.claimed_per_worker),
            max_claim_batch: Self::claim_limit(claim.per_queue_per_pass),
            cluster_wide_cap: self.app_config.cluster_wide_cap.claim_parameter(),
            claim_lease_ms: claim_lease(&self.app_config),
            skipped_task_names,
            local_taken,
        }
    }

    /// One claim pass (Python `_claim_and_dispatch_all`): the claim with the
    /// budgets and routes of the slots now, the task names of `skips` and
    /// what is taken on the worker now (a child or seat that a task or a
    /// row of `hold` takes counts as taken whatever the database counts, and
    /// no row of a live task is taken), the workflow filter, the row class
    /// check, the return of unregistered claims, then each row to the pool
    /// of its kind. The answers of the
    /// return go into `skips`. A row of a queue that `hold` checks waits in
    /// `hold` with the budget of its route; then the start check admits the
    /// held rows that their queue's count leaves room for and that a free
    /// child of their budget takes now, also on a pass that claimed nothing.
    /// A row of a class that the plan does not serve is submitted at once:
    /// it reaches no child, and its claim goes back to the queue
    /// (`NoChildOfItsKind`), as for an uncapped queue.
    ///
    /// A stop asked during the pass ends it after the statement it is in
    /// ([`ClaimTurn::CutAtStop`]): no later step runs and no row of the pass
    /// is dispatched; the stop returns its CLAIMED rows to their queue
    /// ([`release_own_claims`]). A stop asked after the dispatch skips the
    /// start check; the stop returns the held rows ([`return_held_rows`]).
    ///
    /// A failed return of unregistered claims still dispatches the
    /// registered rows and runs the start check; the turn is
    /// [`ClaimTurn::ReturnFailed`].
    ///
    /// `turn` moves the `/livez` turn of the loop before each database step
    /// of the pass, the start check included.
    ///
    /// Errors: the error of the claim, the filter, the class return or the
    /// start check. The rows the claim committed before a later step failed
    /// go back when their lease expires; the rows submitted before the start
    /// check failed run, and the held rows stay held.
    async fn claim_and_dispatch(
        &self,
        steps: &BrokerClaimSteps,
        children: &WorkerChildren,
        writer: &Arc<OutcomeWriter>,
        writes: &mut JoinSet<()>,
        hold: &mut QueueCapHold,
        skips: &mut LearnedSkips,
        waits: &mut NameWaits,
        turn: &EndpointStepTurn<'_>,
    ) -> Result<ClaimTurn, WorkerError> {
        let service = children.service();
        let request = self.claim_request(
            service.claim_classes(),
            skips.current(tokio::time::Instant::now()),
            children.local_taken(hold.held_per_budget()),
        );
        let end = claim_for_dispatch(
            steps,
            &request,
            &self.registered,
            &self.telemetry,
            &self.cancel,
            turn,
        )
        .await?;
        match end {
            ClaimPassEnd::Ran(claimed) => {
                learn_skips(skips, &claimed.learned);
                log_waits_learned(&waits.learn(
                    &claimed.learned,
                    tokio::time::Instant::now(),
                    Utc::now(),
                ));
                self.dispatch_claimed(children, writer, writes, hold, claimed.rows, turn)
                    .await?;
                Ok(ClaimTurn::Passed(claimed.counts))
            }
            ClaimPassEnd::ReturnFailed {
                dispatch: claimed,
                error,
            } => {
                self.dispatch_claimed(children, writer, writes, hold, claimed.rows, turn)
                    .await?;
                Ok(ClaimTurn::ReturnFailed {
                    counts: claimed.counts,
                    error: WorkerError::from(error),
                })
            }
            ClaimPassEnd::CutAtStop { claimed } => Ok(ClaimTurn::CutAtStop { claimed }),
        }
    }

    /// Dispatch the rows of a pass, in claim order: a row of a queue that
    /// `hold` checks waits there with the budget of its route, any other row
    /// goes to the pool of its kind. Then, unless the stop was asked, the
    /// start check admits the held rows that fit now; `turn` moves before
    /// its statement.
    ///
    /// Errors: the error of the start check; the rows submitted before it
    /// run, and the held rows stay held.
    async fn dispatch_claimed(
        &self,
        children: &WorkerChildren,
        writer: &Arc<OutcomeWriter>,
        writes: &mut JoinSet<()>,
        hold: &mut QueueCapHold,
        rows: Vec<ClaimedRow>,
        turn: &EndpointStepTurn<'_>,
    ) -> Result<(), WorkerError> {
        let plan = children.service().plan();
        for row in rows {
            match (hold.holds(&row.queue_name), plan.route(row.execution)) {
                (true, ClaimRoute::ServedBy(budget)) => hold.hold(row, budget),
                (false, _) | (true, ClaimRoute::NotServed) => {
                    self.dispatch(children, writer, writes, row, StartCount::Unchecked);
                }
            }
        }
        if self.cancel.is_cancelled() {
            return Ok(());
        }
        let admitted = admit_held_rows(
            &self.broker,
            &self.worker_id,
            hold,
            || children.free_capacity(),
            turn,
        )
        .await?;
        for admitted in admitted {
            self.dispatch(
                children,
                writer,
                writes,
                admitted.row,
                StartCount::Admitted {
                    _started: admitted.started,
                },
            );
        }
        Ok(())
    }

    /// Submit one claimed row to the pool of its kind, and spawn the write
    /// of its end (Python `_dispatch_one`, `_finalize_after`). When the write
    /// ends, the claim loop is woken: a slot or seat is free again (Python
    /// `_capacity_released`). An admitted row of a capped queue counts in
    /// its queue's start check until the write ends (`count`). Never fails
    /// for a task: a task that reaches no child ends `NotDispatched`, and its
    /// claim goes back to the queue. The placement of the task on a child is
    /// always watched: the attempt row keeps it, and with telemetry on it is
    /// the `AttemptPlaced` point.
    fn dispatch(
        &self,
        children: &WorkerChildren,
        writer: &Arc<OutcomeWriter>,
        writes: &mut JoinSet<()>,
        row: ClaimedRow,
        count: StartCount,
    ) {
        let read = row.read;
        let claimed = claimed_of(row);
        let task = claimed.task.clone();
        let telemetry = self.telemetry.clone();
        let (watch, receipt) = watched_placement(writer.held_ends());
        let submitted = children.submit_watched(claimed, watch);
        let writer = Arc::clone(writer);
        let released = Arc::clone(&self.capacity_released);
        let settle = async move {
            let settled =
                follow_attempt(writer.as_ref(), &telemetry, &task, read, receipt, submitted).await;
            tracing::debug!(task_id = %task.task_id, attempt = task.retry.attempt().get(), trace_id = task.trace_id.log_field(), settlement = ?settled, "attempt end settled");
        };
        writes.spawn(settle_then_release(settle, count, released));
    }

    /// The claim loop (Python `run_forever`): one pass per wake; a pass that
    /// may have left work no wake announces runs again at once. A retryable
    /// error backs off and claims again; any other error, or a retryable one
    /// after the backoff, is returned and stops the worker.
    ///
    /// Each turn reads the claim gate first ([`claim_gate`]: the liveness
    /// lock in `lock`, then the held ends in `held_ends`). While it is
    /// closed the turn runs no pass: no claim, and no start of a row held
    /// for its queue cap. The end of an outcome write wakes the loop, so the
    /// gate is read again when a held end leaves; a confirmation of the lock
    /// after a loss wakes it too.
    ///
    /// The `/livez` turn: before each turn and each wait, within the wait;
    /// before each database step of a pass, within `step_bound`, the bound
    /// of the longest step of a pass of this worker.
    async fn claim_loop(
        &self,
        children: &WorkerChildren,
        writer: &Arc<OutcomeWriter>,
        writes: &mut JoinSet<()>,
        hold: &mut QueueCapHold,
        claim_wakes: &ClaimWakes,
        gate_inputs: ClaimGateInputs<'_>,
        step_bound: ClaimPassBound,
    ) -> Option<WorkerError> {
        let ClaimGateInputs { lock, held_ends } = gate_inputs;
        let steps = BrokerClaimSteps::new(
            Arc::clone(&self.broker),
            self.worker_id.clone(),
            self.app_config.recovery.no_capable_worker_grace_ms,
        );
        let turn = EndpointStepTurn::new(&self.endpoint, step_bound);
        let mut skips = LearnedSkips::new();
        let mut waits = NameWaits::new(self.app_config.recovery.no_capable_worker_grace_ms);
        let mut claim_backoff = RetryBackoff::from_config(&self.app_config.resilience);
        let mut short_passes: u32 = 0;
        let poll_interval =
            Duration::from_millis(self.app_config.resilience.notify_poll_interval_ms);
        let mut gate_seen = GateSeen::Open;
        loop {
            if self.cancel.is_cancelled() {
                return None;
            }
            self.endpoint.claim_turn_within(Duration::ZERO);
            reap_finished(writes);
            // Each turn drains the owed notices of every process: a write
            // whose own drain failed, or a caller's transaction that
            // committed after its watch ended, waits at most one turn.
            self.broker.poke_owed_notices();
            let gate = claim_gate(lock, held_ends);
            gate_seen = note_claim_gate(gate_seen, gate);
            match gate {
                ClaimGate::Open => {
                    let pass = self
                        .claim_and_dispatch(
                            &steps, children, writer, writes, hold, &mut skips, &mut waits, &turn,
                        )
                        .await;
                    self.telemetry.claim_pass(match &pass {
                        Ok(ClaimTurn::ReturnFailed { .. }) | Err(_) => ClaimPassResult::Failed,
                        Ok(turn) if turn.claimed() > 0 => ClaimPassResult::Claimed,
                        Ok(_) => ClaimPassResult::Empty,
                    });
                    match pass {
                        Ok(ClaimTurn::CutAtStop { claimed }) => {
                            tracing::info!(
                                claimed,
                                "the stop cut the claim pass after its claim; the stop returns its \
                                 {claimed} claimed rows to their queue",
                            );
                            return None;
                        }
                        Ok(ClaimTurn::Passed(counts)) => {
                            claim_backoff.reset();
                            let repass = counts
                                .left_unannounced_work(self.claim_batch_limit(), short_passes);
                            short_passes = counts.short_passes_after(short_passes);
                            if repass {
                                continue;
                            }
                        }
                        Ok(ClaimTurn::ReturnFailed { error, .. }) | Err(error)
                            if error.is_retryable() && claim_backoff.can_retry() =>
                        {
                            let delay = claim_backoff.next_delay_seconds();
                            tracing::warn!(
                                error = %error,
                                attempt = claim_backoff.attempts(),
                                delay_s = format!("{:.2}", delay),
                                "Worker loop error: {error}. Retrying in {delay:.1}s (attempt {})",
                                claim_backoff.attempts(),
                            );
                            let wait = Duration::from_secs_f64(delay);
                            self.endpoint.claim_turn_within(wait);
                            tokio::select! {
                                _ = self.cancel.cancelled() => return None,
                                _ = tokio::time::sleep(wait) => {}
                            }
                            continue;
                        }
                        Ok(ClaimTurn::ReturnFailed { error, .. }) | Err(error) => {
                            tracing::error!(
                                error = %error,
                                attempts = claim_backoff.attempts(),
                                retryable = error.is_retryable(),
                                "claim error with no retry left: {error}; shutting down",
                            );
                            return Some(error);
                        }
                    }
                }
                ClaimGate::LivenessNotHeld
                | ClaimGate::HeldEndsFull { .. }
                | ClaimGate::HeldBytesFull { .. } => {}
            }
            self.endpoint.claim_turn_within(poll_interval);
            let wake = tokio::select! {
                wake = wait_for_claim_wake(
                    &self.cancel,
                    &self.capacity_released,
                    children.board(),
                    claim_wakes,
                    poll_interval,
                ) => wake,
                () = lock.regained() => ClaimWake::LivenessRegained,
            };
            match wake {
                ClaimWake::Cancelled => return None,
                ClaimWake::ListenerClosed => {
                    tracing::info!("the listener stopped, shutting down");
                    return None;
                }
                ClaimWake::DatabaseNotification => {
                    claim_wakes
                        .drain_pending(self.worker_config.coalesce_notifies)
                        .await;
                }
                ClaimWake::ListenerGap
                | ClaimWake::LivenessRegained
                | ClaimWake::CapacityReleased
                | ClaimWake::ChildReady
                | ClaimWake::PollElapsed => {}
            }
        }
    }

    /// Serve: the listener, the service loops and the claim loop on started
    /// children; then the stop.
    async fn serve(
        &self,
        running: RunningChildren,
        batcher: FinalizeBatcher<WorkerPoolSuccessWrite>,
        claims: StopClaims,
        liveness_setup: LivenessSetup,
    ) -> Result<WorkerRunCompleted, WorkerError> {
        let RunningChildren {
            children,
            spawner,
            live,
            handler,
        } = running;

        // Print the startup banner before any log lines.
        crate::worker::cli::banner::print_banner(&crate::worker::cli::banner::BannerInfo {
            worker_id: &self.worker_id,
            worker_config: &self.worker_config,
            app_config: &self.app_config,
            profile: &self.profile.profile,
            tasks: &self.registered,
            role: "worker",
        });
        tracing::info!(
            worker_id = %self.worker_id,
            queues = ?self.worker_config.queues,
            profile = %self.profile.name,
            cluster_wide_cap = ?self.app_config.cluster_wide_cap,
            prefetch_buffer = self.app_config.prefetch_buffer,
            claim_lease_ms = ?self.app_config.claim_lease_ms,
            "worker starting",
        );
        self.log_claim_settings(&children);

        // Check the session URL, then subscribe the claim wakes, the pings
        // and the cancel notices on the broker's listener, with resilience.
        let WorkerSubscriptions {
            claim_wakes,
            pings,
            cancel_notices,
        } = match self.connect_listener_with_resilience().await {
            Ok(subscriptions) => subscriptions,
            Err(error) => {
                RunningChildren {
                    children,
                    spawner,
                    live,
                    handler,
                }
                .stop_after_failed_start()
                .await;
                return Err(error);
            }
        };

        // The ends whose writes wait, bounded by the seats and the held
        // results budget: the liveness watchdog counts them as held tasks,
        // and the claim loop reads their gate. A lock confirmation after a
        // loss that wakes them also starts the reconnect ramp of the
        // batcher: both share the batcher's record.
        let held_ends = HeldEnds::new(
            HeldEndsCapacity::of_profile(&self.profile.profile),
            liveness_setup.ride_through.held_results(),
            batcher.lock_regains(),
            self.telemetry.clone(),
        );
        // Each end is held from its read for min(RB, F), or gets one send
        // when it is not held. The stop waits for the longest end write.
        let end_writes =
            self.end_write_bounds(&liveness_setup.ride_through, batcher.statement_bound());
        let stop_bounds =
            StopBounds::of_worker(claims, self.profile.profile.drain_timeout.get(), end_writes);
        tracing::info!(
            worker_stop_bound_s = stop_bounds.worker_stop().as_secs_f64(),
            lock_release_bound_s = stop_bounds.lock_release().as_secs_f64(),
            outcome_write_drain_s = stop_bounds.outcome_write_drain().get().as_secs_f64(),
            "{}",
            stop_bounds.boot_line(),
        );
        // The liveness lock is held before the first claim, until every task
        // of the stop ended: a peer that finds it free in two passes far
        // enough apart recovers this worker's rows. Each take publishes the
        // worker's capability with its generation, so the worker is never
        // live without it: before its claim loop, its start hook and any
        // send of its tasks.
        let liveness_start = match self.capability(children.service().plan()) {
            Ok(capability) => {
                self.start_liveness_with_resilience(
                    &HeldWork {
                        dispatches: live.clone(),
                        ends: held_ends.clone(),
                    },
                    &liveness_setup,
                    LivenessTake {
                        lock_release_bound: stop_bounds.lock_release(),
                        capability: &capability,
                    },
                )
                .await
            }
            Err(refused) => Err(WorkerError::Config(refused.to_string())),
        };
        let StartedLivenessLock {
            running: liveness,
            holder: liveness_holder,
        } = match liveness_start {
            Ok(Some(started)) => started,
            Ok(None) => {
                RunningChildren {
                    children,
                    spawner,
                    live,
                    handler,
                }
                .stop_after_failed_start()
                .await;
                return Ok(WorkerRunCompleted::Stopped);
            }
            Err(error) => {
                RunningChildren {
                    children,
                    spawner,
                    live,
                    handler,
                }
                .stop_after_failed_start()
                .await;
                return Err(error);
            }
        };

        // Liveness pings are answered off the claim path.
        let ping_responder = spawn_ping_responder(
            pings,
            PingResponder {
                broker: Arc::clone(&self.broker),
                worker_id: self.worker_id.clone(),
                hostname: self.hostname.clone(),
                pid: std::process::id() as i32,
            },
            self.cancel.clone(),
        );

        let holding = EndHolding::new(
            held_ends.clone(),
            end_writes.held_span,
            end_writes.single_send_span,
        );
        // The worker process holds the claims: the attempt row of a start
        // refused while its row is CLAIMED records it.
        let worker_pid = crate::worker::executor::protocol::ProcessId::new(std::process::id())
            .expect("the OS gives a process a pid from 1 to the largest pid_t")
            .as_pid_t();
        let writer = Arc::new(
            OutcomeWriter::new(
                Arc::clone(&self.broker),
                Arc::clone(&self.child_specs),
                self.worker_id.clone(),
                self.app_config.payload.clone(),
                batcher.clone(),
                holding,
                ClaimHolder::of_process(self.hostname.clone(), worker_pid),
            )
            .with_telemetry(self.telemetry.clone())
            .with_coverage_wake(self.coverage_wake.clone()),
        );
        let stops = ChildrenStopCell::default();
        let services = match self.spawn_services(
            &children,
            &live,
            &stops,
            ServiceListeners {
                ping_responder,
                cancel_notices,
            },
            liveness_holder,
            liveness.exit_facts(),
            handler.view(),
        ) {
            Ok(services) => services,
            Err(error) => {
                self.cancel.cancel();
                RunningChildren {
                    children,
                    spawner,
                    live,
                    handler,
                }
                .stop_after_failed_start()
                .await;
                // The start failed: the worker exits with this error, also
                // when the line watch saw an advance meanwhile, and its
                // liveness row stays.
                let _ended = liveness
                    .stop(StopOutcome::LeftWork(LeftWork::StartFailed))
                    .await;
                return Err(error);
            }
        };
        // The handler child gets its ready bound; the worker claims after it
        // in every case.
        handler.first_boot(&self.cancel).await;
        // The start ended: the first generation is in, and no claim ran. The
        // claim gate opens only while the liveness lock is confirmed held,
        // which a start that found a stale session of this worker holding the
        // lock does not yet confirm.
        self.serving.store(true, Ordering::Release);
        #[cfg(feature = "metrics-endpoint")]
        self.endpoint
            .claiming(|| crate::worker::probes::ServingFacts {
                board: Arc::clone(children.board()),
                lock: liveness.hold_view(),
            });
        match &self.on_started {
            OnStarted::Nothing => {}
            OnStarted::Call(hook) => hook().await,
        }
        tracing::info!(worker_id = %self.worker_id, "worker ready");

        let mut writes: JoinSet<()> = JoinSet::new();
        // Soft-cap mode: the claimed rows of each capped queue wait here
        // until a claim pass finds room under the queue's cap.
        let mut hold = QueueCapHold::new(StartCheckCaps::of_mode(
            self.app_config.prefetch_buffer,
            &self.worker_config.queue_max_concurrency,
        ));
        let lock = liveness.hold_view();
        let fatal_claim_error = self
            .claim_loop(
                &children,
                &writer,
                &mut writes,
                &mut hold,
                &claim_wakes,
                ClaimGateInputs {
                    lock: &lock,
                    held_ends: &held_ends,
                },
                claims.claim_pass,
            )
            .await;
        self.endpoint.stopping();

        // Stop the claim loop and every service loop on every exit path,
        // including a fatal claim error that broke the loop without a prior
        // cancel (C11). Idempotent when a signal already fired the token.
        self.cancel.cancel();
        // The drain begins: from the flag on, a peer that claims a row of a
        // task name that only this worker registers runs it as today instead
        // of waiting for this worker. The write runs beside the stop; the
        // stop waits for it before the liveness lock is released, at most
        // until its own statement bound from here.
        let drain_mark = start_drain_mark(&self.broker, &self.worker_id);
        let drain = self.profile.profile.drain_timeout.get();
        RunningChildren::stop_pools(children, drain).await;
        // Rows that waited for their queue cap never reached a child: return
        // them to their queue, with the writes that the drain below bounds.
        return_held_rows(&mut hold, &writer, &mut writes, &self.telemetry);
        // After the pools: every end is read, so the writes have database
        // work left only, and each settles within the outcome write drain. A
        // write that the drain cancels leaves its row in the batcher, and
        // the close still writes it.
        let writes_stopped = drain_then_close(
            &mut writes,
            stop_bounds.outcome_write_drain(),
            &held_ends,
            &batcher,
        )
        .await;
        // No part of the worker starts a claimed row any more: the rows still
        // claimed (a cut claim pass, a claim of unknown commit, a failed
        // release) go back to their queue before the liveness lock is free.
        let own_claims = release_own_claims(
            &self.broker,
            &self.worker_id,
            stop_bounds.own_claims(),
            &self.telemetry,
        )
        .await;
        log_own_claims_released(&own_claims);
        // The events of the drain are in the queue: the handler child gets
        // them within its stop flush, then its stop frame.
        handler.stop().await;
        // Last: the runner heartbeats covered the drain above, and their
        // watchdog keeps the exit bound of a fail-closed stop until here.
        let services = services.stop_runner_beats().await;
        // Every task ended: the liveness lock is released, so a peer may
        // recover a row that the stop left at its next passes. The drain flag
        // write ends first. A worker whose line an advance supersedes ends its
        // liveness row first, only after a clean stop.
        let _drain_mark_end = finish_drain_mark(drain_mark).await;
        let worker_stop = worker_stop_of(
            writes_stopped,
            &own_claims,
            &services.fail_closed_stop.state(),
        );
        let liveness_end = liveness.stop(worker_stop).await;
        RunningChildren::stop_spawner(spawner).await;
        tracing::info!("Worker stopped");
        let result = Self::stop_result(services, &stops, fatal_claim_error);
        let stop_error = match &result {
            Ok(()) => None,
            Err(error) => Some(error.to_string()),
        };
        let ended = serve_end(liveness_end, result);
        log_serve_end(&self.worker_id, liveness_end, stop_error.as_deref(), &ended);
        serve_end_with_record(&self.broker, ended).await
    }

    /// The result of a stopped worker, the first cause that holds: the
    /// runner heartbeats failed closed; the children stopped the worker; a
    /// fatal claim error; a service loop died. A failed start hook stops the
    /// worker gracefully.
    fn stop_result(
        mut services: ServicesStopped,
        stops: &ChildrenStopCell,
        fatal_claim_error: Option<WorkerError>,
    ) -> Result<(), WorkerError> {
        match services.fail_closed_stop.state() {
            FailClosedState::Watching => {}
            FailClosedState::FailedClosed { cause } => {
                return Err(WorkerError::RunnerHeartbeatLost { cause });
            }
        }
        match stops.take() {
            None | Some(ChildrenStop::HookFailed) => {}
            Some(ChildrenStop::PoolFailed(failure)) => {
                return Err(WorkerError::PoolFailed(failure))
            }
            Some(ChildrenStop::BaselineOverLimit(over)) => {
                return Err(WorkerError::BaselineOverLimit(over))
            }
        }
        if let Some(error) = fatal_claim_error {
            return Err(error);
        }
        // A service-loop death fired the token to get here; surface it so the
        // process exits non-zero instead of reporting a clean shutdown
        // (C11-inverse).
        if let Ok(exit) = services.fatal_rx.try_recv() {
            return Err(WorkerError::ServiceLoopDied {
                service: exit.service,
                reason: exit.reason,
            });
        }
        Ok(())
    }

    /// Start the service loops: the claimer heartbeat, the reaper, the
    /// worker snapshot, the runner heartbeats of the tasks that children
    /// hold, the cancel router of the operator cancels of those tasks, the
    /// watch of the pool failure and the new-kind baseline guard. Each of
    /// them, the ping responder of `listeners` and `liveness_holder` (the
    /// holder of the liveness lock) runs under a watchdog: one that ends
    /// with no stop request stops the worker with `ServiceLoopDied`
    /// (C11-inverse). With stale running recovery off, no task depends on a
    /// runner beat: a beat writer that dies is logged once and the worker
    /// runs on ([`launch_runner_beats`]). The cancel router runs until the
    /// runner beats stop, so a cancel reaches a task that runs while the
    /// pools drain.
    ///
    /// Errors: [`WorkerError::Config`] when the runner heartbeat pool is
    /// refused, or its watchdog thread does not start.
    fn spawn_services(
        &self,
        children: &WorkerChildren,
        live: &LiveDispatches,
        stops: &ChildrenStopCell,
        listeners: ServiceListeners,
        liveness_holder: JoinHandle<()>,
        liveness_exits: LivenessExitFacts,
        handler_child: HandlerChildView,
    ) -> Result<Services, WorkerError> {
        let ServiceListeners {
            ping_responder,
            cancel_notices,
        } = listeners;
        let claimer_interval =
            Duration::from_millis(self.app_config.recovery.claimer_heartbeat_interval_ms);
        let claimer_hb = spawn_claimer_heartbeat(
            Arc::clone(&self.broker),
            self.worker_id.clone(),
            self.hostname.clone(),
            std::process::id() as i32,
            claimer_interval,
            effective_claim_lease_ms(&self.app_config),
            self.app_config.max_claim_renew_age_ms,
            self.cancel.clone(),
        );
        let reaper_health = new_reaper_health();
        let reaper = self.spawn_reaper_loop(Arc::clone(&reaper_health));
        let state_loop = crate::worker::worker_state::spawn_worker_state_loop(
            Arc::clone(&self.broker),
            self.worker_id.clone(),
            self.hostname.clone(),
            std::process::id() as i32,
            self.worker_config.clone(),
            self.app_config.clone(),
            reaper_health,
            children.view(),
            ClaimColumns::of_profile(&self.profile.profile),
            self.profile.name.clone(),
            Utc::now(),
            self.endpoint.clone(),
            handler_child,
            self.telemetry.clone(),
            self.cancel.clone(),
        );
        // Runner heartbeats: one fenced statement per interval for every
        // task a child holds, on its own connection, written from a thread
        // and a runtime of their own (no work on this runtime delays them),
        // and a fail-closed watchdog thread (exit 77). They run until the
        // pools drained, so they have their own token, cancelled after the
        // outcome writes. A watchdog that fails closed first reads the exits
        // of the liveness
        // lock (82, then 79: the fixed order), then kills the children that
        // hold tasks and stops the worker through its token.
        let beats_cancel = CancellationToken::new();
        let fail_closed_stop = FailClosedStop::new(self.cancel.clone());
        let beat_pool = runner_beat_pool(&self.app_config.database).map_err(|error| {
            WorkerError::Config(format!("the runner heartbeat pool is refused: {error}"))
        })?;
        let (runner_beat_watch, runner_beats) = launch_runner_beats(
            Arc::new(beat_pool),
            BeatSender {
                worker_id: self.worker_id.clone(),
                hostname: self.hostname.clone(),
                pid: std::process::id() as i32,
            },
            Duration::from_millis(self.app_config.recovery.runner_heartbeat_interval_ms),
            StaleRunningRecovery::from_config(&self.app_config.recovery),
            live.clone(),
            beats_cancel.clone(),
            fail_closed_stop.clone(),
            liveness_exits,
            self.process_exit.clone(),
        )
        .map_err(|error| {
            WorkerError::Config(format!(
                "the runner heartbeat watchdog thread did not start: {error}"
            ))
        })?;
        let cancel_router = spawn_cancel_router(
            cancel_notices,
            live.clone(),
            BrokerClaimStates {
                broker: Arc::clone(&self.broker),
                worker_id: self.worker_id.clone(),
            },
            beats_cancel.clone(),
        );
        let pool_failure = tokio::spawn(watch_pool_failure(
            Arc::clone(children.board()),
            stops.clone(),
            self.cancel.clone(),
        ));
        let new_kind_baselines = tokio::spawn(watch_new_kind_baselines(
            Arc::clone(children.board()),
            baseline_limits(&self.profile.profile),
            stops.clone(),
            self.cancel.clone(),
        ));

        // Supervise the service loops (C11-inverse): a loop that dies without
        // a shutdown request must not leave the worker claiming with lease
        // renewal, stale-task recovery, or liveness advertising dead. The
        // claim wakes need no watchdog: the claim loop reads them, and a
        // stopped listener ends it.
        let (fatal_tx, fatal_rx) =
            mpsc::unbounded_channel::<crate::worker::supervision::ServiceExit>();
        let watched: [(&'static str, tokio::task::JoinHandle<()>); 9] = [
            ("claimer-heartbeat", claimer_hb),
            ("runner-heartbeat", runner_beats),
            ("cancel-router", cancel_router),
            ("reaper", reaper),
            ("worker-state", state_loop),
            ("ping-responder", ping_responder),
            ("slot-failure-watch", pool_failure),
            ("new-kind-baseline-watch", new_kind_baselines),
            ("liveness-lock", liveness_holder),
        ];
        for (service, handle) in watched {
            crate::worker::supervision::spawn_service_watchdog(
                service,
                handle,
                self.cancel.clone(),
                fatal_tx.clone(),
            );
        }
        drop(fatal_tx);
        Ok(Services {
            fatal_rx,
            beats_cancel,
            runner_beat_watch,
            fail_closed_stop,
        })
    }

    /// Request graceful shutdown.
    pub fn request_stop(&self) {
        self.cancel.cancel();
    }

    /// Return a clone of the cancellation token.
    pub fn cancel_token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    /// Worker instance ID.
    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }

    // ----- listener setup with resilience -----

    /// Check the pools and the session URL, then subscribe the claim wakes of
    /// every queue and the ping channel on the broker's listener.
    ///
    /// The check runs at every worker boot, with or without PgBouncer mode
    /// (Python `validate_worker_database_paths`): one session check on the
    /// statement layer ([`PostgresBroker::check_worker_session`]). A
    /// statement-pooled URL or a URL that does not keep session state is
    /// refused, not retryable; a database that cannot be reached is
    /// retryable.
    async fn try_connect_listener(&self) -> Result<WorkerSubscriptions, WorkerError> {
        let channels = self
            .worker_config
            .queues
            .iter()
            .map(|queue| queue_channel(queue))
            .collect::<Result<Vec<ChannelName>, WorkerError>>()?;
        self.broker
            .check_worker_session()
            .await
            .map_err(WorkerError::SessionCheck)?;
        let listener = self.broker.listener();
        let mut subscriptions = Vec::with_capacity(channels.len());
        for channel in channels {
            subscriptions.push(
                listener
                    .subscribe_wake(channel, PayloadFilter::AnyPayload)
                    .await
                    .map_err(WorkerError::Listener)?,
            );
        }
        // The global task_new channel is deliberately NOT subscribed: the
        // per-queue channels cover every insert and capacity signal this worker
        // can act on, while task_new wakes every worker for every insert
        // cluster-wide (thundering herd). The trigger still emits task_new for
        // external observers. Parity with horsies PR #101 cafc9200.
        // Subscribe to the shared liveness-ping channel and to the cancel
        // notices BEFORE any background loop is spawned, so a subscription
        // failure cannot orphan running loops.
        let pings = listener
            .subscribe_payloads(
                fixed_channel(WORKER_PING_CHANNEL),
                default_payload_capacity(),
            )
            .await
            .map_err(WorkerError::Listener)?;
        let cancel_notices = listener
            .subscribe_payloads(fixed_channel(CANCEL_CHANNEL), default_payload_capacity())
            .await
            .map_err(WorkerError::Listener)?;
        Ok(WorkerSubscriptions {
            claim_wakes: ClaimWakes { subscriptions },
            pings,
            cancel_notices,
        })
    }

    /// The connection plan of the liveness lock and the ride-through of this
    /// worker: the declared outage tolerance, the override of its profile and
    /// its recovery config, against the connect bound of the session URL.
    /// Reads the connection environment; connects to nothing.
    ///
    /// Errors: [`WorkerError::LivenessLock`] for a refused plan;
    /// [`WorkerError::OutageTolerance`] for a tolerance that does not fit
    /// this worker.
    fn liveness_setup(&self) -> Result<LivenessSetup, WorkerError> {
        let plan = liveness_connect_plan(&self.app_config.database)
            .map_err(|refused| WorkerError::LivenessLock(LivenessStartError::Plan(refused)))?;
        let ride_through = RideThrough::resolve(
            self.app_config.database_outage_tolerance,
            self.profile.profile.held_results_budget,
            &self.profile.name,
            &self.app_config.recovery,
            plan.attempt_bound(),
        )
        .map_err(WorkerError::OutageTolerance)?;
        Ok(LivenessSetup {
            plan: Arc::new(plan),
            ride_through,
        })
    }

    /// The bounds of the end writes of this worker: the held results budget
    /// of `ride_through`; the span of a held end, `min(RB, F)` with the
    /// regain bound of `ride_through`; the end-write statement bound
    /// `statement_bound` (`I`); and `min(I, F)` as the span of the one send
    /// of an end that is not held. Pure.
    fn end_write_bounds(
        &self,
        ride_through: &RideThrough,
        statement_bound: Duration,
    ) -> EndWriteBounds {
        let finalizing_stale_threshold =
            Duration::from_millis(self.app_config.recovery.finalizing_stale_threshold_ms);
        EndWriteBounds {
            held_results: ride_through.held_results(),
            held_span: HeldSpan::of_config(ride_through.regain_bound(), finalizing_stale_threshold),
            statement_bound,
            single_send_span: SingleSendSpan::of_config(
                statement_bound,
                finalizing_stale_threshold,
            ),
        }
    }

    /// What this worker can run: the task names it registers, the queues it
    /// claims ([`Worker::ordered_queues`]) and the row classes that `plan`
    /// serves. Pure.
    ///
    /// Errors: [`CapabilityTooLarge`] past the bound of the liveness take.
    fn capability(&self, plan: ClaimPlan) -> Result<WorkerCapability, CapabilityTooLarge> {
        WorkerCapability::new(
            self.registered.task_names().map(str::to_owned).collect(),
            self.ordered_queues(),
            plan.served_classes(),
        )
    }

    /// Take the worker's liveness lock and start its holder and watchdog
    /// ([`start_liveness_lock`]) on the session URL, with the resilience
    /// backoff after a failure that can clear, as the listener. A stop
    /// request during a backoff wait ends the start with `Ok(None)`. Each
    /// take records the lock release bound of `take`, the bound of the stop
    /// until the lock is free ([`StopBounds::lock_release`]), and its
    /// capability.
    ///
    /// Errors: [`WorkerError::LivenessLock`] for a refused plan or lock, or
    /// for a failure that can clear after the retry budget;
    /// [`WorkerError::Broker`] with [`BrokerError::ReleaseLineMigrationFailed`]
    /// (not retryable, returned at once) for a take that the line refused as
    /// not yet advanced while the advance to this build's line migrates and
    /// records a failed migration ([`liveness_start_error`]).
    async fn start_liveness_with_resilience(
        &self,
        held: &HeldWork,
        setup: &LivenessSetup,
        take: LivenessTake<'_>,
    ) -> Result<Option<StartedLivenessLock>, WorkerError> {
        let LivenessTake {
            lock_release_bound,
            capability,
        } = take;
        let plan = Arc::clone(&setup.plan);
        let rule = LivenessRule::of_config(&self.app_config.recovery, &setup.ride_through);
        let record = LivenessRecord {
            release_line: RELEASE_LINE,
            outage_tolerance: setup.ride_through.outage().outage(),
            lock_release_bound,
        };
        let mut backoff = RetryBackoff::from_config(&self.app_config.resilience);
        loop {
            let started = start_liveness_lock(
                Arc::clone(&plan),
                &self.worker_id,
                record,
                capability,
                rule,
                held.clone(),
                self.process_exit.clone(),
                self.cancel.clone(),
            )
            .await;
            let error = match started {
                Ok(started) => return Ok(Some(started)),
                Err(failed) => liveness_start_error(&self.broker, failed).await,
            };
            if !error.is_retryable() {
                tracing::error!(error = %error, "non-retryable liveness lock error: {error}");
                return Err(error);
            }
            if !backoff.can_retry() {
                tracing::error!(
                    error = %error,
                    attempts = backoff.attempts(),
                    "liveness lock retries exhausted: {error}",
                );
                return Err(error);
            }
            let delay = backoff.next_delay_seconds();
            tracing::warn!(
                error = %error,
                attempt = backoff.attempts(),
                delay_s = format!("{:.2}", delay),
                "taking the liveness lock failed: {error}; retrying",
            );
            tokio::select! {
                _ = self.cancel.cancelled() => return Ok(None),
                _ = tokio::time::sleep(Duration::from_secs_f64(delay)) => {}
            }
        }
    }

    /// Run [`Worker::try_connect_listener`] with exponential backoff on
    /// transient failures.
    async fn connect_listener_with_resilience(&self) -> Result<WorkerSubscriptions, WorkerError> {
        let mut backoff = RetryBackoff::from_config(&self.app_config.resilience);

        loop {
            match self.try_connect_listener().await {
                Ok(listener) => return Ok(listener),
                Err(e) => {
                    if !e.is_retryable() {
                        tracing::error!(error = %e, "non-retryable listener connection error: {e}");
                        return Err(e);
                    }
                    if !backoff.can_retry() {
                        tracing::error!(
                            error = %e,
                            attempts = backoff.attempts(),
                            "listener connection retries exhausted: {e}",
                        );
                        return Err(e);
                    }
                    let delay = backoff.next_delay_seconds();
                    tracing::warn!(
                        error = %e,
                        attempt = backoff.attempts(),
                        delay_s = format!("{:.2}", delay),
                        "listener connection failed: {e}; retrying",
                    );
                    tokio::select! {
                        _ = self.cancel.cancelled() => {
                            return Err(WorkerError::Config(
                                "shutdown requested during listener connection".to_owned(),
                            ));
                        }
                        _ = tokio::time::sleep(Duration::from_secs_f64(delay)) => {}
                    }
                }
            }
        }
    }

    /// Order queues by priority (if configured) or return as-is.
    ///
    /// See [`compute_ordered_queues`] for the policy.
    fn ordered_queues(&self) -> Vec<String> {
        compute_ordered_queues(
            &self.worker_config.queues,
            &self.worker_config.queue_priorities,
            &self.worker_config.queue_max_concurrency,
        )
    }

    /// Advisory lock keys this claim pass must hold for consistent cap accounting.
    ///
    /// See [`compute_claim_lock_keys`] for the policy. An empty result means
    /// `FOR UPDATE SKIP LOCKED` alone is sufficient and no lock is taken.
    fn claim_lock_keys(&self, ordered_queues: &[String]) -> Vec<i64> {
        compute_claim_lock_keys(
            self.app_config.cluster_wide_cap.claim_parameter(),
            ordered_queues,
            &self.worker_config.queue_max_concurrency,
        )
    }
}

/// Join the outcome writes that ended, so the set holds only the writes in
/// flight. A write that panicked is a defect: its panic is raised here.
fn reap_finished(writes: &mut JoinSet<()>) {
    while let Some(joined) = writes.try_join_next() {
        if let Err(error) = joined {
            if let Ok(panic) = error.try_into_panic() {
                std::panic::resume_unwind(panic);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::sql::{self, TestListener, TestPool, TestPoolOptions};
    use crate::worker::execution::{
        capacity_wake, persist_ok_result, persist_terminal_state, run_phase2, send_phase2_wake,
        FinalizeOutcome, FinalizeStage, Phase2Work,
    };
    use crate::worker::executor::slots::TaskOrigin;

    use crate::broker::PostgresBroker;
    use crate::core::config::recovery::RecoveryConfig;
    use crate::core::history::maintenance::coverage::StartupCoverageOutcome;
    use crate::core::task::fn_trait::{AsyncTaskFn, RawTaskResult, RegisteredTask, TaskMetadata};
    use crate::core::task::{CustomCode, OperationalCode, TaskError, TaskErrorCode, TaskResult};
    use chrono::Utc;
    use futures::FutureExt;
    use serial_test::serial;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use uuid::Uuid;

    /// Claim wakes with no queue subscription: the wake branch never fires.
    fn no_claim_wakes() -> ClaimWakes {
        ClaimWakes {
            subscriptions: Vec::new(),
        }
    }

    /// A board of one isolated slot whose child never reports ready: its
    /// child-ready wake fires only when a test notes one.
    fn quiet_board() -> PoolBoard {
        PoolBoard::new(crate::worker::executor::slots::ChildLayout {
            isolated: 1,
            shared_async: 0,
            shared_thread: 0,
        })
    }

    /// A worker on `broker` of one isolated child that boots, then exits at
    /// the next frame it reads.
    fn worker_of_one_idle_child(
        broker: Arc<PostgresBroker>,
        app_config: AppConfig,
        worker_config: WorkerConfig,
    ) -> Worker {
        worker_of_idle_children(broker, app_config, worker_config, 1)
    }

    /// A worker on `broker` of `count` isolated children, each of which
    /// boots, then exits at the next frame it reads.
    fn worker_of_idle_children(
        broker: Arc<PostgresBroker>,
        app_config: AppConfig,
        worker_config: WorkerConfig,
        count: u32,
    ) -> Worker {
        use crate::worker::executor::protocol::{
            ChildConnection, ChildLogLevel, ChildProgram, DatabaseUrl,
        };
        let database_url = DatabaseUrl::new(app_config.database.database_url.clone());
        Worker::of_child_specs(
            broker,
            crate::test_support::child_specs::no_child_specs(),
            app_config,
            worker_config,
            SelectedProfile {
                name: "default".to_owned(),
                profile: serde_json::from_value(serde_json::json!({
                    "isolated": {"kind": "isolated_children", "count": count}
                }))
                .expect("a valid test profile"),
            },
            ChildLaunch {
                command: crate::worker::executor::slots::scripted::idle_child_of_any_kind(),
                preload: crate::worker::children::PreloadProgram::NoPreloadProgram,
                program: ChildProgram::Host,
                log_level: ChildLogLevel::Info,
                database_url,
                connection: ChildConnection::default(),
            },
            RegisteredClasses::default(),
        )
        .expect("a valid test worker")
    }

    #[test]
    fn a_claim_wake_follows_the_listener_event() {
        assert_eq!(
            ClaimWake::from_listener(WakeEvent::Notified),
            ClaimWake::DatabaseNotification
        );
        assert_eq!(
            ClaimWake::from_listener(WakeEvent::Gap),
            ClaimWake::ListenerGap
        );
        assert_eq!(
            ClaimWake::from_listener(WakeEvent::Stopped),
            ClaimWake::ListenerClosed
        );
    }

    /// `task_queue_` is 11 bytes, so a queue name of 52 bytes fits the
    /// 63-byte channel limit and 53 bytes does not.
    #[test]
    fn a_queue_whose_channel_does_not_fit_is_a_config_error() {
        assert!(queue_channel(&"q".repeat(52)).is_ok());
        let refused = queue_channel(&"q".repeat(53)).expect_err("the channel is too long");
        assert!(matches!(refused, WorkerError::Config(_)));
        assert!(!refused.is_retryable());
    }

    /// A broker with no listener cannot carry claim wakes or pings: the
    /// worker refuses to start, not retryable, before any database call.
    #[tokio::test]
    async fn a_worker_on_a_broker_without_a_listener_refuses_to_start() {
        let pool = TestPoolOptions::new().connect_lazy("postgresql://horsies@127.0.0.1:1/horsies");
        let worker = worker_of_one_idle_child(
            Arc::new(PostgresBroker::from_test_url(
                pool.url(),
                crate::ClientFamily::Rust,
            )),
            AppConfig::from_database_url(
                "postgresql://horsies@127.0.0.1:1/horsies",
                crate::OutageTolerance::none(),
                crate::test_support::TEST_KEY_HORIZON,
            ),
            WorkerConfig::default(),
        );

        let Err(refused) = worker.try_connect_listener().await else {
            panic!("a broker without a listener cannot serve a worker");
        };

        assert!(
            matches!(
                refused,
                WorkerError::SessionCheck(crate::broker::SessionCheckFailure::Subscribe(
                    crate::broker::ListenError::NoSessionUrl
                ))
            ),
            "{refused}"
        );
        assert!(!refused.is_retryable());
    }

    /// The boot check passes on a direct URL, and the claim wakes, the ping
    /// replies and the cancel notices travel over the broker's one
    /// listener.
    #[tokio::test]
    async fn a_booted_worker_wakes_on_its_queue_and_answers_pings() {
        let broker = Arc::new(PostgresBroker::from_test_url_and_session_url(
            test_pool().await.url(),
            &crate::test_support::migrated_database_url().await,
            crate::ClientFamily::Rust,
        ));
        let worker = worker_of_one_idle_child(
            Arc::clone(&broker),
            AppConfig::from_database_url(
                "postgresql://horsies@127.0.0.1:1/horsies",
                crate::OutageTolerance::none(),
                crate::test_support::TEST_KEY_HORIZON,
            ),
            WorkerConfig {
                queues: vec!["listener_boot_q".to_owned()],
                ..WorkerConfig::default()
            },
        );
        let WorkerSubscriptions {
            claim_wakes,
            pings,
            cancel_notices,
        } = worker
            .try_connect_listener()
            .await
            .expect("the session check passes and the subscriptions start");

        sql::query("SELECT pg_notify('horsies_task_cancel', 'listener-boot-notice')")
            .execute(&test_pool().await)
            .await
            .expect("notify a cancel");
        let notice = tokio::time::timeout(Duration::from_secs(5), cancel_notices.recv())
            .await
            .expect("the cancel notice reaches its subscription");
        assert_eq!(
            notice,
            PayloadEvent::Payload("listener-boot-notice".to_owned())
        );

        sql::query("SELECT pg_notify('task_queue_listener_boot_q', 'wake')")
            .execute(&test_pool().await)
            .await
            .expect("notify the queue");
        let wake = tokio::time::timeout(
            Duration::from_secs(5),
            wait_for_claim_wake(
                &worker.cancel,
                &worker.capacity_released,
                &quiet_board(),
                &claim_wakes,
                Duration::from_secs(60),
            ),
        )
        .await
        .expect("the queue notification wakes the claim loop");
        assert_eq!(wake, ClaimWake::DatabaseNotification);

        let responder = spawn_ping_responder(
            pings,
            PingResponder {
                broker: Arc::clone(&broker),
                worker_id: worker.worker_id().to_owned(),
                hostname: "listener-boot-host".to_owned(),
                pid: 1,
            },
            worker.cancel.clone(),
        );
        let pongs = broker
            .ping_workers(Some(worker.worker_id()), Duration::from_secs(5), None)
            .await
            .expect("the ping runs");
        assert_eq!(pongs.len(), 1, "{pongs:?}");
        assert_eq!(pongs[0].worker_id, worker.worker_id());

        worker.cancel.cancel();
        responder
            .await
            .expect("the ping responder ends at the stop request");
    }

    /// The end of an outcome write wakes the claim loop before its poll
    /// deadline (Python `_capacity_released`, set by each finalizer).
    #[tokio::test]
    async fn released_capacity_wakes_claim_wait_before_poll_deadline() {
        let released = Arc::new(Notify::new());
        let cancel = CancellationToken::new();
        let claim_wakes = no_claim_wakes();
        let board = quiet_board();
        let wait = wait_for_claim_wake(
            &cancel,
            &released,
            &board,
            &claim_wakes,
            Duration::from_secs(60),
        );
        tokio::pin!(wait);
        assert!(wait.as_mut().now_or_never().is_none());
        released.notify_one();
        let wake = tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .expect("local capacity must wake the claim loop before polling");
        assert_eq!(wake, ClaimWake::CapacityReleased);
    }

    /// Python `test_worker_helpers.py::TestCapacityReleaseWake::test_finalizer_end_sets_the_wake`:
    /// the write of the end of a dispatched run wakes the claim loop when it
    /// ends, and not before. The write is the one step of every end of a run
    /// (a success, a failure, a run that reached no child), so each of them
    /// frees its slot or seat for the next pass.
    #[tokio::test]
    async fn the_end_of_an_outcome_write_wakes_the_claim_wait() {
        let released = Arc::new(Notify::new());
        let cancel = CancellationToken::new();
        let claim_wakes = no_claim_wakes();
        let board = quiet_board();
        let (end_the_write, write_ended) = tokio::sync::oneshot::channel::<()>();
        let write = tokio::spawn(settle_then_release(
            async move {
                let _ended = write_ended.await;
            },
            StartCount::Unchecked,
            Arc::clone(&released),
        ));
        let wait = wait_for_claim_wake(
            &cancel,
            &released,
            &board,
            &claim_wakes,
            Duration::from_secs(60),
        );
        tokio::pin!(wait);
        tokio::task::yield_now().await;
        assert!(
            wait.as_mut().now_or_never().is_none(),
            "no wake while the write runs"
        );

        end_the_write.send(()).expect("the write waits for its end");
        let wake = tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .expect("the end of the write must wake the claim loop before polling");

        assert_eq!(wake, ClaimWake::CapacityReleased);
        write.await.expect("the write task ends");
    }

    /// A write that ends during a claim pass leaves the wake set, so the
    /// next wait returns at once (Python: the loop clears the event before
    /// each pass).
    #[tokio::test]
    async fn released_capacity_is_retained_before_claim_wait_starts() {
        let released = Arc::new(Notify::new());
        released.notify_one();
        let cancel = CancellationToken::new();
        let claim_wakes = no_claim_wakes();
        let board = quiet_board();
        let wake = tokio::time::timeout(
            Duration::from_secs(1),
            wait_for_claim_wake(
                &cancel,
                &released,
                &board,
                &claim_wakes,
                Duration::from_secs(60),
            ),
        )
        .await
        .expect("release before waiting must not lose the wake");
        assert_eq!(wake, ClaimWake::CapacityReleased);
        assert!(
            wait_for_claim_wake(
                &cancel,
                &released,
                &board,
                &claim_wakes,
                Duration::from_secs(60),
            )
            .now_or_never()
            .is_none(),
            "an idle worker must not keep waking"
        );
    }

    /// #1148: a child ready after a boot wakes the claim loop before its
    /// poll deadline, once. Ready children noted while the loop ran a pass
    /// wake the next wait once, not once each.
    #[tokio::test]
    async fn a_child_ready_after_a_boot_wakes_the_claim_wait_once() {
        let released = Notify::new();
        let cancel = CancellationToken::new();
        let claim_wakes = no_claim_wakes();
        let board = quiet_board();
        let wait = wait_for_claim_wake(
            &cancel,
            &released,
            &board,
            &claim_wakes,
            Duration::from_secs(60),
        );
        tokio::pin!(wait);
        assert!(wait.as_mut().now_or_never().is_none());
        board.note_child_ready();
        let wake = tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .expect("a ready child must wake the claim loop before polling");
        assert_eq!(wake, ClaimWake::ChildReady);

        board.note_child_ready();
        board.note_child_ready();
        let wake = tokio::time::timeout(
            Duration::from_secs(1),
            wait_for_claim_wake(
                &cancel,
                &released,
                &board,
                &claim_wakes,
                Duration::from_secs(60),
            ),
        )
        .await
        .expect("a ready child noted before the wait must not lose the wake");
        assert_eq!(wake, ClaimWake::ChildReady);
        assert!(
            wait_for_claim_wake(
                &cancel,
                &released,
                &board,
                &claim_wakes,
                Duration::from_secs(60),
            )
            .now_or_never()
            .is_none(),
            "two ready children noted during one pass wake one wait"
        );
    }

    async fn test_pool() -> TestPool {
        let pool = crate::test_support::migrated_pool().await;
        let core = crate::broker::pools::core_pool_for_test_url(pool.url());
        let coverage =
            crate::core::history::maintenance::coverage::ensure_startup_coverage_in_pool(
                &core,
                crate::broker::core_rows::StatementLog::Off,
                2,
                2,
                &[],
            )
            .await
            .expect("startup coverage");
        core.close();
        assert!(matches!(coverage, StartupCoverageOutcome::Ready(_)));
        pool
    }

    async fn clean(pool: &TestPool) {
        sql::query(
            "TRUNCATE horsies_task_attempts, horsies_graph_nodes, horsies_runs, \
             horsies_tasks, horsies_heartbeats, horsies_worker_states, horsies_schedule_state CASCADE",
        )
        .execute(pool)
        .await
        .unwrap();
    }

    async fn test_broker() -> Arc<PostgresBroker> {
        Arc::new(PostgresBroker::from_test_url(
            test_pool().await.url(),
            crate::ClientFamily::Rust,
        ))
    }

    /// A broker on a loopback port where no server listens: every statement
    /// of its core pools fails at the checkout with a refused connection,
    /// which is retryable. The phase-1 writes run on the core pools, and
    /// `PostgresBroker::close` leaves those pools to reopen at the next
    /// statement.
    fn unreachable_broker() -> PostgresBroker {
        let pool = TestPoolOptions::new().connect_lazy("postgresql://horsies@127.0.0.1:1/horsies");
        PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust)
    }

    /// The claim generation of every row that `insert_claimed_task` and
    /// `insert_running_task` seed and of every claimed task that
    /// `claimed_task` builds, so a test's dispatch fences on the generation
    /// its row carries.
    fn test_claim_generation() -> chrono::DateTime<Utc> {
        static GENERATION: std::sync::OnceLock<chrono::DateTime<Utc>> = std::sync::OnceLock::new();
        *GENERATION.get_or_init(Utc::now)
    }

    async fn insert_claimed_task(
        pool: &TestPool,
        task_id: &Uuid,
        queue_name: &str,
        retry_count: i32,
        max_retries: i32,
        task_options: Option<&str>,
    ) {
        sql::query(
            "INSERT INTO horsies_tasks (
                    id, task_name, queue_name, priority, input, task_options, execution,
                    retention_class_key, sent_at, created_at,
                    command_fingerprint_version, command_fingerprint, idempotency_key_digest,
                    status, enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at,
                    started_at, finalizing_at, finalizing_by_worker_id,
                    worker_pid, worker_hostname, worker_process_name,
                    retry_count, max_retries, next_retry_at, good_until, task_origin,
                    updated_at, retain_rerun_input, rerun_of_task_id, rerun_root_task_id
                ) VALUES (
                    $1, 'finalize_test', $2, 100, 'null', $5, 'ISOLATED',
                    'standard_30d', NOW(), NOW(),
                    1, decode(repeat('00', 32), 'hex'), NULL,
                    'CLAIMED', NOW(), $6, 'worker-1', NOW() + interval '1 minute',
                    NULL, NULL, NULL,
                    NULL, NULL, NULL,
                    $3, $4, NULL, NULL, 'PLAIN',
                    NOW(), FALSE, NULL, NULL
                )",
        )
        .bind(*task_id)
        .bind(queue_name)
        .bind(retry_count)
        .bind(max_retries)
        .bind(task_options)
        .bind(test_claim_generation())
        .execute(pool)
        .await
        .unwrap();
    }

    async fn insert_running_task(
        pool: &TestPool,
        task_id: &Uuid,
        queue_name: &str,
        retry_count: i32,
        max_retries: i32,
        task_options: Option<&str>,
    ) {
        sql::query(
            "INSERT INTO horsies_tasks (
                    id, task_name, queue_name, priority, input, task_options, execution,
                    retention_class_key, sent_at, created_at,
                    command_fingerprint_version, command_fingerprint, idempotency_key_digest,
                    status, enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at,
                    started_at, finalizing_at, finalizing_by_worker_id,
                    worker_pid, worker_hostname, worker_process_name,
                    retry_count, max_retries, next_retry_at, good_until, task_origin,
                    updated_at, retain_rerun_input, rerun_of_task_id, rerun_root_task_id
                ) VALUES (
                    $1, 'finalize_test', $2, 100, 'null', $5, 'ISOLATED',
                    'standard_30d', NOW(), NOW(),
                    1, decode(repeat('00', 32), 'hex'), NULL,
                    'RUNNING', NOW(), $6, NULL, NULL,
                    NOW(), NULL, NULL,
                    NULL, NULL, NULL,
                    $3, $4, NULL, NULL, 'PLAIN',
                    NOW(), FALSE, NULL, NULL
                )",
        )
        .bind(*task_id)
        .bind(queue_name)
        .bind(retry_count)
        .bind(max_retries)
        .bind(task_options)
        .bind(test_claim_generation())
        .execute(pool)
        .await
        .unwrap();
    }

    /// The claimed task of a plain task seeded by `insert_claimed_task` /
    /// `insert_running_task`, as the claim returns it: the claim generation
    /// of the seed, and the retry facts that the seed stored.
    fn claimed_task(
        task_id: &Uuid,
        queue_name: &str,
        task_options: Option<&str>,
        retry: RetryFacts,
    ) -> ClaimedTask {
        ClaimedTask {
            task_id: *task_id,
            task_name: "finalize_test".to_owned(),
            queue_name: queue_name.to_owned(),
            claimed_at: test_claim_generation(),
            execution: crate::core::task::Execution::SharedAsync,
            task_origin: TaskOrigin::Plain,
            retry,
            options: crate::worker::retry::read_stored_options(task_options),
            trace: crate::events::RunTrace::NoCarrier,
            trace_id: crate::telemetry::trace_carrier::StoredTraceId::NoTraceId,
        }
    }

    async fn link_task_to_workflow(
        pool: &TestPool,
        task_id: &Uuid,
        output_task_index: Option<i32>,
    ) -> Uuid {
        let workflow_id = Uuid::new_v4();
        let workflow_task_id = Uuid::new_v4();

        sql::query(
            "INSERT INTO horsies_runs (
                id, name, status, on_error, output_node_index,
                definition_key, depth, root_run_id,
                sent_at, created_at, started_at, updated_at, form, build_stage
            ) VALUES (
                $1, 'finalize_wf', 'ACTIVE', 'fail', $2,
                'test.finalize.v1', 0, $1,
                NOW(), NOW(), NOW(), NOW(), 'GRAPH', 'BUILT'
            )",
        )
        .bind(workflow_id)
        .bind(output_task_index)
        .execute(pool)
        .await
        .unwrap();

        sql::query(
            "INSERT INTO horsies_graph_nodes (
                downstream_child_graph, id, run_id, node_index, node_id, task_name, input, queue_name, priority,
                dependencies, allow_failed_dependencies, join_type, status, node_kind, task_id,
                created_at, max_retries, execution, retention_class_key
            ) VALUES (
                'NONE', $1, $2, 0, 'node_0', 'finalize_test', 'null', 'default', 100, '{}', 'NONE',
                'all', 'ENQUEUED', 'TASK', $3, NOW(), 0, 'ISOLATED', 'standard_30d'
            )",
        )
        .bind(workflow_task_id)
        .bind(workflow_id)
        .bind(*task_id)
        .execute(pool)
        .await
        .unwrap();

        // A task linked into a workflow is a workflow task; mirror production
        // (workflow inserts set task_origin = 'GRAPH_NODE') so phase-2 routing,
        // which now reads the carried column, advances the workflow.
        sql::query(
            "UPDATE horsies_tasks
             SET task_origin = 'GRAPH_NODE',
                 command_fingerprint = NULL,
                 command_fingerprint_version = NULL
             WHERE id = $1",
        )
        .bind(*task_id)
        .execute(pool)
        .await
        .unwrap();

        workflow_id
    }

    /// The status, result and error code of a task. A live row holds no
    /// result and no error code (baseline `horsies_tasks`,
    /// `0001_tables.sql:59-139`): they are on the history row that the move
    /// writes. The move deletes the live row in the same statement, so a task
    /// is in exactly one of the two tables; two rows or none fail the test.
    async fn fetch_task_state(
        pool: &TestPool,
        task_id: &Uuid,
    ) -> (String, Option<String>, Option<String>) {
        let states: Vec<(String, Option<String>, Option<String>)> = sql::query_as(
            "SELECT status, NULL::text AS result, NULL::text AS error_code
             FROM horsies_tasks WHERE id = $1
             UNION ALL
             SELECT status, convert_from(result_payload, 'UTF8') AS result, error_code
             FROM horsies_task_history WHERE task_id = $1",
        )
        .bind(*task_id)
        .fetch_all(pool)
        .await
        .unwrap();
        match <[_; 1]>::try_from(states) {
            Ok([state]) => state,
            Err(states) => panic!(
                "task {task_id} must be in exactly one of horsies_tasks and \
                 horsies_task_history: {states:?}"
            ),
        }
    }

    async fn fetch_attempt_state(
        broker: &PostgresBroker,
        task_id: &Uuid,
    ) -> (String, bool, Option<String>) {
        let attempts = broker.get_task_attempts(*task_id).await.unwrap();
        let attempt = attempts.last().expect("first attempt");
        (
            attempt.outcome.clone(),
            attempt.will_retry,
            attempt.error_code.clone(),
        )
    }

    async fn fetch_workflow_state(pool: &TestPool, workflow_id: &Uuid) -> (String, Option<String>) {
        sql::query_as("SELECT status, result FROM horsies_runs WHERE id = $1")
            .bind(*workflow_id)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    async fn fetch_workflow_task_status(
        pool: &TestPool,
        workflow_id: &Uuid,
        task_id: &Uuid,
    ) -> String {
        sql::query_scalar(
            "SELECT status FROM horsies_graph_nodes WHERE run_id = $1 AND task_id = $2",
        )
        .bind(*workflow_id)
        .bind(*task_id)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    async fn fetch_only_workflow_task_state(
        pool: &TestPool,
        workflow_id: &Uuid,
    ) -> (String, Option<Uuid>) {
        sql::query_as(
            "SELECT status, task_id
             FROM horsies_graph_nodes
             WHERE run_id = $1
             LIMIT 1",
        )
        .bind(*workflow_id)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    async fn fetch_attempt_count(pool: &TestPool, task_id: &Uuid) -> i64 {
        sql::query_scalar("SELECT COUNT(*) FROM horsies_task_attempts WHERE task_id = $1")
            .bind(*task_id)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    #[test]
    fn worker_sync_api_compiles() {
        let _: fn(&Worker) = |w| w.request_stop();
        let _: fn(&Worker) -> CancellationToken = |w| w.cancel_token();
        let _: fn(&Worker) -> &str = |w| w.worker_id();
    }

    /// Python `clients/python/horsies/core/cli.py:886` and `:955`: the memory fit of the
    /// profile is logged before the database start, the connection fit after
    /// it and before the banner and the claim loop; neither returns an error.
    #[test]
    fn the_profile_fit_is_logged_at_boot_before_any_claim() {
        let source = include_str!("worker.rs");
        let run = &source[source
            .find("pub async fn run(&self)")
            .expect("Worker::run source")..];
        let memory = run
            .find("log_memory_fit_at_boot(&self.profile)")
            .expect("memory fit at boot");
        let children = run
            .find("self.start_pools().await")
            .expect("children start");
        let start = run
            .find("self.start_database_with_resilience().await")
            .expect("database start with retry");
        let connections = run
            .find(
                "log_connection_fit_at_boot(&self.profile, &self.app_config.database, &self.broker)",
            )
            .expect("connection fit at boot");
        let banner = run.find("print_banner(").expect("startup banner");
        let claims = run.find("claim_for_dispatch(").expect("claim loop");
        assert!(memory < children);
        // Python `start`: the children start before any database work, so a
        // bad app or hook fails at once.
        assert!(children < start);
        assert!(memory < start);
        assert!(start < connections);
        assert!(connections < banner);
        assert!(connections < claims);
    }

    // -- the worker on the executor --

    /// A worker of one isolated child on a broker whose pool reaches no
    /// server: any database work fails, so a test sees whether some ran.
    fn worker_of_one_child(command: crate::worker::executor::supervisor::ChildCommand) -> Worker {
        worker_of_profile(
            serde_json::json!({
                "isolated": {"kind": "isolated_children", "count": 1}
            }),
            command,
        )
    }

    /// A worker of the profile `profile` whose children run `command`, on a
    /// broker that reaches no server.
    fn worker_of_profile(
        profile: serde_json::Value,
        command: crate::worker::executor::supervisor::ChildCommand,
    ) -> Worker {
        use crate::worker::executor::protocol::{
            ChildConnection, ChildLogLevel, ChildProgram, DatabaseUrl,
        };
        let url = "postgresql://horsies@127.0.0.1:1/horsies";
        let pool = TestPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(1))
            .connect_lazy(url);
        Worker::of_child_specs(
            Arc::new(PostgresBroker::from_test_url(
                pool.url(),
                crate::ClientFamily::Rust,
            )),
            crate::test_support::child_specs::no_child_specs(),
            AppConfig::from_database_url(
                url,
                crate::OutageTolerance::none(),
                crate::test_support::TEST_KEY_HORIZON,
            ),
            WorkerConfig::default(),
            SelectedProfile {
                name: "default".to_owned(),
                profile: serde_json::from_value(profile).expect("a valid test profile"),
            },
            ChildLaunch {
                command,
                preload: crate::worker::children::PreloadProgram::NoPreloadProgram,
                program: ChildProgram::Host,
                log_level: ChildLogLevel::Info,
                database_url: DatabaseUrl::new("postgresql://u@h/db".to_owned()),
                connection: ChildConnection::default(),
            },
            RegisteredClasses::default(),
        )
        .expect("a valid test worker")
    }

    #[tokio::test]
    async fn a_worker_with_no_child_is_refused() {
        use crate::worker::executor::protocol::{
            ChildConnection, ChildLogLevel, ChildProgram, DatabaseUrl,
        };
        let url = "postgresql://horsies@127.0.0.1:1/horsies";
        let pool = TestPoolOptions::new().connect_lazy(url);
        let refused = Worker::of_child_specs(
            Arc::new(PostgresBroker::from_test_url(
                pool.url(),
                crate::ClientFamily::Rust,
            )),
            crate::test_support::child_specs::no_child_specs(),
            AppConfig::from_database_url(
                url,
                crate::OutageTolerance::none(),
                crate::test_support::TEST_KEY_HORIZON,
            ),
            WorkerConfig::default(),
            SelectedProfile {
                name: "empty".to_owned(),
                profile: crate::core::config::worker_profile::WorkerProfile::default(),
            },
            ChildLaunch {
                command: crate::worker::executor::slots::scripted::idle_child_of_any_kind(),
                preload: crate::worker::children::PreloadProgram::NoPreloadProgram,
                program: ChildProgram::Host,
                log_level: ChildLogLevel::Info,
                database_url: DatabaseUrl::new("postgresql://u@h/db".to_owned()),
                connection: ChildConnection::default(),
            },
            RegisteredClasses::default(),
        );
        match refused {
            Err(WorkerError::Config(message)) => {
                assert!(
                    message.contains("the profile starts no children"),
                    "{message}"
                );
            }
            Err(other) => panic!("another error: {other}"),
            Ok(_) => panic!("a worker with no child must be refused"),
        }
    }

    /// A profile name that breaks the profile name rule is refused before
    /// any work: each snapshot stores the name, and the table refuses it. A
    /// plan built by hand can carry such a name; the profile selection never
    /// gives one.
    #[tokio::test]
    async fn a_worker_whose_profile_name_breaks_the_rule_is_refused() {
        use crate::worker::executor::protocol::{
            ChildConnection, ChildLogLevel, ChildProgram, DatabaseUrl,
        };
        let url = "postgresql://horsies@127.0.0.1:1/horsies";
        let pool = TestPoolOptions::new().connect_lazy(url);
        for name in ["", "-flag", "has space"] {
            let refused = Worker::of_child_specs(
                Arc::new(PostgresBroker::from_test_url(
                    pool.url(),
                    crate::ClientFamily::Rust,
                )),
                crate::test_support::child_specs::no_child_specs(),
                AppConfig::from_database_url(
                    url,
                    crate::OutageTolerance::none(),
                    crate::test_support::TEST_KEY_HORIZON,
                ),
                WorkerConfig::default(),
                SelectedProfile {
                    name: name.to_owned(),
                    profile: serde_json::from_value(serde_json::json!({
                        "isolated": {"kind": "isolated_children", "count": 1}
                    }))
                    .expect("a valid test profile"),
                },
                ChildLaunch {
                    command: crate::worker::executor::slots::scripted::idle_child_of_any_kind(),
                    preload: crate::worker::children::PreloadProgram::NoPreloadProgram,
                    program: ChildProgram::Host,
                    log_level: ChildLogLevel::Info,
                    database_url: DatabaseUrl::new("postgresql://u@h/db".to_owned()),
                    connection: ChildConnection::default(),
                },
                RegisteredClasses::default(),
            );
            match refused {
                Err(WorkerError::Config(message)) => {
                    assert!(
                        message.contains("the profile name is not valid"),
                        "{name:?}: {message}"
                    );
                }
                Err(other) => panic!("{name:?}: another error: {other}"),
                Ok(_) => panic!("{name:?}: a worker with this name must be refused"),
            }
        }
    }

    /// Python `test_worker_helpers.py::TestSlotPoolSetup::test_hook_failure_raises_the_hook_error`:
    /// a start hook that fails in the first child ends the start with the
    /// hook error, which no retry takes.
    #[tokio::test]
    async fn a_failed_start_hook_ends_the_start_with_the_hook_error() {
        let worker = worker_of_one_child(
            crate::worker::executor::slots::scripted::hook_failing_child_of_any_kind(),
        );
        let started = tokio::time::timeout(Duration::from_secs(60), worker.start_pools())
            .await
            .expect("the start ends within the bound");
        match started {
            Err(error @ WorkerError::ChildHookFailed) => {
                assert!(!error.is_retryable());
                assert_eq!(error.to_string(), CHILD_HOOK_FAILURE_MESSAGE);
            }
            Err(other) => panic!("another error: {other}"),
            Ok(_) => panic!("a failed start hook must fail the start"),
        }
    }

    /// A worker with a handler child starts it once the first generation of
    /// its task children is in; the child boots by itself and is up, and
    /// the stop of the start stops it with the pools.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_worker_with_a_handler_child_starts_it_with_the_pools() {
        use crate::events::EventTypeName;
        use crate::telemetry::worker::{DeclaredCodesByTask, SentEventTypes, EVENT_QUEUE_CAPACITY};
        use crate::worker::executor::handler_child::HandlerChildState;

        let registry = crate::test_support::telemetry::worker_registry();
        // No type is sent: the idle scripted child takes no events frame.
        let (on, queue) = TelemetryOn::with_event_queue(
            Arc::clone(&registry),
            DeclaredCodesByTask::none(),
            EVENT_QUEUE_CAPACITY,
            SentEventTypes::of(std::iter::empty::<EventTypeName>()),
        )
        .expect("the telemetry of a worker registry");
        let metrics = HandlerChildMetrics::of(&registry).expect("the handles of a worker registry");
        let worker =
            worker_of_one_child(crate::worker::executor::slots::scripted::idle_child_of_any_kind())
                .with_handler_child(Arc::new(on), queue, metrics);

        let started = tokio::time::timeout(Duration::from_secs(60), worker.start_pools())
            .await
            .expect("the start ends within the bound");
        let running = match started {
            Ok(Some(running)) => running,
            Ok(None) => panic!("the start ended with no stop request"),
            Err(error) => panic!("the start failed: {error}"),
        };
        let view = running.handler.view();
        tokio::time::timeout(Duration::from_secs(30), async {
            while !matches!(view.state(), HandlerChildState::Up { .. }) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the handler child is up");

        tokio::time::timeout(Duration::from_secs(60), running.stop_after_failed_start())
            .await
            .expect("the stop ends within the bound");
    }

    /// A worker with no handler child starts none: its view is off.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_worker_with_no_handler_child_starts_none() {
        use crate::worker::executor::handler_child::HandlerChildState;

        let worker =
            worker_of_one_child(crate::worker::executor::slots::scripted::idle_child_of_any_kind());

        let started = tokio::time::timeout(Duration::from_secs(60), worker.start_pools())
            .await
            .expect("the start ends within the bound");
        let running = match started {
            Ok(Some(running)) => running,
            Ok(None) => panic!("the start ended with no stop request"),
            Err(error) => panic!("the start failed: {error}"),
        };

        assert!(matches!(running.handler, RunningHandlerChild::NotRun));
        assert_eq!(running.handler.view().state(), HandlerChildState::Off);
        running.stop_after_failed_start().await;
    }

    /// Python `test_worker_helpers.py::TestSlotPoolSetup::test_start_failure_raises_and_keeps_the_pool_for_cleanup`:
    /// a pool that cannot start its first child ends the start with the
    /// pool failure. The core start stops the pools and the spawner thread
    /// itself before it returns the error
    /// (`RunningChildren::stop_after_failed_start`), so nothing is left for
    /// the caller to clean; the start returning within its bound shows the
    /// stop ended.
    #[tokio::test]
    async fn a_child_that_cannot_start_ends_the_start_with_the_pool_failure() {
        use crate::worker::executor::supervisor::{BootFailureCause, ChildCommand};

        let worker = worker_of_one_child(ChildCommand {
            program: "/nonexistent/horsies-child".into(),
            args: Vec::new(),
        });
        let started = tokio::time::timeout(Duration::from_secs(60), worker.start_pools())
            .await
            .expect("the start ends within the bound");
        match started {
            Err(WorkerError::ChildrenStartFailed(ChildrenStartFailed::Pool(
                PoolFailure::BootAttemptsExhausted { last, .. },
            ))) => assert_eq!(last.cause, BootFailureCause::SpawnFailed),
            Err(other) => panic!("another error: {other}"),
            Ok(_) => panic!("a child that cannot start must fail the start"),
        }
    }

    /// The longest that the test waits for the child to write its pid file.
    const PID_FILE_WAIT: Duration = Duration::from_secs(30);

    /// Python `test_worker_helpers.py::TestStopDuringStart::test_a_start_that_ends_stopped_still_stops_the_children`:
    /// a stop while the first child boots ends the start with no error, and
    /// the child is stopped and reaped before the start returns. The child
    /// writes its pid and never answers ready, so the start is still waiting
    /// when the stop comes.
    #[tokio::test]
    async fn a_start_that_ends_stopped_still_stops_its_children() {
        use crate::worker::executor::supervisor::ChildCommand;

        let dir =
            std::env::temp_dir().join(format!("horsies-stopped-start-{}", Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).expect("create the test folder");
        let pid_file = dir.join("child.pid");
        let worker = worker_of_one_child(ChildCommand {
            program: "/bin/sh".into(),
            args: vec![
                "-c".into(),
                // The pid goes to a temporary file in the same folder and is
                // renamed: a rename is atomic, so a reader sees no pid file
                // or a whole pid, never an empty file.
                format!(
                    "echo $$ > '{pid}.tmp' && mv '{pid}.tmp' '{pid}'; exec sleep 60",
                    pid = pid_file.display()
                )
                .into(),
            ],
        });
        let stop_after_spawn = async {
            let deadline = tokio::time::Instant::now() + PID_FILE_WAIT;
            while !pid_file.exists() && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            worker.request_stop();
        };

        let (started, ()) = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(worker.start_pools(), stop_after_spawn)
        })
        .await
        .expect("the start ends within the bound");

        match started {
            Ok(None) => {}
            Ok(Some(_)) => panic!("the start ended before the stop"),
            Err(error) => panic!("a stop during the start is no failure: {error}"),
        }
        let pid_text = match std::fs::read_to_string(&pid_file) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                panic!("the child never wrote its pid within {PID_FILE_WAIT:?}")
            }
            Err(error) => panic!("read the pid file: {error}"),
        };
        let pid: i32 = pid_text.trim().parse().expect("the pid file holds a pid");
        // SAFETY: signal 0 sends nothing; it only checks that the process
        // exists.
        let exists = unsafe { libc::kill(pid, 0) } == 0;
        assert!(!exists, "the child {pid} still runs after the start ended");
        std::fs::remove_dir_all(&dir).expect("remove the test folder");
    }

    /// Python `test_worker_helpers.py::TestSlotPoolSetup::test_a_stop_during_the_start_is_no_failure`
    /// and `::test_a_stop_during_the_start_opens_no_database_work`: a stop
    /// before the children are ready ends the run with no error, before any
    /// database work (the broker reaches no server, so a database step would
    /// fail).
    #[tokio::test]
    async fn a_stop_during_the_start_is_no_failure_and_opens_no_database_work() {
        let worker =
            worker_of_one_child(crate::worker::executor::slots::scripted::idle_child_of_any_kind());
        worker.request_stop();
        let ended = tokio::time::timeout(Duration::from_secs(60), worker.run())
            .await
            .expect("the run ends within the bound");
        assert!(ended.is_ok(), "{ended:?}");
    }

    /// Python `test_worker_helpers.py::TestSlotFailureLoop`: a failed start
    /// hook in a replacement child stops the worker gracefully; a pool that
    /// cannot start a child stops it with an error.
    #[tokio::test]
    async fn a_pool_failure_stops_the_worker_and_names_how() {
        use crate::worker::executor::slots::ChildLayout;
        use crate::worker::executor::supervisor::{BootFailure, BootFailureCause};

        let failures = [
            (PoolFailure::ChildHookFailed, ChildrenStop::HookFailed),
            (
                PoolFailure::BootAttemptsExhausted {
                    attempts: 3,
                    last: BootFailure::new(BootFailureCause::SpawnFailed, "no such program"),
                },
                ChildrenStop::PoolFailed(PoolFailure::BootAttemptsExhausted {
                    attempts: 3,
                    last: BootFailure::new(BootFailureCause::SpawnFailed, "no such program"),
                }),
            ),
        ];
        for (failure, expected) in failures {
            let board = Arc::new(PoolBoard::new(ChildLayout {
                isolated: 1,
                shared_async: 0,
                shared_thread: 0,
            }));
            let stops = ChildrenStopCell::default();
            let cancel = CancellationToken::new();
            let watch = tokio::spawn(watch_pool_failure(
                Arc::clone(&board),
                stops.clone(),
                cancel.clone(),
            ));
            board.fail(failure);
            tokio::time::timeout(Duration::from_secs(5), watch)
                .await
                .expect("the watch ends at the failure")
                .expect("the watch joins");
            assert!(cancel.is_cancelled());
            assert_eq!(stops.take(), Some(expected));
        }
    }

    /// Python `test_worker_helpers.py::TestSlotFailureLoop::test_a_task_loop_failure_at_boot_names_its_cause`:
    /// replacement children that cannot create their task loop stop the
    /// worker with an error that names the cause and its detail.
    #[tokio::test]
    async fn a_task_loop_failure_at_boot_names_its_cause() {
        use crate::worker::executor::slots::ChildLayout;
        use crate::worker::executor::supervisor::{BootFailure, BootFailureCause};

        let board = Arc::new(PoolBoard::new(ChildLayout {
            isolated: 1,
            shared_async: 0,
            shared_thread: 0,
        }));
        let stops = ChildrenStopCell::default();
        let cancel = CancellationToken::new();
        let watch = tokio::spawn(watch_pool_failure(
            Arc::clone(&board),
            stops.clone(),
            cancel.clone(),
        ));
        board.fail(PoolFailure::BootAttemptsExhausted {
            attempts: 3,
            last: BootFailure::new(
                BootFailureCause::TaskLoopCreateFailed,
                "OSError: [Errno 24] Too many open files",
            ),
        });
        tokio::time::timeout(Duration::from_secs(5), watch)
            .await
            .expect("the watch ends at the failure")
            .expect("the watch joins");

        assert!(cancel.is_cancelled());
        let stopped = Worker::stop_result(stopped_services(), &stops, None)
            .expect_err("a pool that cannot start a child stops the worker with an error");
        assert!(matches!(stopped, WorkerError::PoolFailed(_)), "{stopped:?}");
        assert!(!stopped.is_retryable());
        assert!(
            stopped.to_string().contains(
                "the child could not create the event loop for async tasks: \
                 OSError: [Errno 24] Too many open files"
            ),
            "{stopped}"
        );
    }

    /// The start of a worker of one isolated child, or two, whose children
    /// report `readings` as their RSS by boot order, with the memory limit
    /// `limit_mb` (`None`: no limit) on the isolated children. A start that
    /// passes is stopped before this returns.
    async fn start_with_baselines(
        limit_mb: Option<u32>,
        readings: &[crate::worker::executor::protocol::RssReading],
    ) -> Result<(), WorkerError> {
        let dir = std::env::temp_dir().join(format!(
            "horsies-baseline-start-{}",
            Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).expect("create the test folder");
        let above = match limit_mb {
            Some(mb) => serde_json::json!({"kind": "memory_limit", "mb": mb}),
            None => serde_json::json!({"kind": "no_memory_limit"}),
        };
        let worker = worker_of_profile(
            serde_json::json!({
                "isolated": {"kind": "isolated_children", "count": readings.len(),
                             "recycle": {"above": above}}
            }),
            crate::worker::executor::slots::scripted::idle_children_reporting_rss(&dir, readings),
        );
        let started = tokio::time::timeout(Duration::from_secs(60), worker.start_pools())
            .await
            .expect("the start ends within the bound");
        let ended = match started {
            Ok(Some(running)) => {
                running.stop_after_failed_start().await;
                Ok(())
            }
            Ok(None) => panic!("the start ended with no stop request"),
            Err(error) => Err(error),
        };
        std::fs::remove_dir_all(&dir).expect("remove the test folder");
        ended
    }

    /// An RSS reading of `mb` MiB.
    fn rss_mb(mb: f64) -> crate::worker::executor::protocol::RssReading {
        crate::worker::executor::protocol::RssReading::Mb(
            crate::worker::executor::protocol::RssMb::new(mb).expect("a finite RSS"),
        )
    }

    /// Python `test_worker_helpers.py::TestMemoryBaselineGuard::test_no_threshold_skips_the_guard`,
    /// the worker side: with no memory limit in the profile, a large
    /// baseline starts.
    #[tokio::test]
    async fn the_start_with_no_memory_limit_skips_the_baseline_guard() {
        let started = start_with_baselines(None, &[rss_mb(9_999.0)]).await;
        assert!(started.is_ok(), "{started:?}");
    }

    /// Python `TestMemoryBaselineGuard::test_baseline_at_the_threshold_is_refused`,
    /// the worker side: the largest baseline of the first children, at the
    /// limit of the profile, refuses the start.
    #[tokio::test]
    async fn the_start_refuses_a_baseline_at_the_memory_limit() {
        let started = start_with_baselines(Some(100), &[rss_mb(50.0), rss_mb(100.0)]).await;
        match started {
            Err(WorkerError::ChildrenStartFailed(ChildrenStartFailed::BaselineOverLimit(over))) => {
                assert_eq!(
                    over.class,
                    crate::worker::executor::slots::ExecutionClass::Isolated
                );
                assert_eq!(over.baseline_mb, 100.0);
                assert!(over.to_string().contains("100MB"), "{over}");
            }
            other => panic!("expected the baseline refusal, got {other:?}"),
        }
    }

    /// Python `TestMemoryBaselineGuard::test_baseline_below_the_threshold_passes`,
    /// the worker side.
    #[tokio::test]
    async fn the_start_takes_a_baseline_below_the_memory_limit() {
        let started = start_with_baselines(Some(100), &[rss_mb(10.0)]).await;
        assert!(started.is_ok(), "{started:?}");
    }

    /// Python `TestMemoryBaselineGuard::test_unreadable_rss_warns_and_passes`,
    /// the worker side: a baseline that the child could not read skips the
    /// guard with a warning, and the start passes.
    #[tokio::test]
    async fn the_start_with_an_unreadable_baseline_warns_and_passes() {
        let capture = crate::test_support::LogCapture::new();
        let guard = capture.set_default();
        let started = start_with_baselines(
            Some(100),
            &[crate::worker::executor::protocol::RssReading::Unreadable],
        )
        .await;
        drop(guard);

        assert!(started.is_ok(), "{started:?}");
        let warnings: Vec<String> = capture
            .events()
            .into_iter()
            .filter(|event| event.level == tracing::Level::WARN)
            .map(|event| event.message)
            .collect();
        assert!(
            warnings
                .iter()
                .any(|message| message.contains("unreadable")),
            "{warnings:?}"
        );
    }

    fn stopped_services() -> ServicesStopped {
        ServicesStopped {
            fatal_rx: mpsc::unbounded_channel().1,
            fail_closed_stop: FailClosedStop::new(CancellationToken::new()),
        }
    }

    /// The result of a stopped worker: a failed start hook is a graceful
    /// stop; a pool failure, a baseline over its limit and a fatal claim
    /// error each end the worker with their error.
    #[test]
    fn the_stop_result_names_the_cause_of_the_stop() {
        use crate::worker::executor::slots::ExecutionClass;

        let ended = |stop: Option<ChildrenStop>, claim: Option<WorkerError>| {
            let stops = ChildrenStopCell::default();
            if let Some(stop) = stop {
                stops.stop_worker(stop, &CancellationToken::new());
            }
            Worker::stop_result(stopped_services(), &stops, claim)
        };
        assert!(ended(None, None).is_ok());
        assert!(ended(Some(ChildrenStop::HookFailed), None).is_ok());
        assert!(matches!(
            ended(
                Some(ChildrenStop::PoolFailed(PoolFailure::ChildHookFailed)),
                None
            ),
            Err(WorkerError::PoolFailed(_))
        ));
        let over = BaselineOverLimit {
            class: ExecutionClass::SharedAsync,
            baseline_mb: 600.0,
            limit_mb: std::num::NonZeroU64::new(512).expect("512"),
        };
        assert!(matches!(
            ended(Some(ChildrenStop::BaselineOverLimit(over)), None),
            Err(WorkerError::BaselineOverLimit(_))
        ));
        assert!(matches!(
            ended(None, Some(WorkerError::Config("refused".to_owned()))),
            Err(WorkerError::Config(_))
        ));
    }

    /// Python `test_worker_helpers.py::TestDispatchOne::test_finalizer_gets_the_handle_and_the_claim_fields`:
    /// the task of a dispatch carries every claim field the outcome write
    /// fences on, the class, the retry facts and the stored options read
    /// once; the input travels apart.
    #[test]
    fn a_claimed_row_becomes_the_task_of_its_dispatch() {
        use crate::core::task::Execution;
        use crate::worker::retry::read_stored_options;

        let claimed_at = Utc::now();
        let row = ClaimedRow {
            id: Uuid::from_u128(7),
            task_name: "app.tasks.work".to_owned(),
            queue_name: "q".to_owned(),
            input: r#"{"n": 1}"#.to_owned(),
            task_options: Some(r#"{"timeout_ms": 2000}"#.to_owned()),
            execution: Execution::SharedThread,
            task_origin: TaskOrigin::GraphNode,
            claimed_at,
            retry_count: 1,
            max_retries: 3,
            trace: crate::events::RunTrace::NoCarrier,
            trace_id: crate::telemetry::trace_carrier::StoredTraceId::NoTraceId,
            priority: crate::events::Priority::try_from(100).unwrap(),
            enqueued_at: claimed_at,
            read: crate::broker::claims::ClaimRead::now(),
        };

        let claimed = claimed_of(row);

        assert_eq!(
            claimed.task,
            ClaimedTask {
                task_id: Uuid::from_u128(7),
                task_name: "app.tasks.work".to_owned(),
                queue_name: "q".to_owned(),
                claimed_at,
                execution: Execution::SharedThread,
                task_origin: TaskOrigin::GraphNode,
                retry: RetryFacts {
                    retry_count: 1,
                    max_retries: 3,
                },
                options: read_stored_options(Some(r#"{"timeout_ms": 2000}"#)),
                trace: crate::events::RunTrace::NoCarrier,
                trace_id: crate::telemetry::trace_carrier::StoredTraceId::NoTraceId,
            }
        );
        assert_eq!(claimed.input.as_str(), r#"{"n": 1}"#);
    }

    /// The stop order: the claim loop ends, then the pools stop with the
    /// drain timeout, then the rows held for their queue cap go back to the
    /// queue, then the outcome writes drain for the derived outcome write
    /// drain and the batcher closes, then the handler child stops, then the
    /// runner heartbeats, then the liveness lock is released, then the
    /// spawner thread. The bounds of the stop are derived once, before the
    /// liveness lock is taken: its take records the lock release bound of
    /// the same bounds whose drain the stop waits for. The take publishes
    /// the worker's capability before the start hook and the claim loop
    /// run; the drain flag write starts with the stop, and the stop waits
    /// for it (at most its bound) right before the liveness lock is
    /// released.
    #[test]
    fn the_stop_runs_in_python_order() {
        let source = include_str!("worker.rs");
        let from_serve = &source[source
            .find("async fn serve(")
            .expect("Worker::serve source")..];
        let serve = &from_serve[..from_serve
            .find("fn stop_result(")
            .expect("Worker::stop_result follows Worker::serve")];
        let at = |text: &str| {
            serve
                .find(text)
                .unwrap_or_else(|| panic!("{text} in serve"))
        };
        let claim_loop = at(".claim_loop(");
        let cancel = at("self.cancel.cancel();\n        // The drain begins");
        let drain_mark = at("let drain_mark = start_drain_mark(&self.broker, &self.worker_id);");
        let drain_mark_end =
            at("let _drain_mark_end = finish_drain_mark(drain_mark).await;\n        let worker_stop = worker_stop_of(");
        let drain = at("let drain = self.profile.profile.drain_timeout.get();");
        let capability = at("match self.capability(children.service().plan()) {");
        let start_hook = at("OnStarted::Call(hook) => hook().await");
        let pools = at("RunningChildren::stop_pools(children, drain).await");
        let held = at("return_held_rows(&mut hold, &writer, &mut writes, &self.telemetry);");
        let writes = at("drain_then_close(\n            &mut writes,\n            \
             stop_bounds.outcome_write_drain(),\n            &held_ends,\n            &batcher,\n");
        let own_claims = at("let own_claims = release_own_claims(");
        let handler = at("handler.stop().await");
        let beats = at("services.stop_runner_beats().await");
        let release =
            at("liveness.stop(worker_stop).await;\n        RunningChildren::stop_spawner(spawner)");
        let spawner = at("RunningChildren::stop_spawner(spawner).await");
        let bounds = at("StopBounds::of_worker(claims, ");
        let take = at("capability: &capability,\n                    },\n                )");
        assert!(bounds < take);
        assert!(capability < take);
        assert!(take < start_hook);
        assert!(take < claim_loop);
        assert!(claim_loop < cancel);
        assert!(cancel < drain_mark);
        assert!(drain_mark < drain);
        assert!(drain < pools);
        assert!(beats < drain_mark_end);
        assert!(drain_mark_end < release);
        assert!(cancel < pools);
        assert!(pools < held);
        assert!(held < writes);
        assert!(writes < own_claims);
        assert!(own_claims < release);
        assert!(own_claims < handler);
        assert!(handler < beats);
        assert!(beats < release);
        assert!(release < spawner);
        assert_eq!(serve.matches("StopBounds::of_worker(").count(), 1);
    }

    /// The stop of the outcome writes of a clean stop.
    fn writes_stopped(drain: DrainEnd, close: CloseReport) -> OutcomeWritesStopped {
        OutcomeWritesStopped { drain, close }
    }

    /// The stop is clean only when every end was written, no claimed row
    /// was left and the runner heartbeats did not fail closed; each other
    /// stop names what it left.
    #[test]
    fn the_stop_is_clean_only_when_it_left_no_work() {
        let one = std::num::NonZeroUsize::MIN;
        let drained = writes_stopped(DrainEnd::EveryWriteEnded, CloseReport::FlushersDrained);
        let no_claim = OwnClaimsReleased::Drained { requeued: 0 };
        let watching = FailClosedState::Watching;
        assert_eq!(
            worker_stop_of(drained, &no_claim, &watching),
            StopOutcome::Clean
        );
        assert_eq!(
            worker_stop_of(
                writes_stopped(
                    DrainEnd::SettledWritesCancelled { writes: one },
                    CloseReport::FlushersDrained,
                ),
                &OwnClaimsReleased::Drained { requeued: 3 },
                &watching,
            ),
            StopOutcome::Clean
        );
        let cases = [
            (
                writes_stopped(
                    DrainEnd::UnsettledEndsCancelled {
                        writes: one,
                        ends: one,
                    },
                    CloseReport::FlushersDrained,
                ),
                OwnClaimsReleased::Drained { requeued: 0 },
                FailClosedState::Watching,
                LeftWork::UnsettledEnds,
            ),
            (
                writes_stopped(
                    DrainEnd::EveryWriteEnded,
                    CloseReport::FlushersCancelled {
                        rows_in_flight: 1,
                        rows_unsent: 0,
                    },
                ),
                OwnClaimsReleased::Drained { requeued: 0 },
                FailClosedState::Watching,
                LeftWork::BatchRowsLeft,
            ),
            (
                drained,
                OwnClaimsReleased::StatementsSpent { requeued: 10 },
                FailClosedState::Watching,
                LeftWork::ClaimsLeft,
            ),
            (
                drained,
                OwnClaimsReleased::Failed {
                    requeued: 0,
                    error: crate::broker::BrokerError::ListenerClosed,
                },
                FailClosedState::Watching,
                LeftWork::ClaimsLeft,
            ),
            (
                drained,
                OwnClaimsReleased::Drained { requeued: 0 },
                FailClosedState::FailedClosed {
                    cause: "no beat landed".to_owned(),
                },
                LeftWork::RunnerBeatsFailedClosed,
            ),
        ];
        for (writes, claims, beats, left) in cases {
            assert_eq!(
                worker_stop_of(writes, &claims, &beats),
                StopOutcome::LeftWork(left),
                "{left:?}"
            );
        }
    }

    /// An advance request of the worker's line completes `Superseded` to
    /// its target only when the stop returned no error; a stop error ends it
    /// with that error. A database past the worker's line completes
    /// `Superseded` to the line past it, also after a stop error: one fault,
    /// one exit (82). The worker never ends the process itself for either:
    /// its client exits 82 after its log flush.
    #[test]
    fn the_serve_end_of_a_superseded_worker() {
        let to = crate::broker::release_line::ReleaseLine::from_stored(RELEASE_LINE.as_sql() + 1)
            .expect("the next line");
        let stop_error = || WorkerError::ServiceLoopDied {
            service: "reaper",
            reason: "panicked".to_owned(),
        };
        assert!(matches!(
            serve_end(LivenessEnd::Superseded { to }, Ok(())),
            Ok(WorkerRunCompleted::Superseded {
                to_line,
                reason: SupersededReason::AdvanceRequested,
            }) if to_line == to
        ));
        let ended = serve_end(LivenessEnd::Superseded { to }, Err(stop_error()));
        assert!(
            matches!(
                ended,
                Err(WorkerError::ServiceLoopDied {
                    service: "reaper",
                    ..
                })
            ),
            "{ended:?}"
        );
        let past = LivenessEnd::AdvancedWhileRunning {
            stored: crate::broker::release_line::LineStage::Settled { line: to },
            to_line: to,
        };
        for result in [Ok(()), Err(stop_error())] {
            let ended = serve_end(past, result);
            assert!(
                matches!(
                    ended,
                    Ok(WorkerRunCompleted::Superseded {
                        to_line,
                        reason: SupersededReason::AdvancedWhileRunning,
                    }) if to_line == to
                ),
                "{ended:?}"
            );
        }
        assert!(matches!(
            serve_end(LivenessEnd::Released, Ok(())),
            Ok(WorkerRunCompleted::Stopped)
        ));
    }

    /// The core has no process exit of its own for a superseded worker: no
    /// production code of `worker.rs` ends the process with 82, and no
    /// helper named `exit_superseded` exists. The shape before this rule
    /// (`serve` called `self.exit_superseded(to)`, which called
    /// `self.process_exit.end(RELEASE_LINE_SUPERSEDED_EXIT_CODE)`) fails
    /// both checks.
    #[test]
    fn no_production_code_of_the_worker_ends_the_process_with_82() {
        let source = include_str!("worker.rs");
        let production = &source[..source
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("the test module follows the production code")];
        assert!(
            !production.contains(".end(RELEASE_LINE_SUPERSEDED_EXIT_CODE"),
            "the worker ends the process with 82 itself"
        );
        assert!(!production.contains("fn exit_superseded"));
    }

    /// A worker whose line watch read a line that does not admit it ends
    /// with the refusal of that line, never with 82; a stop error comes
    /// first.
    #[test]
    fn a_worker_whose_line_moved_back_ends_with_the_refusal_of_that_line() {
        let older = crate::broker::release_line::LineStage::Settled {
            line: crate::broker::release_line::ReleaseLine::from_stored(RELEASE_LINE.as_sql() - 1)
                .expect("this build's line is above 1"),
        };
        let ended = serve_end(LivenessEnd::LineNotAdmitted { stored: older }, Ok(()));
        match ended {
            Err(
                error @ WorkerError::Broker(crate::broker::BrokerError::ReleaseLine(
                    ReleaseLineRefusal::NotYetAdvanced {
                        stored,
                        own_line: own,
                    },
                )),
            ) => {
                assert_eq!(stored, StoredLine::Stage(older));
                assert_eq!(own, RELEASE_LINE);
                assert!(
                    error.is_retryable(),
                    "one retry rule for a line not admitted yet"
                );
            }
            other => panic!("expected the refusal of the line, got {other:?}"),
        }
        assert!(matches!(
            serve_end(
                LivenessEnd::LineNotAdmitted { stored: older },
                Err(WorkerError::RunnerHeartbeatLost {
                    cause: "no beat landed".to_owned(),
                }),
            ),
            Err(WorkerError::RunnerHeartbeatLost { .. })
        ));
    }

    /// The stop waits for a drain flag write that ends before its bound,
    /// and the write's commit is not cut.
    #[tokio::test(start_paused = true)]
    async fn the_stop_waits_for_a_drain_flag_write_that_ends() {
        let started = tokio::time::Instant::now();
        let write = DrainMarkWrite::Running {
            task: tokio::spawn(tokio::time::sleep(Duration::from_secs(2))),
            ends_by: started + Duration::from_secs(5),
        };

        let end = finish_drain_mark(write).await;

        assert_eq!(end, DrainMarkEnd::Ended);
        assert_eq!(started.elapsed(), Duration::from_secs(2));
    }

    /// A drain flag write that has not ended waits up to its bound, no
    /// longer; then it is cut.
    #[tokio::test(start_paused = true)]
    async fn the_stop_waits_for_a_drain_flag_write_at_most_its_bound() {
        let started = tokio::time::Instant::now();
        let write = DrainMarkWrite::Running {
            task: tokio::spawn(std::future::pending::<()>()),
            ends_by: started + Duration::from_secs(5),
        };

        let end = finish_drain_mark(write).await;

        assert_eq!(end, DrainMarkEnd::CutAtBound);
        assert_eq!(started.elapsed(), Duration::from_secs(5));
    }

    /// With no write started, the stop does not wait.
    #[tokio::test(start_paused = true)]
    async fn the_stop_does_not_wait_when_no_drain_flag_write_started() {
        let started = tokio::time::Instant::now();

        let end = finish_drain_mark(DrainMarkWrite::NotStarted).await;

        assert_eq!(end, DrainMarkEnd::NotStarted);
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    /// The finalize batcher of the worker takes the queue bound
    /// `finalize_queue_bound`, and the held ends that the liveness holder
    /// wakes share the batcher's record of lock confirmations, so a
    /// confirmation after a loss starts the reconnect ramp of the batcher.
    #[test]
    fn the_finalize_batcher_takes_the_queue_bound_and_shares_its_lock_regains() {
        let source = include_str!("worker.rs");
        let section = |start: &str, end: &str| {
            let from = &source[source
                .find(start)
                .unwrap_or_else(|| panic!("{start} in worker.rs"))..];
            &from[..from
                .find(end)
                .unwrap_or_else(|| panic!("{end} after {start} in worker.rs"))]
        };
        let batcher = section("fn finalize_batcher(&self)", "fn log_claim_settings(");
        assert!(
            batcher.contains(
                "finalize_queue_bound(&self.profile.profile, self.app_config.prefetch_buffer),"
            ),
            "{batcher}"
        );
        assert!(!batcher.contains("pending_task_limit("), "{batcher}");
        let held_ends = section("let held_ends = HeldEnds::new(", ");");
        assert!(held_ends.contains("batcher.lock_regains(),"), "{held_ends}");
        let serve = section("async fn serve(", "fn stop_result(");
        let built = serve
            .find("let held_ends = HeldEnds::new(")
            .expect("serve builds the held ends");
        let liveness = serve
            .find("ends: held_ends.clone(),")
            .expect("the liveness start gets the held ends");
        assert!(built < liveness);
    }

    /// Each turn of the claim loop reads the claim gate (the liveness lock,
    /// then the held ends) first, and runs its pass only on an open gate;
    /// serve gives the loop the registry that the liveness watchdog reads
    /// and the view of the started liveness lock.
    #[test]
    fn the_claim_loop_reads_the_held_ends_gate_before_each_pass() {
        let source = include_str!("worker.rs");
        let section = |start: &str| {
            &source[source
                .find(start)
                .unwrap_or_else(|| panic!("{start} in worker.rs"))..]
        };
        let claim_loop = section("async fn claim_loop(");
        let at = |text: &str| {
            claim_loop
                .find(text)
                .unwrap_or_else(|| panic!("{text} in claim_loop"))
        };
        let turn = at("loop {");
        let gate = at("let gate = claim_gate(lock, held_ends);");
        let open = at("ClaimGate::Open => {");
        let pass = at(".claim_and_dispatch(");
        let closed = at("ClaimGate::LivenessNotHeld");
        assert!(turn < gate);
        assert!(gate < open);
        assert!(open < pass);
        assert!(pass < closed);
        let serve = section("async fn serve(");
        let liveness = serve
            .find("ends: held_ends.clone(),")
            .expect("the liveness start gets the held ends");
        let loop_call = serve.find(".claim_loop(").expect("the claim loop");
        let loop_held_ends = serve[loop_call..]
            .find(".await")
            .map(|end| &serve[loop_call..loop_call + end])
            .expect("the claim loop call ends with its await");
        assert!(
            loop_held_ends.contains("held_ends: &held_ends,"),
            "{loop_held_ends}"
        );
        assert!(loop_held_ends.contains("lock: &lock,"), "{loop_held_ends}");
        let view = serve
            .find("let lock = liveness.hold_view();")
            .expect("the claim loop gets the view of the started liveness lock");
        assert!(liveness < view);
        assert!(view < loop_call);
    }

    /// Each claim pass sends the task names that the worker skips at its
    /// start, and the answers of a pass that ran go into the skip list and
    /// the list of waiting names after its claim; the claim loop keeps one of
    /// each list for all its passes, the second with the worker's grace.
    #[test]
    fn each_claim_pass_skips_the_learned_names_and_learns_from_its_answers() {
        let source = include_str!("worker.rs");
        let section = |start: &str, end: &str| {
            let from = &source[source
                .find(start)
                .unwrap_or_else(|| panic!("{start} in worker.rs"))..];
            &from[..from
                .find(end)
                .unwrap_or_else(|| panic!("{end} after {start}"))]
        };
        let pass = section("async fn claim_and_dispatch(", "async fn dispatch_claimed(");
        let at = |text: &str| {
            pass.find(text)
                .unwrap_or_else(|| panic!("{text} in claim_and_dispatch"))
        };
        let request = at("skips.current(tokio::time::Instant::now())");
        let claim = at("claim_for_dispatch(");
        let learn = at("learn_skips(skips, &claimed.learned);");
        let waits = at("log_waits_learned(&waits.learn(");
        assert!(request < claim);
        assert!(claim < learn);
        assert!(claim < waits);
        let claim_loop = section("async fn claim_loop(", "async fn serve(");
        let list = claim_loop
            .find("let mut skips = LearnedSkips::new();")
            .expect("the claim loop holds one skip list");
        let wait_list = claim_loop
            .find(
                "let mut waits = NameWaits::new(self.app_config.recovery.no_capable_worker_grace_ms);",
            )
            .expect("the claim loop holds one list of waiting names, with the worker's grace");
        let turn = claim_loop.find("loop {").expect("the loop of the turns");
        assert!(list < turn);
        assert!(wait_list < turn);
        assert!(claim_loop
            .contains("&steps, children, writer, writes, hold, &mut skips, &mut waits, &turn,"));
    }

    /// Each claim pass sends what is taken on the worker at its start: the
    /// request reads `local_taken` of the children, with the rows held for
    /// their queue cap, before the claim statement, and `claim_request` puts
    /// it in the request.
    #[test]
    fn each_claim_pass_sends_what_is_taken_at_its_start() {
        let source = include_str!("worker.rs");
        let section = |start: &str, end: &str| {
            let from = &source[source
                .find(start)
                .unwrap_or_else(|| panic!("{start} in worker.rs"))..];
            &from[..from
                .find(end)
                .unwrap_or_else(|| panic!("{end} after {start}"))]
        };
        let pass = section("async fn claim_and_dispatch(", "async fn dispatch_claimed(");
        let at = |text: &str| {
            pass.find(text)
                .unwrap_or_else(|| panic!("{text} in claim_and_dispatch"))
        };
        let taken = at("children.local_taken(hold.held_per_budget()),");
        let claim = at("claim_for_dispatch(");
        assert!(taken < claim);
        let request = section("fn claim_request(", "async fn claim_and_dispatch(");
        assert!(request.contains("local_taken: LocalTaken,"), "{request}");
        assert!(request.contains("            local_taken,\n"), "{request}");
    }

    /// The handler child starts once the first generation of the task
    /// children is in, and the worker waits for its first boot (bounded)
    /// before it is serving and claims.
    #[test]
    fn the_handler_child_boots_after_the_task_children_and_before_the_first_claim() {
        let source = include_str!("worker.rs");
        let section = |start: &str| {
            &source[source
                .find(start)
                .unwrap_or_else(|| panic!("{start} in worker.rs"))..]
        };
        let start_pools = section("async fn start_pools(");
        let started = start_pools
            .find("Ok(ChildrenStart::Started { .. }) =>")
            .expect("the first generation is in");
        let handler_start = start_pools
            .find("self.start_handler_child(")
            .expect("the handler child starts in start_pools");
        assert!(started < handler_start);
        let serve = section("async fn serve(");
        let first_boot = serve
            .find("handler.first_boot(&self.cancel).await")
            .expect("serve waits for the first boot");
        let serving = serve
            .find("self.serving.store(true, Ordering::Release)")
            .expect("serve marks the worker serving");
        let claim_loop = serve.find(".claim_loop(").expect("the claim loop");
        assert!(first_boot < serving);
        assert!(serving < claim_loop);
    }

    /// Python `Worker.stop`: the drain line names each task that the drain
    /// deadline killed, as Python prints its list of ids; a drain that
    /// killed none logs no line.
    /// Python `SlotPool._start_preload`: only the `app` mode refuses; the
    /// `library` mode and a host without the preload path use `exec`.
    #[test]
    fn only_an_app_preload_that_does_not_start_refuses_the_worker() {
        use crate::worker::executor::protocol::ProcessId;
        let ready = PreloadStart::Ready {
            pid: ProcessId::new(42).unwrap(),
        };
        assert_eq!(
            preload_outcome(PreloadMode::App, ready),
            PreloadOutcome::Forks
        );
        for (mode, start) in [
            (
                PreloadMode::App,
                PreloadStart::Refused {
                    reason: "import failed".to_owned(),
                },
            ),
            (
                PreloadMode::App,
                PreloadStart::StartFailed {
                    detail: "import failed".to_owned(),
                },
            ),
        ] {
            assert_eq!(
                preload_outcome(mode, start),
                PreloadOutcome::Refused {
                    reason: "import failed".to_owned()
                }
            );
        }
        assert_eq!(
            preload_outcome(
                PreloadMode::Library,
                PreloadStart::Refused {
                    reason: "import failed".to_owned()
                }
            ),
            PreloadOutcome::Exec {
                warning: Some(
                    "No preload parent, using exec: the preload process refused: import failed"
                        .to_owned()
                )
            }
        );
        let not_linux =
            || PreloadStart::Unsupported(PreloadUnsupported::NotLinux { platform: "macos" });
        assert_eq!(
            preload_outcome(PreloadMode::Library, not_linux()),
            PreloadOutcome::Exec { warning: None }
        );
        assert_eq!(
            preload_outcome(PreloadMode::App, not_linux()),
            PreloadOutcome::Exec {
                warning: Some("App preload needs Linux, this is macos. Using exec.".to_owned())
            }
        );
        // Python `TestFallbackLog::test_a_linux_host_that_cannot_preload_warns`:
        // a Linux host without the preload path warns in both modes.
        for mode in [PreloadMode::App, PreloadMode::Library] {
            assert_eq!(
                preload_outcome(
                    mode,
                    PreloadStart::Unsupported(PreloadUnsupported::MissingKernelSupport {
                        reason: "pidfd_open: ENOSYS".to_owned()
                    })
                ),
                PreloadOutcome::Exec {
                    warning: Some(
                        "Child preload cannot run on this host: pidfd_open: ENOSYS. Using exec."
                            .to_owned()
                    )
                }
            );
        }
    }

    #[test]
    fn the_drain_line_names_the_killed_tasks_as_python_does() {
        let killed = [Uuid::from_u128(1), Uuid::from_u128(2)];

        assert_eq!(
            drain_kill_line(Duration::from_secs(30), &killed).as_deref(),
            Some(
                "Drain exceeded 30s (hung task?); killed tasks: \
                 ['00000000-0000-0000-0000-000000000001', \
                 '00000000-0000-0000-0000-000000000002']"
            )
        );
        assert_eq!(drain_kill_line(Duration::from_secs(30), &[]), None);
    }

    /// A start check that does not finish in time is retryable, as in
    /// Python, where `asyncio.TimeoutError` takes the retry path.
    #[test]
    fn a_timed_out_start_check_is_retryable() {
        let error = WorkerError::StartTimedOut {
            bound: START_CHECK_TIMEOUT,
        };
        assert!(error.is_retryable());
        assert_eq!(START_CHECK_TIMEOUT, Duration::from_secs(30));
        assert!(!WorkerError::Config("coverage refused".to_owned()).is_retryable());
    }

    /// A start check that runs no DDL is cut at its bound: a check that
    /// never ends gives `StartTimedOut` with the bound, and a check that
    /// ends gives its own result.
    #[tokio::test(start_paused = true)]
    async fn a_start_check_over_its_bound_is_cut() {
        let bound = Duration::from_secs(30);
        let cut = tokio::time::timeout(
            bound * 2,
            bounded_start_check(bound, std::future::pending()),
        )
        .await
        .expect("the check is cut at its bound, before the bound of the test");
        assert!(
            matches!(cut, Err(WorkerError::StartTimedOut { bound: cut_at }) if cut_at == bound),
            "{cut:?}"
        );
        assert!(matches!(
            bounded_start_check(bound, async { Ok(()) }).await,
            Ok(())
        ));
        assert!(matches!(
            bounded_start_check(bound, async { Err(BrokerError::ListenerClosed) }).await,
            Err(WorkerError::Broker(BrokerError::ListenerClosed))
        ));
    }

    /// Python `test_worker_helpers.py::test_hard_cap_returns_default_lease`:
    /// with no `claim_lease_ms`, claims carry the 60 s default lease.
    #[test]
    fn hard_cap_returns_default_lease() {
        let mut app_config = AppConfig::from_database_url(
            "postgresql://unused/test",
            crate::OutageTolerance::none(),
            crate::test_support::TEST_KEY_HORIZON,
        );
        assert_eq!(app_config.claim_lease_ms, None);
        assert_eq!(
            effective_claim_lease_ms(&app_config),
            crate::core::defaults::DEFAULT_CLAIM_LEASE_MS,
        );
        assert_eq!(effective_claim_lease_ms(&app_config), 60_000);

        app_config.claim_lease_ms = Some(90_000);
        assert_eq!(effective_claim_lease_ms(&app_config), 90_000);
    }

    #[test]
    fn worker_config_with_priorities() {
        let mut priorities = std::collections::HashMap::new();
        priorities.insert("high".to_owned(), 1);
        priorities.insert("low".to_owned(), 10);

        let config = WorkerConfig {
            queues: vec!["high".to_owned(), "low".to_owned()],
            queue_priorities: priorities,
            ..Default::default()
        };
        assert!(config.validate().is_ok());
        assert_eq!(config.queue_priorities.len(), 2);
        assert_eq!(config.queue_priorities["high"], 1);
    }

    #[test]
    fn worker_config_with_max_concurrency() {
        let mut max_conc = std::collections::HashMap::new();
        max_conc.insert("default".to_owned(), 2);

        let config = WorkerConfig {
            queue_max_concurrency: max_conc,
            ..Default::default()
        };
        assert!(config.validate().is_ok());
        assert_eq!(config.queue_max_concurrency["default"], 2);
    }

    // -- compute_ordered_queues unit tests (parity with horsies PR #166) --

    #[test]
    fn ordered_queues_cap_only_queue_serviced_under_partial_priority_map() {
        // Priority mode with a partial map: a cap-only queue must be kept and
        // sort into the default bucket (100), not be dropped.
        let queues = vec!["capped".to_owned(), "prio".to_owned(), "neither".to_owned()];
        let mut priorities = std::collections::HashMap::new();
        priorities.insert("prio".to_owned(), 10);
        let mut caps = std::collections::HashMap::new();
        caps.insert("capped".to_owned(), 3);

        let ordered = compute_ordered_queues(&queues, &priorities, &caps);
        assert_eq!(
            ordered,
            vec!["prio".to_owned(), "capped".to_owned()],
            "cap-only queue serviced in bucket 100; unconfigured queue dropped",
        );
    }

    #[test]
    fn ordered_queues_cap_only_config_stays_round_robin() {
        // No priorities configured: all listed queues are serviced in the
        // configured order, capped or not (caps are enforced downstream).
        let queues = vec!["a".to_owned(), "b".to_owned()];
        let priorities = std::collections::HashMap::new();
        let mut caps = std::collections::HashMap::new();
        caps.insert("b".to_owned(), 3);

        let ordered = compute_ordered_queues(&queues, &priorities, &caps);
        assert_eq!(ordered, queues);
    }

    #[test]
    fn ordered_queues_priority_ties_keep_configured_order() {
        let queues = vec!["z".to_owned(), "a".to_owned()];
        let mut priorities = std::collections::HashMap::new();
        priorities.insert("z".to_owned(), 100);
        priorities.insert("a".to_owned(), 100);
        let caps = std::collections::HashMap::new();

        let ordered = compute_ordered_queues(&queues, &priorities, &caps);
        assert_eq!(
            ordered, queues,
            "stable sort preserves configured order on ties"
        );
    }

    // -- compute_claim_lock_keys unit tests (parity with horsies PR #125) --

    #[test]
    fn claim_lock_keys_cluster_cap_uses_single_global_key() {
        let mut max_conc = std::collections::HashMap::new();
        max_conc.insert("a".to_owned(), 5);
        max_conc.insert("b".to_owned(), 5);
        let ordered = vec!["a".to_owned(), "b".to_owned()];
        // Cluster cap set → exactly the global key, regardless of per-queue caps.
        let keys = compute_claim_lock_keys(Some(10), &ordered, &max_conc);
        assert_eq!(keys, vec![advisory_key_global()]);
    }

    #[test]
    fn claim_lock_keys_per_capped_queue_sorted() {
        let mut max_conc = std::collections::HashMap::new();
        max_conc.insert("a".to_owned(), 5);
        max_conc.insert("b".to_owned(), 5);
        let ordered = vec!["a".to_owned(), "b".to_owned()];
        let keys = compute_claim_lock_keys(None, &ordered, &max_conc);

        let mut expected = vec![advisory_key_queue("a"), advisory_key_queue("b")];
        expected.sort_unstable();
        assert_eq!(keys, expected, "one sorted key per capped queue");
        assert!(
            !keys.contains(&advisory_key_global()),
            "queue keys are a separate namespace from the global key",
        );
    }

    #[test]
    fn claim_lock_keys_excludes_uncapped_queue() {
        let mut max_conc = std::collections::HashMap::new();
        max_conc.insert("capped".to_owned(), 5);
        // "uncapped" is served but absent from the concurrency map.
        let ordered = vec!["capped".to_owned(), "uncapped".to_owned()];
        let keys = compute_claim_lock_keys(None, &ordered, &max_conc);
        assert_eq!(keys, vec![advisory_key_queue("capped")]);
    }

    #[test]
    fn claim_lock_keys_empty_when_no_caps() {
        let max_conc = std::collections::HashMap::new();
        let ordered = vec!["a".to_owned()];
        // No cluster cap, no per-queue caps → no locks.
        assert!(compute_claim_lock_keys(None, &ordered, &max_conc).is_empty());
    }

    #[test]
    fn claim_lock_keys_enforced_for_capped_queue_without_priorities() {
        // C7: a per-queue cap is keyed on `queue_max_concurrency`, not on
        // `queue_priorities`. A capped queue served in round-robin mode (no
        // priorities) must still take its advisory lock so the cap is enforced.
        let mut max_conc = std::collections::HashMap::new();
        max_conc.insert("a".to_owned(), 5);
        let ordered = vec!["a".to_owned()];
        assert_eq!(
            compute_claim_lock_keys(None, &ordered, &max_conc),
            vec![advisory_key_queue("a")],
        );
    }

    use std::sync::atomic::{AtomicU32, Ordering};

    async fn succeed(_: ()) -> Result<String, TaskError> {
        Ok("done".to_owned())
    }

    async fn retryable_failure(_: ()) -> Result<String, TaskError> {
        Err(TaskError::custom("RETRY_ME", "retry me").unwrap())
    }

    async fn fatal_failure(_: ()) -> Result<String, TaskError> {
        Err(TaskError::custom("FATAL", "boom").unwrap())
    }

    async fn callback_success_task(_: ()) -> Result<String, TaskError> {
        Ok("workflow-done".to_owned())
    }

    /// A task that adds one to `runs` at each run. Each test gives its own
    /// counter.
    fn counted_success_task(runs: &Arc<AtomicU32>) -> RegisteredTask {
        let runs = Arc::clone(runs);
        test_task(move |_: ()| {
            let runs = Arc::clone(&runs);
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok::<String, TaskError>("counted".to_owned())
            }
        })
    }

    async fn panic_task(_: ()) -> Result<String, TaskError> {
        panic!("task panicked before finalize");
    }

    /// A task of the tests: the async function `body` of no input, whose
    /// value the task ends with as JSON, or whose error it ends with.
    struct TestTask<F>(F);

    impl<F, Fut> AsyncTaskFn for TestTask<F>
    where
        F: Fn(()) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, TaskError>> + Send + 'static,
    {
        fn execute(
            &self,
            _args: &[u8],
        ) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
            Box::pin(async move {
                match (self.0)(()).await {
                    Ok(value) => RawTaskResult::Ok(crate::core::task::ResultBlocks::from_vec(
                        serde_json::to_vec(&value).expect("a text value encodes as JSON"),
                    )),
                    Err(error) => RawTaskResult::Err(error),
                }
            })
        }
    }

    /// The registered task of `body` (see [`TestTask`]), defined in this
    /// module: the module that a client's task macro names
    /// ([`TaskMetadata::in_module`] with `module_path!()`), so the exception
    /// record of a panic carries it.
    fn test_task<F, Fut>(body: F) -> RegisteredTask
    where
        F: Fn(()) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, TaskError>> + Send + 'static,
    {
        RegisteredTask::Async {
            task: Arc::new(TestTask(body)),
            metadata: TaskMetadata::for_input::<()>().in_module(module_path!()),
        }
    }

    struct InvalidJsonTask;

    impl AsyncTaskFn for InvalidJsonTask {
        fn execute(
            &self,
            _args: &[u8],
        ) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
            Box::pin(async {
                RawTaskResult::Ok(crate::core::task::ResultBlocks::from_vec(
                    b"not-json".to_vec(),
                ))
            })
        }
    }

    /// The claimed row of `task_id` as the claim returns it, read from the
    /// seeded row. The in-process run is an isolated run: a row of another
    /// class is a defect of the test.
    async fn claimed_from_database(pool: &TestPool, task_id: Uuid) -> Claimed {
        #[allow(clippy::type_complexity)]
        let (
            task_name,
            queue_name,
            input,
            task_options,
            execution,
            task_origin,
            claimed_at,
            retry_count,
            max_retries,
        ): (
            String,
            String,
            String,
            Option<String>,
            String,
            String,
            chrono::DateTime<Utc>,
            i32,
            i32,
        ) = sql::query_as(
            "SELECT task_name, queue_name, input::text, task_options::text, execution::text,
                    task_origin, claimed_at, retry_count, max_retries
             FROM horsies_tasks WHERE id = $1",
        )
        .bind(task_id)
        .fetch_one(pool)
        .await
        .expect("read the claimed row");
        assert_eq!(
            execution, "ISOLATED",
            "the in-process run is an isolated run"
        );
        claimed_of(ClaimedRow {
            id: task_id,
            task_name,
            queue_name,
            input,
            task_options,
            execution: crate::core::task::Execution::Isolated,
            task_origin: TaskOrigin::parse(&task_origin).expect("a stored task origin"),
            claimed_at,
            retry_count,
            max_retries,
            trace: crate::events::RunTrace::NoCarrier,
            trace_id: crate::telemetry::trace_carrier::StoredTraceId::NoTraceId,
            priority: crate::events::Priority::try_from(100).unwrap(),
            enqueued_at: claimed_at,
            read: crate::broker::claims::ClaimRead::now(),
        })
    }

    /// The end that the run of the claimed row `task_id` reports, run as an
    /// isolated child runs it (in this process) under the orphan rule
    /// `self_heal`: the start write, the refusal of the stored options or the
    /// body, the result envelope, the finalizing marker. The parent's route
    /// decides the refusal.
    async fn run_in_process(
        broker: &Arc<PostgresBroker>,
        task_fn: RegisteredTask,
        claimed: &Claimed,
        self_heal: OrphanSelfHeal,
    ) -> crate::worker::executor::protocol::RunEnd {
        let task = &claimed.task;
        let mut registry = crate::core::registry::task::TaskRegistry::new();
        registry
            .register(task.task_name.clone(), task_fn)
            .expect("one task registers");
        let Ok(crate::worker::executor::slots::DispatchRoute::Isolated { work, .. }) =
            crate::worker::executor::slots::dispatch_route(
                task.execution,
                crate::worker::executor::slots::ClaimPlan::for_children(1, 0, 0),
                &task.options,
            )
        else {
            panic!("an isolated row on a plan of one isolated child runs there")
        };
        let frame = crate::worker::executor::protocol::RunFrame {
            task_id: task.task_id,
            task_name: task.task_name.clone(),
            queue_name: crate::events::QueueName::cut(&task.queue_name),
            attempt: task.retry.attempt(),
            max_retries: task.retry.max_retries_allowed(),
            worker_id: "worker-1".to_owned(),
            claimed_at: task.claimed_at,
            orphan_self_heal: self_heal,
            work,
            trace: task.trace.clone(),
            input: claimed.input.clone(),
        };
        crate::worker::executor::child_host::in_process::run_isolated_in_process(
            Arc::clone(broker),
            Arc::new(registry),
            frame,
        )
        .await
    }

    /// Run the claimed row `task_id` as the worker does: the isolated run
    /// ([`run_in_process`]) under the orphan rule `self_heal`, then the
    /// outcome writer with the reported end, phase 2 included. Returns the
    /// end and the settlement.
    async fn run_finalize_with(
        broker: &Arc<PostgresBroker>,
        task_fn: RegisteredTask,
        task_id: Uuid,
        self_heal: OrphanSelfHeal,
    ) -> (
        crate::worker::executor::protocol::RunEnd,
        crate::worker::executor::slots::Settlement,
    ) {
        let claimed = claimed_from_database(&test_pool().await, task_id).await;
        let end = run_in_process(broker, task_fn, &claimed, self_heal).await;
        let writer = OutcomeWriter::new(
            Arc::clone(broker),
            crate::test_support::child_specs::no_child_specs(),
            "worker-1".to_owned(),
            crate::core::config::payload::PayloadPolicy::default(),
            crate::worker::executor::slots::test_successes(broker, "worker-1"),
            crate::worker::executor::slots::outcome::test_holding(),
            crate::worker::executor::slots::outcome::test_claim_holder(),
        );
        // The in-process run reports no start; the writer does not read it.
        let reported = AttemptEnd::reported(end.clone(), crate::events::AttemptStart::NotReported);
        let settled = writer.settle(&claimed.task, reported).await;
        (end, settled)
    }

    /// [`run_finalize_with`] under the default recovery config's orphan
    /// rule.
    async fn run_finalize(broker: &Arc<PostgresBroker>, task_fn: RegisteredTask, task_id: Uuid) {
        let (_end, _settled) = run_finalize_with(
            broker,
            task_fn,
            task_id,
            OrphanSelfHeal::of_recovery_flag(
                RecoveryConfig::default().terminate_orphaned_workflow_tasks,
            ),
        )
        .await;
    }

    /// Phase 1 of the success of the workflow task `task_id`, as the outcome
    /// writer writes it, with no phase 2: the in-process run, then the
    /// success write (`persist_ok_result`) of the value the envelope reports.
    /// Returns the phase 2 that the write owes.
    async fn run_phase_one(
        broker: &Arc<PostgresBroker>,
        task_fn: RegisteredTask,
        task_id: Uuid,
    ) -> Phase2Work {
        let claimed = claimed_from_database(&test_pool().await, task_id).await;
        let value = match run_in_process(broker, task_fn, &claimed, OrphanSelfHeal::Off).await {
            crate::worker::executor::protocol::RunEnd::Result(envelope) => {
                let envelope: serde_json::Value =
                    serde_json::from_str(&envelope.to_text()).expect("the envelope is JSON");
                serde_json::to_vec(&envelope["ok"]).expect("the value encodes")
            }
            other => panic!("expected the result of the run, got {other:?}"),
        };
        let task = claimed.task;
        let fence = crate::core::lifecycle::OwnedClaim {
            worker_id: "worker-1".to_owned(),
            claimed_at: task.claimed_at,
        };
        let task_origin = task.task_origin;
        let log = task.log();
        match persist_ok_result(
            broker,
            task_id,
            log,
            &value,
            fence,
            task_origin,
            crate::core::lifecycle::AttemptPlacement::NotObserved,
            crate::worker::execution::test_end_write_deadline(broker),
        )
        .await
        {
            Ok(FinalizeOutcome::Terminal {
                capacity_notified,
                phase_two,
            }) => Phase2Work {
                task_id,
                log,
                queue_name: task.queue_name,
                task_origin,
                capacity_notified,
                phase_two,
            },
            Ok(_) => panic!("the success of a held row is terminal"),
            Err(error) => panic!("the success write failed: {error}"),
        }
    }

    #[tokio::test]
    async fn finalize_success_completes_task_and_records_attempt() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;

        let task_id = Uuid::new_v4();
        insert_claimed_task(&pool, &task_id, "default", 0, 0, None).await;

        run_finalize(&broker, test_task(succeed), task_id).await;

        let (status, result, error_code) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(status, "COMPLETED");
        assert_eq!(error_code, None);
        let persisted: TaskResult<serde_json::Value> =
            serde_json::from_str(result.as_deref().unwrap()).unwrap();
        assert_eq!(
            persisted.unwrap(),
            serde_json::Value::String("done".to_owned())
        );

        let (outcome, will_retry, attempt_error_code) =
            fetch_attempt_state(&broker, &task_id).await;
        assert_eq!(outcome, "COMPLETED");
        assert!(!will_retry);
        assert_eq!(attempt_error_code, None);
    }

    /// Insert a RUNNING task owned by a specific worker at a claim generation
    /// of now, simulating a task that was reaper-requeued and re-claimed (then
    /// set RUNNING) by another worker.
    async fn insert_running_task_owned_by(pool: &TestPool, task_id: &Uuid, owner: &str) {
        sql::query(
            "INSERT INTO horsies_tasks (
                    id, task_name, queue_name, priority, input, task_options, execution,
                    retention_class_key, sent_at, created_at,
                    command_fingerprint_version, command_fingerprint, idempotency_key_digest,
                    status, enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at,
                    started_at, finalizing_at, finalizing_by_worker_id,
                    worker_pid, worker_hostname, worker_process_name,
                    retry_count, max_retries, next_retry_at, good_until, task_origin,
                    updated_at, retain_rerun_input, rerun_of_task_id, rerun_root_task_id
                ) VALUES (
                    $1, 'finalize_test', 'default', 100, 'null', NULL, 'ISOLATED',
                    'standard_30d', NOW(), NOW(),
                    1, decode(repeat('00', 32), 'hex'), NULL,
                    'RUNNING', NOW(), NOW(), $2, NULL,
                    NOW(), NULL, NULL,
                    4242, 'finalize-host', 'finalize-process',
                    0, 3, NULL, NULL, 'PLAIN',
                    NOW(), FALSE, NULL, NULL
                )",
        )
        .bind(*task_id)
        .bind(owner)
        .execute(pool)
        .await
        .unwrap();
    }

    /// A stale finalizer (its task was reclaimed and re-run by another worker)
    /// must not clobber the new owner's in-flight RUNNING attempt. The
    /// `status='RUNNING'` guard alone is insufficient — the re-claimed task is
    /// RUNNING again — so the ownership guard (`claimed_by_worker_id = $wid`) is
    /// load-bearing. Parity with horsies PR #101 dc2cbbd6.
    #[tokio::test]
    async fn finalize_primitives_reject_stale_owner_and_accept_current_owner() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;

        use crate::broker::attempt_writes::{AttemptFailure, AttemptFailureKind};
        use crate::core::lifecycle::TerminalizationOutcome;
        use crate::test_support::terminal_writes::{self, TerminalFailure};

        // A task failure carries an error code; a worker failure carries a
        // failed reason and records a WORKER_FAILURE attempt.
        let task_failure = TerminalFailure::of_task("{}", Some("X"), None);
        let worker_failure = TerminalFailure {
            result_json: "{}".to_owned(),
            error_code: None,
            failed_reason: Some("crash".to_owned()),
            attempt: AttemptFailure {
                kind: AttemptFailureKind::WorkerFailure,
                error_message: None,
                failed_reason: Some("crash".to_owned()),
            },
        };
        let applied = |outcomes: &[TerminalizationOutcome]| {
            matches!(outcomes, [TerminalizationOutcome::Applied { .. }])
        };

        // complete: stale owner rejected, current owner applies.
        let t_complete = Uuid::new_v4();
        insert_running_task_owned_by(&pool, &t_complete, "worker-2").await;
        assert!(
            !applied(
                &terminal_writes::complete_plain_task(&pool, t_complete, "worker-1", "{}")
                    .await
                    .unwrap()
            ),
            "stale owner must not complete the re-claimed task"
        );
        assert_eq!(fetch_task_state(&pool, &t_complete).await.0, "RUNNING");
        assert!(
            applied(
                &terminal_writes::complete_plain_task(&pool, t_complete, "worker-2", "{}")
                    .await
                    .unwrap()
            ),
            "current owner must complete its own task"
        );
        assert_eq!(fetch_task_state(&pool, &t_complete).await.0, "COMPLETED");

        // fail: stale owner rejected, current owner applies.
        let t_fail = Uuid::new_v4();
        insert_running_task_owned_by(&pool, &t_fail, "worker-2").await;
        assert!(
            !applied(
                &terminal_writes::fail_running_task(&pool, t_fail, "worker-1", &task_failure)
                    .await
                    .unwrap()
            ),
            "stale owner must not fail the re-claimed task"
        );
        assert_eq!(fetch_task_state(&pool, &t_fail).await.0, "RUNNING");
        assert!(applied(
            &terminal_writes::fail_running_task(&pool, t_fail, "worker-2", &task_failure)
                .await
                .unwrap()
        ));
        assert_eq!(fetch_task_state(&pool, &t_fail).await.0, "FAILED");

        // requeue: stale owner rejected, current owner applies.
        let t_requeue = Uuid::new_v4();
        insert_running_task_owned_by(&pool, &t_requeue, "worker-2").await;
        assert!(
            !broker
                .requeue(t_requeue, Some(Utc::now()), "worker-1")
                .await
                .unwrap(),
            "stale owner must not requeue the re-claimed task"
        );
        assert_eq!(fetch_task_state(&pool, &t_requeue).await.0, "RUNNING");
        assert!(broker
            .requeue(t_requeue, Some(Utc::now()), "worker-2")
            .await
            .unwrap());
        assert_eq!(fetch_task_state(&pool, &t_requeue).await.0, "PENDING");

        // worker-crash failure (failed_reason carried): stale owner rejected,
        // current owner applies. Same function as the task failure, with a
        // WORKER_FAILURE attempt.
        let t_worker = Uuid::new_v4();
        insert_running_task_owned_by(&pool, &t_worker, "worker-2").await;
        assert!(
            !applied(
                &terminal_writes::fail_running_task(&pool, t_worker, "worker-1", &worker_failure)
                    .await
                    .unwrap()
            ),
            "stale owner must not worker-fail the re-claimed task"
        );
        assert_eq!(fetch_task_state(&pool, &t_worker).await.0, "RUNNING");
        assert!(applied(
            &terminal_writes::fail_running_task(&pool, t_worker, "worker-2", &worker_failure)
                .await
                .unwrap()
        ));
        assert_eq!(fetch_task_state(&pool, &t_worker).await.0, "FAILED");
    }

    #[tokio::test]
    async fn finalize_success_advances_workflow_end_to_end() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;

        let task_id = Uuid::new_v4();
        insert_claimed_task(&pool, &task_id, "default", 0, 0, None).await;
        let workflow_id = link_task_to_workflow(&pool, &task_id, Some(0)).await;

        run_finalize(&broker, test_task(callback_success_task), task_id).await;

        let (task_status, _, _) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(task_status, "COMPLETED");

        // Phase 2 runs internally — workflow should be advanced.
        let workflow_task_status = fetch_workflow_task_status(&pool, &workflow_id, &task_id).await;
        assert_eq!(workflow_task_status, "COMPLETED");

        let (workflow_status, workflow_result) = fetch_workflow_state(&pool, &workflow_id).await;
        assert_eq!(workflow_status, "COMPLETED");
        let workflow_result: TaskResult<serde_json::Value> =
            serde_json::from_str(workflow_result.as_deref().unwrap()).unwrap();
        assert_eq!(
            workflow_result.unwrap(),
            serde_json::Value::String("workflow-done".to_owned())
        );
    }

    /// A node at index 1 of `workflow_id` that depends on node 0.
    async fn add_dependent_node(pool: &TestPool, workflow_id: Uuid) {
        sql::query(
            "INSERT INTO horsies_graph_nodes (
                downstream_child_graph, id, run_id, node_index, node_id, task_name, input,
                queue_name, priority, dependencies, allow_failed_dependencies, join_type, status,
                node_kind, created_at, max_retries, execution, retention_class_key
            ) VALUES (
                'NONE', $1, $2, 1, 'node_1', 'finalize_dependent', '{}', 'default', 100, '{0}',
                'NONE', 'all', 'PENDING', 'TASK', NOW(), 0, 'ISOLATED', 'standard_30d'
            )",
        )
        .bind(Uuid::new_v4())
        .bind(workflow_id)
        .execute(pool)
        .await
        .unwrap();
    }

    /// Makes `child_id` the child of a new RUNNING parent workflow, linked
    /// from the parent's sub-workflow node at index 0. Returns the parent id.
    async fn adopt_as_child_workflow(pool: &TestPool, child_id: Uuid) -> Uuid {
        let parent_id = Uuid::new_v4();
        sql::query(
            "INSERT INTO horsies_runs (
                id, name, status, on_error, output_node_index,
                definition_key, depth, root_run_id,
                sent_at, created_at, started_at, updated_at, form, build_stage
            ) VALUES (
                $1, 'finalize_parent', 'ACTIVE', 'fail', NULL,
                'test.finalize.parent.v1', 0, $1,
                NOW(), NOW(), NOW(), NOW(), 'GRAPH', 'BUILT'
            )",
        )
        .bind(parent_id)
        .execute(pool)
        .await
        .unwrap();
        sql::query(
            "UPDATE horsies_runs
             SET parent_run_id = $1, parent_node_index = 0, depth = 1, root_run_id = $1
             WHERE id = $2",
        )
        .bind(parent_id)
        .bind(child_id)
        .execute(pool)
        .await
        .unwrap();
        sql::query(
            "INSERT INTO horsies_graph_nodes (
                downstream_child_graph, id, run_id, node_index, node_id, task_name, input,
                queue_name, priority, dependencies, allow_failed_dependencies, join_type, status,
                node_kind, child_run_id, child_workflow_name, child_builder_name,
                child_input_given, created_at, started_at
            ) VALUES (
                'NONE', $1, $2, 0, 'child_node', '__sub_workflow:finalize_wf', '{}', 'default',
                100, '{}', 'NONE', 'all', 'RUNNING', 'CHILD_GRAPH', $3, 'finalize_wf',
                'test.finalize.v1', 'NOT_GIVEN', NOW(), NOW()
            )",
        )
        .bind(Uuid::new_v4())
        .bind(parent_id)
        .bind(child_id)
        .execute(pool)
        .await
        .unwrap();
        parent_id
    }

    /// Phase 1 of a node with a dependent and no sub-workflow node below it
    /// names the one-statement form, and phase 2 promotes the dependent: the
    /// dependent node is ENQUEUED with a minted PENDING task row.
    #[tokio::test]
    async fn phase_two_of_a_node_with_dependents_promotes_them_in_one_statement() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;
        let task_id = Uuid::new_v4();
        insert_claimed_task(&pool, &task_id, "default", 0, 0, None).await;
        let workflow_id = link_task_to_workflow(&pool, &task_id, None).await;
        add_dependent_node(&pool, workflow_id).await;

        let phase2_work = run_phase_one(&broker, test_task(callback_success_task), task_id).await;
        assert_eq!(
            phase2_work.phase_two,
            crate::worker::execution::PhaseTwoForm::Step(
                crate::core::lifecycle::PhaseTwoStep::DependentsWithoutSubworkflow
            )
        );

        run_phase2(
            &broker,
            &crate::test_support::child_specs::TestChildSpecs::empty(),
            phase2_work,
        )
        .await;

        let (dependent_status, dependent_task): (String, Option<Uuid>) = sql::query_as(
            "SELECT status, task_id FROM horsies_graph_nodes
             WHERE run_id = $1 AND node_index = 1",
        )
        .bind(workflow_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(dependent_status, "ENQUEUED");
        let minted_status: String =
            sql::query_scalar("SELECT status FROM horsies_tasks WHERE id = $1")
                .bind(dependent_task.expect("the promoted node links its task row"))
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(minted_status, "PENDING");
        let (workflow_status, _) = fetch_workflow_state(&pool, &workflow_id).await;
        assert_eq!(workflow_status, "ACTIVE");
    }

    /// The phase 2 that ends a child workflow advances the parent node after
    /// its commit (`horsies_run_child_finish`): the sub-workflow node is
    /// COMPLETED and the parent workflow completes.
    #[tokio::test]
    async fn phase_two_that_ends_a_child_workflow_advances_the_parent_node() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;
        let task_id = Uuid::new_v4();
        insert_claimed_task(&pool, &task_id, "default", 0, 0, None).await;
        let child_id = link_task_to_workflow(&pool, &task_id, None).await;
        let parent_id = adopt_as_child_workflow(&pool, child_id).await;

        let phase2_work = run_phase_one(&broker, test_task(callback_success_task), task_id).await;
        run_phase2(
            &broker,
            &crate::test_support::child_specs::TestChildSpecs::empty(),
            phase2_work,
        )
        .await;

        let (child_status, _) = fetch_workflow_state(&pool, &child_id).await;
        assert_eq!(child_status, "COMPLETED");
        let parent_node_status: String = sql::query_scalar(
            "SELECT status FROM horsies_graph_nodes WHERE run_id = $1 AND node_index = 0",
        )
        .bind(parent_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(parent_node_status, "COMPLETED");
        let (parent_status, _) = fetch_workflow_state(&pool, &parent_id).await;
        assert_eq!(parent_status, "COMPLETED");
    }

    #[tokio::test]
    async fn finalize_phase1_commit_is_durable_before_phase2_runs() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;

        let task_id = Uuid::new_v4();
        insert_claimed_task(&pool, &task_id, "default", 0, 0, None).await;
        let workflow_id = link_task_to_workflow(&pool, &task_id, Some(0)).await;

        let phase2_work = run_phase_one(&broker, test_task(callback_success_task), task_id).await;

        let (task_status, _, _) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(task_status, "COMPLETED");

        let workflow_task_status = fetch_workflow_task_status(&pool, &workflow_id, &task_id).await;
        assert_eq!(
            workflow_task_status, "RUNNING",
            "phase 1 should commit task durability before phase 2 advances workflow state",
        );

        let (workflow_status, workflow_result) = fetch_workflow_state(&pool, &workflow_id).await;
        assert_eq!(workflow_status, "ACTIVE");
        assert_eq!(workflow_result, None);

        let child_specs = crate::test_support::child_specs::TestChildSpecs::empty();
        run_phase2(&broker, &child_specs, phase2_work).await;

        let workflow_task_status = fetch_workflow_task_status(&pool, &workflow_id, &task_id).await;
        assert_eq!(workflow_task_status, "COMPLETED");

        let (workflow_status, workflow_result) = fetch_workflow_state(&pool, &workflow_id).await;
        assert_eq!(workflow_status, "COMPLETED");
        let workflow_result: TaskResult<serde_json::Value> =
            serde_json::from_str(workflow_result.as_deref().unwrap()).unwrap();
        assert_eq!(
            workflow_result.unwrap(),
            serde_json::Value::String("workflow-done".to_owned())
        );
    }

    #[tokio::test]
    async fn finalize_phase2_failure_keeps_terminal_task_durable() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;

        let task_id = Uuid::new_v4();
        insert_claimed_task(&pool, &task_id, "default", 0, 0, None).await;
        let workflow_id = link_task_to_workflow(&pool, &task_id, Some(0)).await;

        let phase2_work = run_phase_one(&broker, test_task(callback_success_task), task_id).await;

        // A broker on a database that does not exist: every checkout fails
        // with a server refusal (3D000), which is not retryable.
        let missing_database = crate::test_support::with_database(
            pool.url(),
            &format!("horsies_missing_{}", Uuid::new_v4().simple()),
        );
        let failed_phase2_broker =
            PostgresBroker::from_test_url(&missing_database, crate::ClientFamily::Rust);

        let child_specs = crate::test_support::child_specs::TestChildSpecs::empty();
        run_phase2(&failed_phase2_broker, &child_specs, phase2_work).await;

        let (task_status, result_json, _) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(task_status, "COMPLETED");
        let persisted: TaskResult<serde_json::Value> =
            serde_json::from_str(result_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            persisted.unwrap(),
            serde_json::Value::String("workflow-done".to_owned())
        );

        let workflow_task_status = fetch_workflow_task_status(&pool, &workflow_id, &task_id).await;
        assert_eq!(workflow_task_status, "RUNNING");

        let (workflow_status, workflow_result) = fetch_workflow_state(&pool, &workflow_id).await;
        assert_eq!(workflow_status, "ACTIVE");
        assert_eq!(workflow_result, None);
    }

    /// Python `test_orphaned_workflow_task_repro.py::test_workflow_check_failed_disabled_leaves_orphan_claimed`:
    /// a workflow task with no runnable node does not run; with orphan
    /// self-heal off nothing is written and the row stays CLAIMED.
    #[tokio::test]
    async fn an_unlinked_workflow_task_with_self_heal_off_runs_nothing_and_stays_claimed() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;

        let task_id = Uuid::new_v4();
        insert_claimed_task(&pool, &task_id, "default", 0, 0, None).await;
        // A workflow task carries no command fingerprint
        // (`horsies_tasks_command_fingerprint_by_origin`).
        sql::query(
            "UPDATE horsies_tasks
             SET task_origin = 'GRAPH_NODE',
                 command_fingerprint = NULL,
                 command_fingerprint_version = NULL
             WHERE id = $1",
        )
        .bind(task_id)
        .execute(&pool)
        .await
        .unwrap();
        let runs = Arc::new(AtomicU32::new(0));

        let (end, settled) = run_finalize_with(
            &broker,
            counted_success_task(&runs),
            task_id,
            OrphanSelfHeal::Off,
        )
        .await;

        assert!(matches!(
            end,
            crate::worker::executor::protocol::RunEnd::StoppedBeforeRunning(
                crate::worker::executor::protocol::StopReason::NodeNotLinked
            )
        ));
        assert_eq!(
            settled,
            crate::worker::executor::slots::Settlement::NothingOwed
        );
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        let (status, _, _) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(status, "CLAIMED");
    }

    #[tokio::test]
    async fn finalize_paused_workflow_cancels_without_running_user_code() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;

        let task_id = Uuid::new_v4();
        insert_claimed_task(&pool, &task_id, "default", 0, 0, None).await;
        let workflow_id = link_task_to_workflow(&pool, &task_id, Some(0)).await;
        sql::query("UPDATE horsies_runs SET status = 'PAUSED' WHERE id = $1")
            .bind(workflow_id)
            .execute(&pool)
            .await
            .unwrap();
        let runs = Arc::new(AtomicU32::new(0));

        run_finalize(&broker, counted_success_task(&runs), task_id).await;

        assert_eq!(runs.load(Ordering::SeqCst), 0);

        // Paused-workflow claimed-but-not-started task is moved to terminal
        // CANCELLED (not back to PENDING), so it cannot run as a duplicate of the
        // node after resume. The node is reset to READY for resume to re-enqueue.
        let (status, result, error_code) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(status, "CANCELLED");
        assert_eq!(result, None);
        assert_eq!(error_code.as_deref(), Some("TASK_CANCELLED"));
        let (workflow_task_status, workflow_task_id) =
            fetch_only_workflow_task_state(&pool, &workflow_id).await;
        assert_eq!(workflow_task_status, "READY");
        assert_eq!(workflow_task_id, None);
        assert_eq!(fetch_attempt_count(&pool, &task_id).await, 0);
    }

    #[tokio::test]
    async fn finalize_cancelled_workflow_skips_without_running_user_code() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;

        let task_id = Uuid::new_v4();
        insert_claimed_task(&pool, &task_id, "default", 0, 0, None).await;
        let workflow_id = link_task_to_workflow(&pool, &task_id, Some(0)).await;
        sql::query(
            "UPDATE horsies_runs
             SET status = 'CANCELLED', cancel_task_policy = 'PENDING_OR_CLAIMED_ONLY',
                 cancel_actions = 'SKIP_IF_NOT_COMPLETE_ACTIONS'
             WHERE id = $1",
        )
        .bind(workflow_id)
        .execute(&pool)
        .await
        .unwrap();
        let runs = Arc::new(AtomicU32::new(0));

        run_finalize(&broker, counted_success_task(&runs), task_id).await;

        assert_eq!(runs.load(Ordering::SeqCst), 0);

        let (status, result, error_code) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(status, "CANCELLED");
        assert_eq!(result, None);
        assert_eq!(error_code, None);
        assert_eq!(
            fetch_workflow_task_status(&pool, &workflow_id, &task_id).await,
            "SKIPPED"
        );
        assert_eq!(fetch_attempt_count(&pool, &task_id).await, 0);
    }

    /// Stored options that do not parse fail the task before user code runs,
    /// with WORKER_SERIALIZATION_ERROR, and the task does not retry (its
    /// retry policy is inside the unreadable text).
    #[tokio::test]
    async fn unreadable_stored_options_fail_the_task_before_user_code_runs() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;

        let task_id = Uuid::new_v4();
        insert_claimed_task(&pool, &task_id, "default", 0, 3, Some("{")).await;

        run_finalize(&broker, test_task(succeed), task_id).await;

        let (status, _result, error_code) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(status, "FAILED", "a run of `succeed` would have completed");
        assert_eq!(error_code.as_deref(), Some("WORKER_SERIALIZATION_ERROR"));
        let (outcome, will_retry, attempt_error_code) =
            fetch_attempt_state(&broker, &task_id).await;
        assert_eq!(outcome, "FAILED");
        assert!(!will_retry);
        assert_eq!(
            attempt_error_code.as_deref(),
            Some("WORKER_SERIALIZATION_ERROR")
        );
    }

    /// A stored timeout above the limit refuses the run, and a readable
    /// policy that names WORKER_SERIALIZATION_ERROR still retries it.
    #[tokio::test]
    async fn a_refused_timeout_retries_when_the_policy_names_the_refusal() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;

        let task_id = Uuid::new_v4();
        let task_options = serde_json::json!({
            "timeout_ms": 4_294_967_296_u64,
            "retry_policy": {
                "max_retries": 2,
                "intervals_seconds": [1, 1],
                "backoff_strategy": "fixed",
                "jitter": false,
                "max_delay_seconds": null,
                "retry_for": ["WORKER_SERIALIZATION_ERROR"]
            }
        })
        .to_string();
        insert_claimed_task(&pool, &task_id, "default", 0, 2, Some(&task_options)).await;

        run_finalize(&broker, test_task(succeed), task_id).await;

        let (status, _result, _error_code) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(status, "PENDING", "the refusal is retried, not run");
        let (outcome, will_retry, attempt_error_code) =
            fetch_attempt_state(&broker, &task_id).await;
        assert_eq!(outcome, "FAILED");
        assert!(will_retry);
        assert_eq!(
            attempt_error_code.as_deref(),
            Some("WORKER_SERIALIZATION_ERROR")
        );
    }

    #[tokio::test]
    #[serial(timing)]
    async fn finalize_retryable_failure_requeues_and_skips_callback() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;

        let task_id = Uuid::new_v4();
        // Python's stored layout: retry_for lives inside retry_policy.
        // The retry is 60 s away, so the check of a future next_retry_at
        // holds when the finalize and the reads are slow.
        let task_options = serde_json::json!({
            "retry_policy": {
                "max_retries": 3,
                "intervals_seconds": [60, 60, 60],
                "backoff_strategy": "fixed",
                "jitter": false,
                "max_delay_seconds": null,
                "retry_for": ["RETRY_ME"]
            }
        })
        .to_string();
        insert_claimed_task(&pool, &task_id, "default", 0, 3, Some(&task_options)).await;

        run_finalize(&broker, test_task(retryable_failure), task_id).await;

        let (status, result, error_code) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(status, "PENDING");
        assert_eq!(result, None);
        assert_eq!(error_code, None);

        let retry_count: i32 =
            sql::query_scalar("SELECT retry_count FROM horsies_tasks WHERE id = $1")
                .bind(task_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(retry_count, 1);

        let next_retry_at: Option<chrono::DateTime<Utc>> =
            sql::query_scalar("SELECT next_retry_at FROM horsies_tasks WHERE id = $1")
                .bind(task_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(
            next_retry_at.is_some_and(|ts| ts > Utc::now()),
            "retry scheduling should persist a future next_retry_at"
        );

        let (outcome, will_retry, attempt_error_code) =
            fetch_attempt_state(&broker, &task_id).await;
        assert_eq!(outcome, "FAILED");
        assert!(will_retry);
        assert_eq!(attempt_error_code.as_deref(), Some("RETRY_ME"));
    }

    #[tokio::test]
    async fn finalize_non_retryable_failure_records_terminal_state() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;

        let task_id = Uuid::new_v4();
        insert_claimed_task(&pool, &task_id, "default", 0, 0, None).await;

        run_finalize(&broker, test_task(fatal_failure), task_id).await;

        let (status, result, error_code) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(status, "FAILED");
        assert_eq!(error_code.as_deref(), Some("FATAL"));
        let persisted: TaskResult<serde_json::Value> =
            serde_json::from_str(result.as_deref().unwrap()).unwrap();
        let persisted_error = persisted.unwrap_err();
        assert_eq!(
            persisted_error.error_code,
            TaskErrorCode::Custom(CustomCode::parse("FATAL").unwrap())
        );

        let (outcome, will_retry, attempt_error_code) =
            fetch_attempt_state(&broker, &task_id).await;
        assert_eq!(outcome, "FAILED");
        assert!(!will_retry);
        assert_eq!(attempt_error_code.as_deref(), Some("FATAL"));
    }

    #[tokio::test]
    async fn finalize_async_panic_records_terminal_failure() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;
        let task_error_code = OperationalCode::UnhandledException.to_string();

        let task_id = Uuid::new_v4();
        insert_claimed_task(&pool, &task_id, "default", 0, 0, None).await;

        run_finalize(&broker, test_task(panic_task), task_id).await;

        let (status, result, error_code) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(status, "FAILED");
        assert_eq!(error_code.as_deref(), Some(task_error_code.as_str()));

        let persisted: TaskResult<serde_json::Value> =
            serde_json::from_str(result.as_deref().unwrap()).unwrap();
        let persisted_error = persisted.unwrap_err();
        // #1402: the panic record of Python's unhandled exception, with
        // `panic` as the exception type and the module of the task.
        let message = persisted_error.message.clone().unwrap_or_default();
        assert!(
            message.starts_with("Unhandled exception in task ")
                && message.ends_with(": panic: task panicked before finalize"),
            "{message}"
        );
        assert_eq!(
            persisted_error.data_value(),
            Some(serde_json::json!({ "exception_type": "panic" }))
        );
        let record = persisted_error
            .exception
            .expect("a panic stores an exception record");
        assert_eq!(record.type_name, "panic");
        assert_eq!(record.module, module_path!());
        assert_eq!(record.message, "task panicked before finalize");
        assert_eq!(record.repr, "task panicked before finalize");
    }

    /// A database error during the failed-attempt write decides neither the
    /// retry nor the failure: phase 1 reports a phase-1 error and writes
    /// nothing, and the next try sends the same statement. Before, an error
    /// of the retry write fell through to the terminal failure write.
    #[tokio::test]
    async fn a_database_error_in_the_failed_attempt_write_decides_nothing() {
        let pool = test_pool().await;
        clean(&pool).await;

        let task_id = Uuid::new_v4();
        let task_options = serde_json::json!({
            "retry_policy": {
                "max_retries": 3,
                "intervals_seconds": [1, 1, 1],
                "backoff_strategy": "fixed",
                "jitter": false,
                "max_delay_seconds": null,
                "retry_for": ["RETRY_ME"]
            }
        })
        .to_string();
        insert_running_task(&pool, &task_id, "default", 0, 3, Some(&task_options)).await;

        let unreachable = unreachable_broker();

        let Err(err) = persist_terminal_state(
            &unreachable,
            &claimed_task(
                &task_id,
                "default",
                Some(task_options.as_str()),
                RetryFacts {
                    retry_count: 0,
                    max_retries: 3,
                },
            ),
            TaskResult::Err(TaskError::custom("RETRY_ME", "try again").unwrap()),
            "worker-1",
            &crate::core::config::payload::PayloadPolicy::default(),
        )
        .await
        else {
            panic!("an unreachable database must fail the failed-attempt write");
        };

        assert_eq!(err.stage, FinalizeStage::Phase1Persist);
        let (status, result, error_code) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(status, "RUNNING");
        assert_eq!(result, None);
        assert_eq!(error_code, None);
        assert_eq!(fetch_attempt_count(&pool, &task_id).await, 0);
    }

    #[tokio::test]
    async fn finalize_phase1_db_failure_leaves_task_running_for_reaper() {
        let pool = test_pool().await;
        clean(&pool).await;

        let task_id = Uuid::new_v4();
        insert_running_task(&pool, &task_id, "default", 0, 0, None).await;

        let unreachable = unreachable_broker();

        let Err(err) = persist_terminal_state(
            &unreachable,
            &claimed_task(
                &task_id,
                "default",
                None,
                RetryFacts {
                    retry_count: 0,
                    max_retries: 0,
                },
            ),
            TaskResult::Ok(br#""phase1-durable""#.to_vec()),
            "worker-1",
            &crate::core::config::payload::PayloadPolicy::default(),
        )
        .await
        else {
            panic!("an unreachable database must fail the phase-1 write");
        };

        assert_eq!(err.stage, FinalizeStage::Phase1Persist);
        assert!(err.retryable());

        let (status, result, error_code) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(status, "RUNNING");
        assert_eq!(result, None);
        assert_eq!(error_code, None);
    }

    #[tokio::test]
    async fn finalize_invalid_ok_payload_falls_back_to_serialization_failure() {
        let pool = test_pool().await;
        let broker = test_broker().await;
        clean(&pool).await;
        let ser_error_code = OperationalCode::WorkerSerializationError.to_string();

        let task_id = Uuid::new_v4();
        insert_claimed_task(&pool, &task_id, "default", 0, 0, None).await;

        run_finalize(
            &broker,
            RegisteredTask::Async {
                task: Arc::new(InvalidJsonTask),
                metadata: TaskMetadata::default(),
            },
            task_id,
        )
        .await;

        let (status, _, error_code) = fetch_task_state(&pool, &task_id).await;
        assert_eq!(status, "FAILED");
        assert_eq!(error_code.as_deref(), Some(ser_error_code.as_str()));

        let (outcome, will_retry, attempt_error_code) =
            fetch_attempt_state(&broker, &task_id).await;
        assert_eq!(outcome, "FAILED");
        assert!(!will_retry);
        assert_eq!(attempt_error_code.as_deref(), Some(ser_error_code.as_str()));
    }

    /// Capacity signals go only to the per-queue channel; workers no longer
    /// listen on task_new (parity with horsies PR #101 cafc9200). The payload
    /// is the constant `capacity` that the baseline functions also send.
    #[tokio::test]
    async fn capacity_wake_emits_queue_specific_signal_only() {
        let pool = test_pool().await;
        clean(&pool).await;

        let mut listener = TestListener::connect_with(&pool).await.unwrap();
        listener.listen("task_new").await.unwrap();
        listener.listen("task_queue_high-priority").await.unwrap();

        let core_pool = crate::broker::pools::core_pool_for_test_url(pool.url());
        send_phase2_wake(
            &core_pool,
            crate::broker::core_rows::StatementLog::Off,
            &capacity_wake("high-priority"),
        )
        .await
        .expect("send the capacity wake");

        let first = tokio::time::timeout(Duration::from_secs(2), listener.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (first.channel().to_owned(), first.payload().to_owned()),
            ("task_queue_high-priority".to_owned(), "capacity".to_owned()),
        );

        // No second signal: task_new must not be emitted.
        let second = tokio::time::timeout(Duration::from_millis(500), listener.recv()).await;
        assert!(
            second.is_err(),
            "capacity signal must not be emitted on task_new"
        );
    }

    /// A capacity wake that the database refuses is an error, never dropped
    /// (#722): a closed pool answers `PoolClosed`, and nothing was sent.
    #[tokio::test]
    async fn capacity_wake_on_a_closed_pool_is_an_error() {
        let pool = test_pool().await;
        let core_pool = crate::broker::pools::core_pool_for_test_url(pool.url());
        core_pool.close();
        let sent = send_phase2_wake(
            &core_pool,
            crate::broker::core_rows::StatementLog::Off,
            &capacity_wake("default"),
        )
        .await;
        assert!(
            matches!(
                sent,
                Err(crate::db::StatementFailure::NotSent {
                    cause: crate::db::NotSentCause::Checkout(
                        crate::db::CheckoutFailure::PoolClosed { .. }
                    ),
                    ..
                })
            ),
            "{sent:?}"
        );
    }

    /// A database of its own, migrated without the install's family record,
    /// for a worker start. Dropped with `FreshDatabase::drop`.
    struct FreshDatabase {
        pool: TestPool,
        database: crate::test_support::TestDatabase,
        /// The URL of the migrated database of this test
        /// (`migrated_database_url`), for the worker's config only: the
        /// worker reaches this database through `pool`.
        config_url: String,
    }

    impl FreshDatabase {
        /// A copy of the installed test template (`crate::test_support`)
        /// with its family row removed.
        async fn create() -> Self {
            let config_url = crate::test_support::migrated_database_url().await;
            let database = crate::test_support::TestDatabase::create().await;
            let pool = TestPoolOptions::new()
                .max_connections(8)
                .connect(database.url())
                .await
                .expect("connect start test database");
            // The template holds this client's family row; a start test
            // records the family it needs itself.
            sql::query("DELETE FROM horsies_client_family")
                .execute(&pool)
                .await
                .expect("remove the family row of the install");
            Self {
                pool,
                database,
                config_url,
            }
        }

        async fn record_family(&self, family: &str) {
            sql::query(
                "INSERT INTO horsies_client_family (only_row, family, recorded_at)
                 VALUES (TRUE, $1, NOW())",
            )
            .bind(family)
            .execute(&self.pool)
            .await
            .expect("record a client family");
        }

        async fn drop(self) {
            self.pool.close().await;
            self.database.drop().await;
        }
    }

    /// A worker on `broker` that retries a failed start at most once.
    fn start_test_worker(broker: PostgresBroker, config_url: String) -> Worker {
        worker_with_config(broker, test_app_config(config_url))
    }

    fn worker_with_config(broker: PostgresBroker, app_config: AppConfig) -> Worker {
        worker_of_one_idle_child(Arc::new(broker), app_config, WorkerConfig::default())
    }

    /// The app config of the start tests: no `claim_lease_ms`, one start
    /// attempt.
    fn test_app_config(config_url: String) -> AppConfig {
        use crate::core::config::{PostgresConfig, QueueMode, WorkerResilienceConfig};

        AppConfig {
            database_outage_tolerance: crate::OutageTolerance::none(),
            idempotency_key_horizon: crate::test_support::TEST_KEY_HORIZON,
            payload: crate::core::config::payload::PayloadPolicy::default(),
            queue_mode: QueueMode::Default,
            custom_queues: None,
            database: PostgresConfig {
                database_url: config_url,
                session_database: crate::core::config::SessionDatabase::SameAsDatabaseUrl,
                pgbouncer_transaction_mode: false,
                pool_pre_ping: true,
                worker_pool_pre_ping: false,
                pool_size: 30,
                max_overflow: 30,
                retain_rerun_input_default: false,
                pool_timeout_seconds: 30,
                pool_recycle: crate::manifest::PoolRecycle::after_seconds(1800),
                echo: false,
                tcp_keepalives: Default::default(),
                tcp_user_timeout: Default::default(),
            },
            cluster_wide_cap: crate::core::config::ClusterCapSetting::NoClusterCap,
            prefetch_buffer: 0,
            claim_lease_ms: None,
            max_claim_renew_age_ms: 180_000,
            recovery: RecoveryConfig::default(),
            retention: crate::core::RetentionConfig::default(),
            resilience: WorkerResilienceConfig {
                database_retry_initial_ms: 100,
                database_retry_max_ms: 100,
                database_retry_max_attempts: 1,
                notify_poll_interval_ms: 100,
            },
            worker_profiles: std::collections::BTreeMap::new(),
            schedule: None,
            resend_on_transient_error: false,
            app_databases: crate::core::config::app_databases::AppDatabases::none(),
        }
    }

    /// One PENDING task on the default queue; a claim loop would take it.
    async fn insert_pending_task(pool: &TestPool) -> Uuid {
        let task_id = Uuid::new_v4();
        sql::query(
            "INSERT INTO horsies_tasks (
                 id, task_name, queue_name, priority, input, task_options, execution,
                 retention_class_key, sent_at, created_at,
                 command_fingerprint_version, command_fingerprint, idempotency_key_digest,
                 status, enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at,
                 started_at, finalizing_at, finalizing_by_worker_id,
                 worker_pid, worker_hostname, worker_process_name,
                 retry_count, max_retries, next_retry_at, good_until, task_origin,
                 updated_at, retain_rerun_input, rerun_of_task_id, rerun_root_task_id
             ) VALUES (
                 $1, 'start_test', 'default', 100, '{}', NULL, 'ISOLATED',
                 'forever', NOW(), NOW(),
                 1, decode(repeat('00', 32), 'hex'), NULL,
                 'PENDING', NOW(), NULL, NULL, NULL,
                 NULL, NULL, NULL,
                 NULL, NULL, NULL,
                 0, 0, NULL, NULL, 'PLAIN',
                 NOW(), FALSE, NULL, NULL
             )",
        )
        .bind(task_id)
        .execute(pool)
        .await
        .expect("insert a pending task");
        task_id
    }

    /// What a started worker writes: catalog leaves and retention classes
    /// (startup coverage), worker states (state loop), heartbeats (beat
    /// writers), and the claim of the PENDING task (claim loop).
    #[derive(Debug, PartialEq, Eq)]
    struct StartFacts {
        catalog_leaves: i64,
        retention_classes: i64,
        worker_states: i64,
        heartbeats: i64,
        pending_status: String,
        pending_claimed_by: Option<String>,
    }

    async fn start_facts(pool: &TestPool, pending: Uuid) -> StartFacts {
        use crate::core::history::names::{LEAF_CATALOG, RETENTION_CLASSES};

        let (catalog_leaves, retention_classes, worker_states, heartbeats): (i64, i64, i64, i64) =
            sql::query_as(&format!(
                "SELECT (SELECT count(*) FROM {LEAF_CATALOG}),
                        (SELECT count(*) FROM {RETENTION_CLASSES}),
                        (SELECT count(*) FROM horsies_worker_states),
                        (SELECT count(*) FROM horsies_heartbeats)"
            ))
            .fetch_one(pool)
            .await
            .expect("read start facts");
        let (pending_status, pending_claimed_by): (String, Option<String>) =
            sql::query_as("SELECT status, claimed_by_worker_id FROM horsies_tasks WHERE id = $1")
                .bind(pending)
                .fetch_one(pool)
                .await
                .expect("read the pending task");
        StartFacts {
            catalog_leaves,
            retention_classes,
            worker_states,
            heartbeats,
            pending_status,
            pending_claimed_by,
        }
    }

    /// Run the worker; its start must fail and `run` must return.
    async fn refused_run(worker: &Worker) -> WorkerError {
        tokio::time::timeout(Duration::from_secs(30), worker.run())
            .await
            .expect("a refused start returns from run")
            .expect_err("the start must be refused")
    }

    /// With the install on, a database of the Python family fails the schema
    /// step: no coverage, no runtime loop, no claim.
    #[tokio::test]
    async fn a_start_refused_at_the_schema_step_writes_nothing_later() {
        use crate::broker::client_family::{ClientFamily, RecordedFamily};
        use crate::broker::BrokerError;

        let database = FreshDatabase::create().await;
        database.record_family("PYTHON").await;
        let pending = insert_pending_task(&database.pool).await;
        let before = start_facts(&database.pool, pending).await;
        let worker = start_test_worker(
            PostgresBroker::from_test_url(database.pool.url(), crate::ClientFamily::Rust),
            database.config_url.clone(),
        );

        let error = refused_run(&worker).await;

        assert!(matches!(
            error,
            WorkerError::Broker(BrokerError::ClientFamilyMismatch {
                stored: RecordedFamily::Recorded(ClientFamily::Python),
                own: ClientFamily::Rust,
            })
        ));
        assert_eq!(start_facts(&database.pool, pending).await, before);
        drop(worker);
        database.drop().await;
    }

    /// With the install off, a database with no family row and one of the
    /// Python family fail the family step: no coverage, no runtime loop, no
    /// claim. Both refusals are not retryable.
    #[tokio::test]
    async fn a_start_refused_at_the_family_step_writes_nothing_later() {
        use crate::broker::client_family::{ClientFamily, RecordedFamily};
        use crate::broker::BrokerError;

        let database = FreshDatabase::create().await;
        let pending = insert_pending_task(&database.pool).await;
        let before = start_facts(&database.pool, pending).await;

        let worker = start_test_worker(
            PostgresBroker::from_test_url_observe_only(
                database.pool.url(),
                crate::ClientFamily::Rust,
            ),
            database.config_url.clone(),
        );
        let not_recorded = refused_run(&worker).await;
        assert!(matches!(
            not_recorded,
            WorkerError::Broker(BrokerError::ClientFamilyMismatch {
                stored: RecordedFamily::NotRecorded,
                own: ClientFamily::Rust,
            })
        ));
        assert!(!not_recorded.is_retryable());
        assert_eq!(start_facts(&database.pool, pending).await, before);
        drop(worker);

        database.record_family("PYTHON").await;
        let worker = start_test_worker(
            PostgresBroker::from_test_url_observe_only(
                database.pool.url(),
                crate::ClientFamily::Rust,
            ),
            database.config_url.clone(),
        );
        let python = refused_run(&worker).await;
        assert!(matches!(
            python,
            WorkerError::Broker(BrokerError::ClientFamilyMismatch {
                stored: RecordedFamily::Recorded(ClientFamily::Python),
                own: ClientFamily::Rust,
            })
        ));
        assert!(!python.is_retryable());
        assert_eq!(start_facts(&database.pool, pending).await, before);
        drop(worker);
        database.drop().await;
    }

    /// The first words of the info line of a start that waits for the
    /// coverage gate ([`StartRetryCause::log_retry`]).
    const GATE_WAIT_LINE: &str = "Worker start waits for the partition coverage gate";

    /// Takes the coverage gate in the transaction of `holder`, as the gated
    /// pass of another process does. The gate is held until the transaction
    /// ends.
    async fn hold_coverage_gate(holder: &mut sql::TestTransaction<'_>) {
        let held: bool = sql::query_scalar(
            "SELECT pg_try_advisory_xact_lock(
                 hashtextextended('horsies:partition-coverage:v1', 1601)
             )",
        )
        .fetch_one(&mut **holder)
        .await
        .expect("hold the coverage gate");
        assert!(held, "the coverage gate is free before the test holds it");
    }

    /// Takes the creation locks of the heartbeat leaves of the current UTC
    /// hour and of the next one in the transaction of `holder`, so a leaf
    /// creation for either hour answers `Busy` while the transaction lasts.
    /// The next hour keeps the test valid when the hour turns during it.
    async fn hold_current_heartbeat_leaf_locks(holder: &mut sql::TestTransaction<'_>) {
        use crate::core::history::names::{HEARTBEAT_CLASS_KEY, LEAF_LOCK_KEY_FUNCTION};
        use chrono::{Duration as ChronoDuration, Timelike};

        let now: chrono::DateTime<Utc> = sql::query_scalar("SELECT statement_timestamp()")
            .fetch_one(&mut **holder)
            .await
            .expect("read the database time");
        let hour = now
            .with_minute(0)
            .and_then(|value| value.with_second(0))
            .and_then(|value| value.with_nanosecond(0))
            .expect("truncate to the hour");
        for lower in [hour, hour + ChronoDuration::hours(1)] {
            sql::query(&format!(
                "SELECT pg_advisory_xact_lock({LEAF_LOCK_KEY_FUNCTION}($1, $2))"
            ))
            .bind(HEARTBEAT_CLASS_KEY)
            .bind(lower)
            .execute(&mut **holder)
            .await
            .expect("hold the creation lock of a current heartbeat leaf");
        }
    }

    /// The info line of a start that waits for a busy heartbeat leaf.
    const HEARTBEAT_LEAF_WAIT_LINE: &str = "Worker start waits for the heartbeat leaf";

    /// A start whose current heartbeat leaves another session keeps locked
    /// through the whole retry budget, with no current heartbeat leaf, ends
    /// with `WorkerError::HeartbeatLeafBusy`, retryable: the leaf creation
    /// answers `Busy` on each try, which can clear, so the start retried it
    /// (one info line per wait) and did not refuse it as a config error. No
    /// runtime loop starts: no worker state, no heartbeat, no claim.
    #[tokio::test]
    async fn a_start_whose_heartbeat_leaf_stays_busy_past_the_budget_ends_retryable() {
        let database = FreshDatabase::create().await;
        database.record_family("RUST").await;
        let pending = insert_pending_task(&database.pool).await;
        let mut holder = database.pool.begin().await.expect("begin leaf lock holder");
        hold_current_heartbeat_leaf_locks(&mut holder).await;
        let before = start_facts(&database.pool, pending).await;
        let worker = start_test_worker(
            PostgresBroker::from_test_url(database.pool.url(), crate::ClientFamily::Rust),
            database.config_url.clone(),
        );
        let capture = crate::test_support::LogCapture::new();
        let guard = capture.set_default();

        let error = refused_run(&worker).await;
        drop(guard);

        let WorkerError::HeartbeatLeafBusy {
            leaf_name,
            attempts,
            ..
        } = &error
        else {
            panic!("a heartbeat leaf busy past the budget is HeartbeatLeafBusy: {error:?}");
        };
        assert!(leaf_name.starts_with("horsies_heartbeats_"), "{leaf_name}");
        // `test_app_config`: one retry.
        assert_eq!(*attempts, 2);
        assert!(error.is_retryable());
        let message = error.to_string();
        assert_eq!(
            crate::worker::run_end::run_end_of(
                Err(error),
                crate::worker::run_end::RunPhase::Starting
            ),
            crate::worker::run_end::WorkerRunEnd::BootFailed {
                cause: crate::worker::run_end::WorkerBootCause::DatabaseUnavailable,
                message,
            },
        );
        assert_eq!(
            capture
                .lines_starting(tracing::Level::INFO, HEARTBEAT_LEAF_WAIT_LINE)
                .len(),
            1,
            "{:?}",
            capture.events()
        );
        let after = start_facts(&database.pool, pending).await;
        assert_eq!(after.worker_states, before.worker_states);
        assert_eq!(after.heartbeats, before.heartbeats);
        assert_eq!(after.pending_status, "PENDING");
        assert_eq!(after.pending_claimed_by, None);
        holder.rollback().await.expect("release the leaf locks");
        drop(worker);
        database.drop().await;
    }

    /// A start that finds the current heartbeat leaves locked by another
    /// session, with no current heartbeat leaf, waits with the resilience
    /// backoff and logs one info line that names the leaf. The other session
    /// then releases the locks; the next attempt creates the leaf, and the
    /// start ends `Started` with no error line.
    #[tokio::test]
    #[serial(timing)]
    async fn a_start_that_finds_the_heartbeat_leaf_busy_starts_once_the_lock_is_released() {
        use crate::core::config::WorkerResilienceConfig;

        let database = FreshDatabase::create().await;
        database.record_family("RUST").await;
        let mut holder = database.pool.begin().await.expect("begin leaf lock holder");
        hold_current_heartbeat_leaf_locks(&mut holder).await;
        let worker = worker_with_config(
            PostgresBroker::from_test_url(database.pool.url(), crate::ClientFamily::Rust),
            AppConfig {
                // A wait of at least 0.75 s gives the release time to land
                // before the second attempt.
                resilience: WorkerResilienceConfig {
                    database_retry_initial_ms: 1_000,
                    database_retry_max_ms: 1_000,
                    database_retry_max_attempts: 3,
                    notify_poll_interval_ms: 100,
                },
                ..test_app_config(database.config_url.clone())
            },
        );
        let capture = crate::test_support::LogCapture::new();
        let guard = capture.set_default();
        let release_after_the_first_wait = async {
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            while capture
                .lines_starting(tracing::Level::INFO, HEARTBEAT_LEAF_WAIT_LINE)
                .is_empty()
            {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the start did not wait for the heartbeat leaf"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            holder.rollback().await.expect("release the leaf locks");
        };

        let (started, ()) = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(
                worker.start_database_with_resilience(),
                release_after_the_first_wait
            )
        })
        .await
        .expect("the start ends within the bound");
        drop(guard);

        assert_eq!(
            started.expect("the start ends without an error"),
            StartOutcome::Started
        );
        let waits = capture.lines_starting(tracing::Level::INFO, HEARTBEAT_LEAF_WAIT_LINE);
        assert_eq!(waits.len(), 1, "{waits:?}");
        assert!(
            waits[0].message.contains("heartbeat_leaf_busy"),
            "{waits:?}"
        );
        assert!(
            capture
                .lines_starting(tracing::Level::ERROR, "Worker start failed")
                .is_empty(),
            "{:?}",
            capture.events()
        );
        drop(worker);
        database.drop().await;
    }

    /// Takes the install lock in the transaction of `holder`, as another
    /// installer does. The lock is held until the transaction ends.
    async fn hold_install_lock(holder: &mut sql::TestTransaction<'_>) {
        let held: bool = sql::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
            .bind(crate::broker::migrations::install_lock_key())
            .fetch_one(&mut **holder)
            .await
            .expect("hold the install lock");
        assert!(held, "the install lock is free before the test holds it");
    }

    /// The client family recorded in `pool`, `None` when no row exists.
    async fn recorded_family(pool: &TestPool) -> Option<String> {
        sql::query_scalar("SELECT family FROM horsies_client_family")
            .fetch_optional(pool)
            .await
            .expect("read the family row")
    }

    /// The schema install of a start has no bound of the start: an install
    /// that waits for the install lock longer than the bound of the start
    /// checks still completes its attempt. The database has no family row,
    /// so the install takes the install lock to write it; another session
    /// holds that lock for five times the check bound. The attempt waits,
    /// writes the family row, and is `Ready`.
    #[tokio::test]
    async fn the_schema_install_of_a_start_is_not_cut_at_the_start_check_bound() {
        let database = FreshDatabase::create().await;
        let mut holder = database
            .pool
            .begin()
            .await
            .expect("begin install lock holder");
        hold_install_lock(&mut holder).await;
        let worker = start_test_worker(
            PostgresBroker::from_test_url(database.pool.url(), crate::ClientFamily::Rust),
            database.config_url.clone(),
        );
        let check_bound = Duration::from_millis(200);
        let release_after_the_bound = async {
            tokio::time::sleep(check_bound * 5).await;
            holder.rollback().await.expect("release the install lock");
        };

        let (started, ()) = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(worker.start_database(check_bound), release_after_the_bound)
        })
        .await
        .expect("the attempt ends within the bound of the test");

        assert_eq!(
            started.expect("the install waits for the lock and is not cut"),
            DatabaseStart::Ready
        );
        assert_eq!(
            recorded_family(&database.pool).await.as_deref(),
            Some("RUST")
        );
        drop(worker);
        database.drop().await;
    }

    /// A stop request during an attempt of the start ends the start
    /// `StopRequested` at once: here the install waits for the install lock
    /// that another session holds. The cut install wrote nothing: no family
    /// row.
    #[tokio::test]
    async fn a_stop_during_a_start_attempt_ends_the_start() {
        let database = FreshDatabase::create().await;
        let mut holder = database
            .pool
            .begin()
            .await
            .expect("begin install lock holder");
        hold_install_lock(&mut holder).await;
        let worker = start_test_worker(
            PostgresBroker::from_test_url(database.pool.url(), crate::ClientFamily::Rust),
            database.config_url.clone(),
        );
        let stop_after_the_attempt_began = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            worker.request_stop();
        };

        let (started, ()) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(
                worker.start_database_with_resilience(),
                stop_after_the_attempt_began
            )
        })
        .await
        .expect("the stop ends the attempt before the install lock frees");

        assert_eq!(
            started.expect("a stop ends the start without an error"),
            StartOutcome::StopRequested
        );
        assert_eq!(recorded_family(&database.pool).await, None);
        holder.rollback().await.expect("release the install lock");
        drop(worker);
        database.drop().await;
    }

    /// A start that finds the coverage gate held by another session, with
    /// no current heartbeat leaf, waits with the resilience backoff and logs
    /// one info line that names the cause. The other session then releases
    /// the gate; the next attempt takes it, creates the current heartbeat
    /// leaf, and the start ends `Started` with no error line.
    #[tokio::test]
    #[serial(timing)]
    async fn a_start_that_finds_the_coverage_gate_held_starts_once_the_gate_is_released() {
        use crate::core::config::WorkerResilienceConfig;
        use crate::core::history::names::{HEARTBEAT_CLASS_KEY, LEAF_CATALOG};

        let database = FreshDatabase::create().await;
        database.record_family("RUST").await;
        let mut holder = database.pool.begin().await.expect("begin gate holder");
        hold_coverage_gate(&mut holder).await;
        let worker = worker_with_config(
            PostgresBroker::from_test_url(database.pool.url(), crate::ClientFamily::Rust),
            AppConfig {
                // A wait of at least 0.75 s gives the release time to land
                // before the second attempt.
                resilience: WorkerResilienceConfig {
                    database_retry_initial_ms: 1_000,
                    database_retry_max_ms: 1_000,
                    database_retry_max_attempts: 3,
                    notify_poll_interval_ms: 100,
                },
                ..test_app_config(database.config_url.clone())
            },
        );
        let capture = crate::test_support::LogCapture::new();
        let guard = capture.set_default();
        let release_after_the_first_wait = async {
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            while capture
                .lines_starting(tracing::Level::INFO, GATE_WAIT_LINE)
                .is_empty()
            {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the start did not wait for the gate"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            holder.rollback().await.expect("release the coverage gate");
        };

        let (started, ()) = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(
                worker.start_database_with_resilience(),
                release_after_the_first_wait
            )
        })
        .await
        .expect("the start ends within the bound");
        drop(guard);

        assert_eq!(
            started.expect("the start ends without an error"),
            StartOutcome::Started
        );
        let waits = capture.lines_starting(tracing::Level::INFO, GATE_WAIT_LINE);
        assert_eq!(waits.len(), 1, "{waits:?}");
        assert!(
            waits[0]
                .message
                .contains("another process creates the history partitions"),
            "{waits:?}"
        );
        assert!(
            capture
                .lines_starting(tracing::Level::ERROR, "Worker start failed")
                .is_empty(),
            "{:?}",
            capture.events()
        );
        let current_heartbeat_leaves: i64 = sql::query_scalar(&format!(
            "SELECT count(*) FROM {LEAF_CATALOG}
             WHERE class_key = $1
               AND lower_anchor <= statement_timestamp()
               AND upper_anchor > statement_timestamp()"
        ))
        .bind(HEARTBEAT_CLASS_KEY)
        .fetch_one(&database.pool)
        .await
        .expect("read the current heartbeat leaf");
        assert_eq!(current_heartbeat_leaves, 1);
        drop(worker);
        database.drop().await;
    }

    /// A start whose coverage gate another session holds through the whole
    /// retry budget, with no current heartbeat leaf, is refused with
    /// `WorkerError::CoverageGateBusy`: the error names the busy gate, the
    /// time waited and the attempts. Each retry wait logs one info line. No
    /// coverage, no runtime loop, no claim.
    #[tokio::test]
    async fn a_start_whose_coverage_gate_stays_held_past_the_budget_is_refused() {
        let database = FreshDatabase::create().await;
        database.record_family("RUST").await;
        let pending = insert_pending_task(&database.pool).await;
        let mut holder = database.pool.begin().await.expect("begin gate holder");
        hold_coverage_gate(&mut holder).await;
        let before = start_facts(&database.pool, pending).await;
        let worker = start_test_worker(
            PostgresBroker::from_test_url(database.pool.url(), crate::ClientFamily::Rust),
            database.config_url.clone(),
        );
        let capture = crate::test_support::LogCapture::new();
        let guard = capture.set_default();
        let run_started = std::time::Instant::now();

        let error = refused_run(&worker).await;
        let run_took = run_started.elapsed();
        drop(guard);

        let WorkerError::CoverageGateBusy { waited, attempts } = &error else {
            panic!("a gate held past the budget is CoverageGateBusy: {error:?}");
        };
        // `test_app_config`: one retry, after a wait of at least 0.1 s.
        assert_eq!(*attempts, 2);
        assert!(
            *waited >= Duration::from_millis(100) && *waited <= run_took,
            "{waited:?} of {run_took:?}"
        );
        let message = error.to_string();
        assert!(
            message.contains("partition coverage gate (coverage_gate_busy)")
                && message.contains(&format!("waited {} ms over 2 attempts", waited.as_millis())),
            "{message}"
        );
        assert!(error.is_retryable());
        assert_eq!(
            capture
                .lines_starting(tracing::Level::INFO, GATE_WAIT_LINE)
                .len(),
            1
        );
        assert_eq!(
            capture
                .lines_starting(
                    tracing::Level::ERROR,
                    "Worker start failed after 2 attempts: the partition coverage gate"
                )
                .len(),
            1,
            "{:?}",
            capture.events()
        );
        assert_eq!(start_facts(&database.pool, pending).await, before);
        holder.rollback().await.expect("release the coverage gate");
        drop(worker);
        database.drop().await;
    }

    /// The startup coverage runs on the core pools of a broker with a
    /// separate session URL: the database start completes.
    #[tokio::test]
    async fn startup_coverage_runs_on_the_session_pool() {
        use crate::core::config::PostgresConfig;

        let main_url = crate::test_support::migrated_database_url().await;
        let separator = if main_url.contains('?') { '&' } else { '?' };
        let session_url = format!("{main_url}{separator}application_name=start_session");
        let broker = PostgresBroker::connect_with(
            &PostgresConfig {
                database_url: main_url.clone(),
                session_database: crate::core::config::SessionDatabase::Separate {
                    url: session_url,
                },
                pgbouncer_transaction_mode: false,
                pool_pre_ping: true,
                worker_pool_pre_ping: false,
                pool_size: 30,
                max_overflow: 30,
                retain_rerun_input_default: false,
                pool_timeout_seconds: 30,
                pool_recycle: crate::manifest::PoolRecycle::after_seconds(1800),
                echo: false,
                tcp_keepalives: Default::default(),
                tcp_user_timeout: Default::default(),
            },
            crate::ClientFamily::Rust,
        )
        .await
        .expect("connect broker with a separate session pool");
        let worker = start_test_worker(broker, main_url);

        let started = worker
            .start_database(START_CHECK_TIMEOUT)
            .await
            .expect("the database start uses only the session pool");
        assert_eq!(started, DatabaseStart::Ready);
    }

    /// The URL of database `database` on the server of `url`.
    fn database_url_for(url: &str, database: &str) -> String {
        let (address, query) = match url.split_once('?') {
            Some((address, query)) => (address, Some(query)),
            None => (url, None),
        };
        let (server, _) = address
            .rsplit_once('/')
            .expect("a test database URL names its database after the last slash");
        match query {
            Some(query) => format!("{server}/{database}?{query}"),
            None => format!("{server}/{database}"),
        }
    }

    /// `url` with `application_name` set, so a trigger can tell its sessions.
    fn with_application_name(url: &str, name: &str) -> String {
        let separator = if url.contains('?') { '&' } else { '?' };
        format!("{url}{separator}application_name={name}")
    }

    /// A CLAIMED task of `worker_id` on the default queue, claimed now, whose
    /// lease ends in ten seconds.
    async fn insert_task_claimed_by(pool: &TestPool, worker_id: &str) -> Uuid {
        let task_id = Uuid::new_v4();
        sql::query(
            "INSERT INTO horsies_tasks (
                 id, task_name, queue_name, priority, input, task_options, execution,
                 retention_class_key, sent_at, created_at,
                 command_fingerprint_version, command_fingerprint, idempotency_key_digest,
                 status, enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at,
                 started_at, finalizing_at, finalizing_by_worker_id,
                 worker_pid, worker_hostname, worker_process_name,
                 retry_count, max_retries, next_retry_at, good_until, task_origin,
                 updated_at, retain_rerun_input, rerun_of_task_id, rerun_root_task_id
             ) VALUES (
                 $1, 'start_test', 'default', 100, '{}', NULL, 'ISOLATED',
                 'forever', NOW(), NOW(),
                 1, decode(repeat('00', 32), 'hex'), NULL,
                 'CLAIMED', NOW(), NOW(), $2, NOW() + interval '10 seconds',
                 NULL, NULL, NULL,
                 NULL, NULL, NULL,
                 0, 0, NULL, NULL, 'PLAIN',
                 NOW(), FALSE, NULL, NULL
             )",
        )
        .bind(task_id)
        .bind(worker_id)
        .execute(pool)
        .await
        .expect("insert a claimed task");
        task_id
    }

    /// With `claim_lease_ms` not set, the claim of a PENDING task and the
    /// claimer's renewal of a held claim both write the default lease. A
    /// trigger logs every lease written on a CLAIMED row.
    #[tokio::test]
    async fn claims_and_renewals_write_the_default_lease() {
        let database = FreshDatabase::create().await;
        database.record_family("RUST").await;
        sql::raw_sql(
            "CREATE TABLE test_claim_lease_log (task_id uuid NOT NULL, lease interval NOT NULL);
             CREATE FUNCTION test_log_claim_lease() RETURNS trigger LANGUAGE plpgsql AS $body$
             BEGIN
                 IF NEW.status = 'CLAIMED' AND NEW.claim_expires_at IS NOT NULL THEN
                     INSERT INTO test_claim_lease_log
                     VALUES (NEW.id, NEW.claim_expires_at - now());
                 END IF;
                 RETURN NULL;
             END
             $body$;
             CREATE TRIGGER test_log_claim_lease AFTER UPDATE ON horsies_tasks
                 FOR EACH ROW EXECUTE FUNCTION test_log_claim_lease();",
        )
        .execute(&database.pool)
        .await
        .expect("install the lease log");
        // The worker writes its plain successes on the worker pool and
        // claims on the wakes of its listener: a broker of a worker.
        let worker_url = database_url_for(&database.config_url, database.database.name());
        let broker = PostgresBroker::connect_worker_with(
            &test_app_config(worker_url.clone()).database,
            crate::ClientFamily::Rust,
        )
        .await
        .expect("connect the broker of a worker");
        // Two isolated children: the held claim counts in the isolated
        // budget (`horsies_claim_in_flight`) and fills one slot; the claim
        // of the pending task takes the other.
        let worker = worker_of_idle_children(
            Arc::new(broker),
            test_app_config(worker_url),
            WorkerConfig::default(),
            2,
        );
        let pending = insert_pending_task(&database.pool).await;
        let held = insert_task_claimed_by(&database.pool, worker.worker_id()).await;
        let cancel = worker.cancel_token();
        let run = tokio::spawn(async move { worker.run().await });

        let lease_seconds = |task_id: Uuid| {
            let pool = database.pool.clone();
            async move {
                sql::query_scalar::<f64>(
                    "SELECT EXTRACT(EPOCH FROM lease)::float8 FROM test_claim_lease_log
                     WHERE task_id = $1",
                )
                .bind(task_id)
                .fetch_all(&pool)
                .await
                .expect("read the lease log")
            }
        };
        let (claimed, renewed) = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let claimed = lease_seconds(pending).await;
                let renewed = lease_seconds(held).await;
                if !claimed.is_empty() && !renewed.is_empty() {
                    break (claimed, renewed);
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the worker claims the pending task and renews the held claim");
        cancel.cancel();
        let _stopped = tokio::time::timeout(Duration::from_secs(30), run)
            .await
            .expect("the worker stops after cancel")
            .expect("run task join");

        let default_seconds = f64::from(crate::core::defaults::DEFAULT_CLAIM_LEASE_MS) / 1000.0;
        for lease in claimed.iter().chain(renewed.iter()) {
            assert!(
                (default_seconds - 5.0..=default_seconds + 1.0).contains(lease),
                "lease {lease}s is not the default {default_seconds}s"
            );
        }
        database.drop().await;
    }

    /// Python `test_worker_helpers.py::TestRunForever::test_retryable_error_backoff_and_retry`:
    /// a claim pass that fails with an error that can clear is logged, the
    /// loop backs off, and it claims again. The failure comes from the
    /// database: a trigger refuses the first claim of a PENDING row with
    /// SQLSTATE 40001 (`serialization_failure`, class 40: may clear); a
    /// sequence counts the claims, since `nextval` is not rolled back with
    /// the refused statement.
    ///
    /// A log table holds each claim that committed: its row is written by
    /// an AFTER trigger in the transaction of the claim, so the refused
    /// claim writes none. The claim after the backoff is read from the log
    /// while the worker runs. The row's status cannot show it: an idle child
    /// ends at its run frame, and the crash end returns the CLAIMED row to
    /// the queue (`ClaimedRowRule::Release`), at the stop at the latest.
    #[tokio::test]
    async fn a_claim_error_that_can_clear_backs_off_and_the_loop_claims_again() {
        let database = FreshDatabase::create().await;
        database.record_family("RUST").await;
        sql::raw_sql(
            "CREATE SEQUENCE test_claim_tries;
             CREATE FUNCTION test_refuse_first_claim() RETURNS trigger LANGUAGE plpgsql AS $body$
             BEGIN
                 IF nextval('test_claim_tries') = 1 THEN
                     RAISE EXCEPTION 'a serialization failure for the test'
                         USING ERRCODE = 'serialization_failure';
                 END IF;
                 RETURN NEW;
             END
             $body$;
             CREATE TRIGGER test_refuse_first_claim BEFORE UPDATE ON horsies_tasks
                 FOR EACH ROW WHEN (OLD.status = 'PENDING' AND NEW.status = 'CLAIMED')
                 EXECUTE FUNCTION test_refuse_first_claim();
             CREATE TABLE test_committed_claims (task_id uuid NOT NULL);
             CREATE FUNCTION test_log_committed_claim() RETURNS trigger LANGUAGE plpgsql AS $body$
             BEGIN
                 INSERT INTO test_committed_claims VALUES (NEW.id);
                 RETURN NULL;
             END
             $body$;
             CREATE TRIGGER test_log_committed_claim AFTER UPDATE ON horsies_tasks
                 FOR EACH ROW WHEN (OLD.status = 'PENDING' AND NEW.status = 'CLAIMED')
                 EXECUTE FUNCTION test_log_committed_claim();",
        )
        .execute(&database.pool)
        .await
        .expect("install the claim refusal");
        let worker_url = database_url_for(&database.config_url, database.database.name());
        let broker = PostgresBroker::connect_worker_with(
            &test_app_config(worker_url.clone()).database,
            crate::ClientFamily::Rust,
        )
        .await
        .expect("connect the broker of a worker");
        let worker = worker_of_idle_children(
            Arc::new(broker),
            test_app_config(worker_url),
            WorkerConfig::default(),
            1,
        );
        let pending = insert_pending_task(&database.pool).await;
        let capture = crate::test_support::LogCapture::new();
        let guard = capture.set_default();
        let cancel = worker.cancel_token();
        let run = tokio::spawn(async move { worker.run().await });

        let claim_tries = || {
            let pool = database.pool.clone();
            async move {
                sql::query_scalar::<i64>(
                    "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM test_claim_tries",
                )
                .fetch_one(&pool)
                .await
                .expect("read the claim count")
            }
        };
        let committed_claims = || {
            let pool = database.pool.clone();
            async move {
                sql::query_scalar::<i64>(
                    "SELECT count(*) FROM test_committed_claims WHERE task_id = $1",
                )
                .bind(pending)
                .fetch_one(&pool)
                .await
                .expect("read the committed claims")
            }
        };
        let claimed = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let claimed = committed_claims().await;
                if claimed >= 1 {
                    break claimed;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the loop claims again after the refused pass");
        let tries = claim_tries().await;
        cancel.cancel();
        let _stopped = tokio::time::timeout(Duration::from_secs(30), run)
            .await
            .expect("the worker stops after cancel")
            .expect("run task join");
        drop(guard);

        let retry_lines: Vec<String> = capture
            .events()
            .into_iter()
            .filter(|event| {
                event.level == tracing::Level::WARN
                    && event.message.starts_with("Worker loop error:")
                    && event.message.contains("Retrying in")
            })
            .map(|event| event.message)
            .collect();
        assert_eq!(retry_lines.len(), 1, "{retry_lines:?}");
        assert!(tries >= 2, "the claim was tried again: {tries}");
        assert!(
            claimed >= 1,
            "the claim after the backoff took the task: {claimed}"
        );
        database.drop().await;
    }

    /// The reaper's recovery statements run on the runtime pool and its
    /// partition maintenance on the session pool. Each pool has its own
    /// `application_name`; statement triggers log which session wrote.
    #[tokio::test]
    async fn the_reaper_recovers_on_the_runtime_pool_and_maintains_on_the_session_pool() {
        use crate::core::config::PostgresConfig;
        use crate::core::history::names::LEAF_CATALOG;

        let database = FreshDatabase::create().await;
        // The worker start records the family; the coverage pass writes
        // only into a database of the client's own family.
        database.record_family("RUST").await;
        sql::raw_sql(&format!(
            "CREATE TABLE test_pool_writes (relation_name text NOT NULL, application_name text NOT NULL);
             CREATE FUNCTION test_record_pool_write() RETURNS trigger LANGUAGE plpgsql AS $body$
             BEGIN
                 INSERT INTO test_pool_writes
                 VALUES (TG_TABLE_NAME, current_setting('application_name'));
                 RETURN NULL;
             END
             $body$;
             CREATE TRIGGER test_task_writes AFTER UPDATE ON horsies_tasks
                 FOR EACH STATEMENT EXECUTE FUNCTION test_record_pool_write();
             CREATE TRIGGER test_catalog_writes AFTER INSERT ON {LEAF_CATALOG}
                 FOR EACH STATEMENT EXECUTE FUNCTION test_record_pool_write();"
        ))
        .execute(&database.pool)
        .await
        .expect("install the pool write log");
        let database_url = database_url_for(&database.config_url, database.database.name());
        let broker = PostgresBroker::connect_with(
            &PostgresConfig {
                database_url: with_application_name(&database_url, "reaper_runtime"),
                session_database: crate::core::config::SessionDatabase::Separate {
                    url: with_application_name(&database_url, "reaper_session"),
                },
                pgbouncer_transaction_mode: false,
                pool_pre_ping: true,
                worker_pool_pre_ping: false,
                pool_size: 30,
                max_overflow: 30,
                retain_rerun_input_default: false,
                pool_timeout_seconds: 30,
                pool_recycle: crate::manifest::PoolRecycle::after_seconds(1800),
                echo: false,
                tcp_keepalives: Default::default(),
                tcp_user_timeout: Default::default(),
            },
            crate::ClientFamily::Rust,
        )
        .await
        .expect("connect a broker with two pools");
        let mut app_config = test_app_config(database.config_url.clone());
        app_config.recovery.requeue_stale_claimed = true;
        let worker = worker_with_config(broker, app_config);
        let health = new_reaper_health();

        let reaper = worker.spawn_reaper_loop(Arc::clone(&health));
        tokio::time::timeout(Duration::from_secs(30), async {
            while health.read().await.partition_coverage.is_none() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the reaper completes a pass with partition maintenance");
        worker.cancel_token().cancel();
        tokio::time::timeout(Duration::from_secs(30), reaper)
            .await
            .expect("the reaper stops after cancel")
            .expect("reaper join");

        let writes: Vec<(String, String)> =
            sql::query_as("SELECT relation_name, application_name FROM test_pool_writes")
                .fetch_all(&database.pool)
                .await
                .expect("read the pool write log");
        let sessions_of = |relation: &str| -> Vec<&str> {
            writes
                .iter()
                .filter(|(name, _)| name == relation)
                .map(|(_, application)| application.as_str())
                .collect()
        };
        let task_writers = sessions_of("horsies_tasks");
        let catalog_writers = sessions_of(LEAF_CATALOG);
        assert!(
            !task_writers.is_empty(),
            "the requeue step updates horsies_tasks"
        );
        assert!(
            task_writers.iter().all(|name| *name == "reaper_runtime"),
            "{writes:?}"
        );
        assert!(
            !catalog_writers.is_empty(),
            "partition maintenance creates leaves"
        );
        assert!(
            catalog_writers.iter().all(|name| *name == "reaper_session"),
            "{writes:?}"
        );
        drop(worker);
        database.drop().await;
    }
}

#[cfg(test)]
mod held_task_tests;

#[cfg(test)]
mod claim_config_tests;

#[cfg(test)]
mod live_worker_tests;

#[cfg(all(test, feature = "metrics-endpoint"))]
mod metrics_endpoint_tests;

#[cfg(test)]
mod start_tests;

#[cfg(test)]
mod end_hold_wake_tests;

#[cfg(test)]
mod liveness_refusal_tests;
