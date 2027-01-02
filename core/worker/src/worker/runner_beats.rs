//! Dedicated OS-thread worker beat writer and monotonic self-stop watchdog.
//!
//! Two OS threads isolate worker liveness from any stall on the main async
//! runtime or main database pool:
//!
//! 1. **Beat writer thread (`perennial-worker-beats`)**: runs its own
//!    current-thread Tokio runtime and dedicated single-connection beat pool
//!    ([`worker_beat_pool`]). Every `beat_interval`, it strictly increments the
//!    in-memory `beat_count` *before* sending `write_worker_beat`, records
//!    `last_committed_beat_sent_at` *only* after commit returns `Alive`,
//!    forwards updated seat-occupant leases to the registered [`LeaseSink`],
//!    triggers graceful drain on `drain_requested_at`, and immediately signals
//!    the watchdog on 0 rows (`DeclaredDead`).
//! 2. **Monotonic watchdog thread (`perennial-liveness-watchdog`)**: pure
//!    `std::thread` with zero Tokio dependency. Polls every `watch_interval`
//!    (default 100 ms) and wakes immediately on urgent signals. When
//!    `now - last_committed_beat_sent_at >= self_stop_after`, a host suspend
//!    jump pushes effective elapsed time to `self_stop_after`, the reaper
//!    declared this worker dead, the end path asked for the stop, or the beat
//!    writer thread died unexpectedly, the watchdog:
//!    1. Immediately closes [`LivenessGate`] so no new claim can start.
//!    2. Signals the beat writer to stop emitting lease frames.
//!    3. Invokes [`ChildKillHook`] (up to `child_kill_wait`).
//!    4. Invokes [`SelfStopHook`] (production default: [`ProcessExit::end`]
//!       with exit code `5`).

pub(crate) mod suspend;
mod wall_clock;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[cfg(any(test, feature = "test-support"))]
use crate::worker::liveness::LivenessGate;
use crate::worker::liveness::{
    compute_seat_occupant_lease, write_worker_beat, BeatError, BeatOutcome, EndPathStop,
    EndPathStopSeen, LivenessState, DEFAULT_WATCH_INTERVAL, SELF_STOPPED_BY_LIVENESS_EXIT_CODE,
};
use crate::worker::reconnect_flush::LockRegains;
use crate::worker::runner_beats::suspend::{SuspendObservation, SuspendWatch};
use crate::worker::runner_beats::wall_clock::{WallClockSeen, WallClockWatch};
use crate::worker::thread_dispatch::with_starter_dispatch;
use perennial_core_db::db::{
    parse_connection_url, CheckoutClass, ConnectPlan, ConnectPurpose, ConnectionAge,
    ConnectionEnvironment, CorePool, IdlePing, PoolPlan, PoolRole, PoolSizing, Reserve,
    StatementFailure, StatementProtocol, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::config::idle_close::IdleClose;
use perennial_core_model::core::worker_liveness::WorkerLivenessTiming;
use perennial_core_model::core::PostgresConfig;
use perennial_core_model::process_exit::ProcessExit;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::migrations::expected_schema_version;
use perennial_core_store::broker::pools::PoolSettingsError;
use perennial_core_store::broker::registries::WorkerRegistration;
use perennial_core_store::broker::schema_admission::SchemaStop;

/// The time that a beat needs to open its connections again: the longest first
/// checkout of its pools, which connect side by side. Pure.
fn beat_connect_bound(args: &BeatWriterArgs) -> Duration {
    let main = args.pool.connect_plan().first_checkout_bound();
    match &args.session_pool {
        Some(session) => main.max(session.connect_plan().first_checkout_bound()),
        None => main,
    }
}

const WRITER_THREAD_NAME: &str = "perennial-worker-beats";
const WATCHDOG_THREAD_NAME: &str = "perennial-liveness-watchdog";

/// Max blocking threads on the beat writer's private current-thread runtime
/// (for DNS lookup during reconnects).
const WRITER_MAX_BLOCKING_THREADS: usize = 2;

/// Initial retry delay after a failed beat write (clamped to `beat_interval`).
const BEAT_RETRY_FIRST_DELAY: Duration = Duration::from_millis(250);
/// Maximum exponential doublings for beat retries.
const BEAT_RETRY_DOUBLINGS_MAX: u32 = 5;
/// Upper cap on retry delay between failed beats (also capped by `beat_interval`).
const BEAT_RETRY_MAX_DELAY: Duration = Duration::from_secs(5);
/// Minimum interval between repeated beat-failure warning logs.
const BEAT_FAILURE_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// Builds the dedicated single-connection pool for the worker beat writer.
///
/// Connections open and drive on the beat writer's own current-thread Tokio
/// runtime (`CorePool::on_checkout_runtime`), completely isolated from the
/// worker's main pool and runtime.
pub fn worker_beat_pool(
    config: &PostgresConfig,
    environment: &ConnectionEnvironment,
) -> Result<CorePool, PoolSettingsError> {
    let (plan, connect) = beat_pool_plan(&config.database_url, config, environment)?;
    Ok(CorePool::on_checkout_runtime(plan, connect))
}

/// [`worker_beat_pool`] of a worker whose main pool is `main`. Both pools share what they
/// know about the sessions of their URL ([`CorePool::on_checkout_runtime_beside`]): a worker
/// whose main pool can work no more does not beat on as if it could.
pub fn worker_beat_pool_beside(
    main: &CorePool,
    config: &PostgresConfig,
    environment: &ConnectionEnvironment,
) -> Result<CorePool, PoolSettingsError> {
    let (plan, connect) = beat_pool_plan(&config.database_url, config, environment)?;
    Ok(main.on_checkout_runtime_beside(plan, connect))
}

/// Builds the dedicated single-connection pool that the worker beat writer
/// uses to check the session path of a split configuration.
pub fn worker_session_beat_pool(
    config: &PostgresConfig,
    environment: &ConnectionEnvironment,
) -> Result<CorePool, PoolSettingsError> {
    let url = config.effective_session_database_url();
    let (plan, connect) = beat_pool_plan(url, config, environment)?;
    Ok(CorePool::on_checkout_runtime(plan, connect))
}

/// The plan of a beat pool on `url`, and how it connects.
fn beat_pool_plan(
    url: &str,
    config: &PostgresConfig,
    environment: &ConnectionEnvironment,
) -> Result<(PoolPlan, Arc<ConnectPlan>), PoolSettingsError> {
    let protocol = if config.pgbouncer_transaction_mode() {
        StatementProtocol::UnnamedOnly
    } else {
        StatementProtocol::PreparedPerConnection
    };
    let settings = parse_connection_url(url, environment)
        .map_err(|cause| PoolSettingsError::of_url(PoolRole::RunnerHeartbeat, cause))?;
    let connect = ConnectPlan::load(
        &settings,
        environment,
        &config.socket_settings(),
        ConnectPurpose::Writes,
    )
    .map_err(|cause| PoolSettingsError::Plan {
        role: PoolRole::RunnerHeartbeat,
        cause,
    })?;
    let plan = PoolPlan {
        role: PoolRole::RunnerHeartbeat,
        sizing: PoolSizing::new(1, Reserve::NoReserve).map_err(|cause| {
            PoolSettingsError::Sizing {
                role: PoolRole::RunnerHeartbeat,
                cause,
            }
        })?,
        // Each beat after a loss opens a new connection, so each has the time to
        // dial every host of the URL.
        checkout_wait: connect.first_checkout_bound(),
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        idle_close: IdleClose::Never,
        protocol,
    };
    Ok((plan, Arc::new(connect)))
}

/// The session path check of a worker with a separate session URL: `SELECT 1`
/// on the session pool. It answers when the session path is reachable.
static SESSION_PATH_CHECK: TypedStatement =
    TypedStatement::new("worker_session_path_check", "SELECT 1", &[]);

/// Builds a dedicated checkout-runtime beat pool for tests against `url`.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn test_beat_pool(url: &str) -> CorePool {
    let config = PostgresConfig::from_database_url(url);
    worker_beat_pool(&config, &ConnectionEnvironment::isolated())
        .expect("test database URL builds a worker beat pool")
}

/// Callback invoked after every committed `Alive` beat with the refreshed
/// seat-occupant lease duration (`None` if already expired).
pub trait LeaseSink: Send + Sync {
    fn on_lease_updated(&self, lease: Option<Duration>);
}

/// Default [`LeaseSink`] that ignores lease updates when no child processes
/// are attached.
#[derive(Debug, Default)]
pub struct NoopLeaseSink;

impl LeaseSink for NoopLeaseSink {
    fn on_lease_updated(&self, _lease: Option<Duration>) {}
}

#[cfg(any(test, feature = "test-support"))]
/// Adapter turning a closure into a [`LeaseSink`].
pub struct FnLeaseSink<F>(pub F);

#[cfg(any(test, feature = "test-support"))]
impl<F> LeaseSink for FnLeaseSink<F>
where
    F: Fn(Option<Duration>) + Send + Sync,
{
    fn on_lease_updated(&self, lease: Option<Duration>) {
        (self.0)(lease);
    }
}

/// Why the monotonic liveness watchdog triggered a fail-closed self-stop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelfStopReason {
    /// No beat committed within `self_stop_after` on the local monotonic clock.
    BeatSilenceElapsed {
        elapsed: Duration,
        self_stop_after: Duration,
    },
    /// Host kernel suspend jump pushed effective time since the last committed
    /// beat to or past `self_stop_after`.
    HostSuspendElapsed {
        monotonic_elapsed: Duration,
        suspend_gap: Duration,
        effective_elapsed: Duration,
        self_stop_after: Duration,
    },
    /// A worker beat updated zero rows: a reaper already set `dead_at`.
    DeclaredDead { worker_id: i32 },
    /// The dedicated beat writer OS thread terminated unexpectedly.
    BeatWriterDied,
    /// The end path asked for the stop: an attempt end that the worker
    /// cannot keep, or cannot write within its self-stop bound.
    EndPath(EndPathStop),
    /// A beat read a schema chain whose highest `min_compatible_version` is
    /// above the schema version of this build. The watchdog does not call
    /// the self-stop hook for this reason: it raises the schema stop token
    /// of the liveness state, and `serve` ends with the schema refusal.
    SchemaMinimumAboveBuild(SchemaStop),
}

impl std::fmt::Display for SelfStopReason {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BeatSilenceElapsed {
                elapsed,
                self_stop_after,
            } => write!(
                formatter,
                "no worker beat committed for {:.3}s (self_stop_after {:.3}s)",
                elapsed.as_secs_f64(),
                self_stop_after.as_secs_f64(),
            ),
            Self::HostSuspendElapsed {
                monotonic_elapsed,
                suspend_gap,
                effective_elapsed,
                self_stop_after,
            } => write!(
                formatter,
                "host suspend gap of {:.3}s pushed effective beat silence to {:.3}s \
                 (monotonic {:.3}s, self_stop_after {:.3}s)",
                suspend_gap.as_secs_f64(),
                effective_elapsed.as_secs_f64(),
                monotonic_elapsed.as_secs_f64(),
                self_stop_after.as_secs_f64(),
            ),
            Self::DeclaredDead { worker_id } => write!(
                formatter,
                "worker {worker_id} was declared dead by a reaper, or a failover lost its \
                 registration (beat matched 0 rows)",
            ),
            Self::BeatWriterDied => {
                formatter.write_str("dedicated worker beat writer thread exited unexpectedly")
            }
            Self::EndPath(cause) => write!(formatter, "{cause}"),
            Self::SchemaMinimumAboveBuild(stop) => write!(formatter, "{stop}"),
        }
    }
}

/// Outcome of killing held child processes during a liveness self-stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildKillOutcome {
    /// Every held child exited within `child_kill_wait`.
    AllExited { killed: usize },
    /// One or more held children did not exit within `child_kill_wait` and
    /// were marked `NOT_SEEN`; no further lease frames are sent.
    ExitNotSeen { killed: usize, not_seen: usize },
}

/// Hook called by the watchdog to kill held child processes (waiting up to
/// `kill_wait` before marking remaining children `NOT_SEEN`).
pub trait ChildKillHook: Send + Sync {
    fn kill_held_children(&self, reason: &SelfStopReason, kill_wait: Duration) -> ChildKillOutcome;
}

/// Default [`ChildKillHook`] when no child processes are managed.
#[derive(Debug, Default)]
pub struct NoopChildKillHook;

impl ChildKillHook for NoopChildKillHook {
    fn kill_held_children(
        &self,
        _reason: &SelfStopReason,
        _kill_wait: Duration,
    ) -> ChildKillOutcome {
        ChildKillOutcome::AllExited { killed: 0 }
    }
}

#[cfg(any(test, feature = "test-support"))]
/// Adapter turning a closure into a [`ChildKillHook`].
pub struct FnChildKillHook<F>(pub F);

#[cfg(any(test, feature = "test-support"))]
impl<F> ChildKillHook for FnChildKillHook<F>
where
    F: Fn(&SelfStopReason, Duration) -> ChildKillOutcome + Send + Sync,
{
    fn kill_held_children(&self, reason: &SelfStopReason, kill_wait: Duration) -> ChildKillOutcome {
        (self.0)(reason, kill_wait)
    }
}

/// Full report delivered to [`SelfStopHook`] when the watchdog fires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelfStopTrigger {
    pub reason: SelfStopReason,
    pub exit_code: i32,
    pub elapsed_since_last_beat: Duration,
    pub triggered_at: Instant,
    pub child_kill_outcome: ChildKillOutcome,
}

/// Hook called by the watchdog after closing the claim gate and killing held
/// child processes.
pub trait SelfStopHook: Send + Sync {
    fn on_self_stop(&self, trigger: SelfStopTrigger);
}

/// Production [`SelfStopHook`] that terminates the process through
/// [`ProcessExit::end`] with `trigger.exit_code` (`5`).
#[derive(Clone)]
pub struct ProcessExitSelfStopHook(pub ProcessExit);

impl SelfStopHook for ProcessExitSelfStopHook {
    fn on_self_stop(&self, trigger: SelfStopTrigger) {
        tracing::error!(
            exit_code = trigger.exit_code,
            reason = %trigger.reason,
            "worker self-stopping via liveness watchdog with exit code {}: {}",
            trigger.exit_code,
            trigger.reason,
        );
        self.0.end(trigger.exit_code);
    }
}

#[cfg(any(test, feature = "test-support"))]
/// Adapter turning a closure into a [`SelfStopHook`] (used by tests to record
/// self-stop triggers without exiting the test binary).
pub struct FnSelfStopHook<F>(pub F);

#[cfg(any(test, feature = "test-support"))]
impl<F> SelfStopHook for FnSelfStopHook<F>
where
    F: Fn(SelfStopTrigger) + Send + Sync,
{
    fn on_self_stop(&self, trigger: SelfStopTrigger) {
        (self.0)(trigger);
    }
}

/// Configuration and hooks for [`WorkerBeatRuntime::start`].
pub struct WorkerBeatRuntimeConfig {
    pub registration: WorkerRegistration,
    pub timing: WorkerLivenessTiming,
    /// Polling cadence of the watchdog thread (default [`DEFAULT_WATCH_INTERVAL`], 100 ms).
    pub watch_interval: Duration,
    /// Statement echo logging mode.
    pub statement_log: StatementLog,
    /// Sink notified with refreshed seat-occupant leases on every committed beat.
    pub lease_sink: Arc<dyn LeaseSink>,
    /// Hook killing held child processes before self-stop completes.
    pub child_kill_hook: Arc<dyn ChildKillHook>,
    /// Hook ending the worker process (or recording the trigger in tests).
    pub self_stop_hook: Arc<dyn SelfStopHook>,
    /// Optional suspend clock watch override (defaults to [`SuspendWatch::system`]).
    pub suspend_watch: Option<SuspendWatch>,
    /// The confirmations of liveness after a loss: the writer notes one at
    /// each committed beat that follows a failed one. The held ends and the
    /// end batcher of the worker share it: a note wakes the ends that wait
    /// between two sends and starts the reconnect ramp of the batcher.
    pub regains: LockRegains,
}

impl WorkerBeatRuntimeConfig {
    /// Production defaults for `registration` using [`ProcessExit::Standard`].
    pub fn production(
        registration: WorkerRegistration,
        timing: WorkerLivenessTiming,
        statement_log: StatementLog,
        exit: ProcessExit,
    ) -> Self {
        Self {
            registration,
            timing,
            watch_interval: DEFAULT_WATCH_INTERVAL,
            statement_log,
            lease_sink: Arc::new(NoopLeaseSink),
            child_kill_hook: Arc::new(NoopChildKillHook),
            self_stop_hook: Arc::new(ProcessExitSelfStopHook(exit)),
            suspend_watch: None,
            regains: LockRegains::new(),
        }
    }
}

/// Urgent control signals delivered to the pure-`std::thread` watchdog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WatchdogSignal {
    CheckNow,
    Stop,
}

/// Simple rate limiter for repeated beat failure logs.
struct LogGate {
    interval: Duration,
    last_logged_at: Option<Instant>,
}

impl LogGate {
    fn new(interval: Duration) -> Self {
        Self {
            interval,
            last_logged_at: None,
        }
    }

    fn due(&mut self, now: Instant) -> bool {
        let should_log = match self.last_logged_at {
            None => true,
            Some(previous) => now.saturating_duration_since(previous) >= self.interval,
        };
        if should_log {
            self.last_logged_at = Some(now);
        }
        should_log
    }
}

/// Computes exponential backoff delay for retry attempt `failures` (1-indexed),
/// bounded by `beat_interval` so short test intervals retry promptly.
fn retry_delay(failures: u32, beat_interval: Duration) -> Duration {
    let shift = failures.saturating_sub(1).min(BEAT_RETRY_DOUBLINGS_MAX);
    let factor = 1_u32 << shift;
    let first = BEAT_RETRY_FIRST_DELAY.min(beat_interval.max(Duration::from_millis(1)));
    let max_delay = BEAT_RETRY_MAX_DELAY.min(beat_interval.max(Duration::from_millis(1)));
    first.saturating_mul(factor).min(max_delay)
}

/// Guard ensuring unexpected writer thread exit (panic or runtime init error)
/// alerts the watchdog immediately unless graceful shutdown is in progress.
struct WriterExitGuard {
    stopping: Arc<AtomicBool>,
    writer_died: Arc<AtomicBool>,
    watchdog_tx: SyncSender<WatchdogSignal>,
}

impl Drop for WriterExitGuard {
    fn drop(&mut self) {
        if !self.stopping.load(Ordering::Acquire) {
            self.writer_died.store(true, Ordering::Release);
            let _ = self.watchdog_tx.try_send(WatchdogSignal::CheckNow);
        }
    }
}

/// Running dedicated OS threads for worker liveness: beat writer + monotonic
/// self-stop watchdog.
pub struct WorkerBeatRuntime {
    liveness: LivenessState,
    stopping: Arc<AtomicBool>,
    writer_cancel: CancellationToken,
    writer_wake: Arc<Notify>,
    watchdog_tx: SyncSender<WatchdogSignal>,
    writer_thread: Option<JoinHandle<()>>,
    watchdog_thread: Option<JoinHandle<()>>,
}

impl WorkerBeatRuntime {
    /// Spawns the dedicated `perennial-worker-beats` writer OS thread and
    /// `perennial-liveness-watchdog` OS thread.
    ///
    /// Errors: `std::io::Error` if the OS refuses to spawn either thread.
    pub fn start(
        pool: Arc<CorePool>,
        liveness: LivenessState,
        config: WorkerBeatRuntimeConfig,
    ) -> Result<Self, std::io::Error> {
        Self::start_with_session_path(pool, None, liveness, config)
    }

    /// Spawns the beat writer and watchdog with a separate session path pool
    /// `session_pool` (when the session URL differs from the main URL): a
    /// beat commits only when both paths answer.
    pub(crate) fn start_with_session_path(
        pool: Arc<CorePool>,
        session_pool: Option<Arc<CorePool>>,
        liveness: LivenessState,
        config: WorkerBeatRuntimeConfig,
    ) -> Result<Self, std::io::Error> {
        let stopping = Arc::new(AtomicBool::new(false));
        let writer_died = Arc::new(AtomicBool::new(false));
        let leases_open = Arc::new(AtomicBool::new(true));
        let writer_cancel = CancellationToken::new();
        let writer_wake = Arc::new(Notify::new());
        let (watchdog_tx, watchdog_rx) = mpsc::sync_channel::<WatchdogSignal>(16);

        let watch_interval = config.watch_interval.max(Duration::from_millis(1));
        let suspend_watch = config
            .suspend_watch
            .unwrap_or_else(|| SuspendWatch::system(watch_interval));

        // Spawn writer OS thread with starter tracing dispatch and private
        // current-thread Tokio runtime.
        let writer_liveness = liveness.clone();
        let writer_stopping = Arc::clone(&stopping);
        let writer_died_flag = Arc::clone(&writer_died);
        let writer_leases_open = Arc::clone(&leases_open);
        let writer_cancel_clone = writer_cancel.clone();
        let writer_wake_clone = Arc::clone(&writer_wake);
        let writer_watchdog_tx = watchdog_tx.clone();
        let writer_lease_sink = Arc::clone(&config.lease_sink);
        let writer_regains = config.regains.clone();
        let registration = config.registration;
        let worker_id = registration.worker_id;
        let timing = config.timing;
        let statement_log = config.statement_log;

        let writer_thread = thread::Builder::new()
            .name(WRITER_THREAD_NAME.to_owned())
            .spawn(with_starter_dispatch(move || {
                let _exit_guard = WriterExitGuard {
                    stopping: Arc::clone(&writer_stopping),
                    writer_died: writer_died_flag,
                    watchdog_tx: writer_watchdog_tx.clone(),
                };
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .max_blocking_threads(WRITER_MAX_BLOCKING_THREADS)
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        tracing::error!(
                            worker_id,
                            %error,
                            "worker beat writer could not build its Tokio runtime: {error}",
                        );
                        return;
                    }
                };
                runtime.block_on(run_beat_writer_loop(BeatWriterArgs {
                    pool,
                    session_pool,
                    registration,
                    worker_id,
                    timing,
                    statement_log,
                    liveness: writer_liveness,
                    leases_open: writer_leases_open,
                    lease_sink: writer_lease_sink,
                    regains: writer_regains,
                    stopping: writer_stopping,
                    cancel: writer_cancel_clone,
                    wake_now: writer_wake_clone,
                    watchdog_tx: writer_watchdog_tx,
                    own_schema_version: expected_schema_version(),
                }));
            }))?;

        // Spawn pure std::thread monotonic watchdog (zero Tokio dependency).
        let dog_liveness = liveness.clone();
        let dog_stopping = Arc::clone(&stopping);
        let dog_leases_open = Arc::clone(&leases_open);
        let dog_writer_cancel = writer_cancel.clone();
        let dog_writer_wake = Arc::clone(&writer_wake);
        let dog_child_kill = Arc::clone(&config.child_kill_hook);
        let dog_self_stop = Arc::clone(&config.self_stop_hook);

        let watchdog_thread = match thread::Builder::new()
            .name(WATCHDOG_THREAD_NAME.to_owned())
            .spawn(with_starter_dispatch(move || {
                run_watchdog_loop(WatchdogArgs {
                    worker_id,
                    timing,
                    watch_interval,
                    liveness: dog_liveness,
                    stopping: dog_stopping,
                    writer_died,
                    leases_open: dog_leases_open,
                    writer_cancel: dog_writer_cancel,
                    writer_wake: dog_writer_wake,
                    rx: watchdog_rx,
                    suspend_watch,
                    wall_clock_watch: WallClockWatch::system(watch_interval),
                    child_kill_hook: dog_child_kill,
                    self_stop_hook: dog_self_stop,
                });
            })) {
            Ok(handle) => handle,
            Err(error) => {
                stopping.store(true, Ordering::Release);
                writer_cancel.cancel();
                writer_wake.notify_one();
                let _ = writer_thread.join();
                return Err(error);
            }
        };

        Ok(Self {
            liveness,
            stopping,
            writer_cancel,
            writer_wake,
            watchdog_tx,
            writer_thread: Some(writer_thread),
            watchdog_thread: Some(watchdog_thread),
        })
    }

    /// Returns a lock-free [`LivenessGate`] sharing this runtime's state.
    #[cfg(any(test, feature = "test-support"))]
    pub fn gate(&self) -> LivenessGate {
        self.liveness.gate()
    }

    /// The handle that asks this runtime for a beat at once.
    pub(crate) fn beat_now(&self) -> BeatNow {
        BeatNow(Arc::clone(&self.writer_wake))
    }

    /// Wakes the beat writer to send a beat immediately.
    #[cfg(any(test, feature = "test-support"))]
    pub fn trigger_beat_now(&self) {
        self.writer_wake.notify_one();
    }

    /// Stops both the watchdog and beat writer OS threads cleanly without
    /// triggering self-stop.
    pub fn stop(mut self) {
        self.shutdown_threads();
    }

    fn shutdown_threads(&mut self) {
        self.stopping.store(true, Ordering::Release);
        self.writer_cancel.cancel();
        self.writer_wake.notify_one();
        let _ = self.watchdog_tx.try_send(WatchdogSignal::Stop);

        if let Some(handle) = self.watchdog_thread.take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.writer_thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for WorkerBeatRuntime {
    fn drop(&mut self) {
        self.shutdown_threads();
    }
}

/// Asks the beat writer of a worker for a beat at once.
#[derive(Clone)]
pub struct BeatNow(Arc<Notify>);

impl BeatNow {
    /// The writer sends its next beat now. While a beat is on its way, the writer
    /// sends one more after it. Never waits.
    pub(crate) fn ask(&self) {
        self.0.notify_one();
    }
}

struct BeatWriterArgs {
    pool: Arc<CorePool>,
    /// The pool of the session URL when it differs from the main URL.
    session_pool: Option<Arc<CorePool>>,
    registration: WorkerRegistration,
    worker_id: i32,
    timing: WorkerLivenessTiming,
    statement_log: StatementLog,
    liveness: LivenessState,
    leases_open: Arc<AtomicBool>,
    lease_sink: Arc<dyn LeaseSink>,
    regains: LockRegains,
    stopping: Arc<AtomicBool>,
    cancel: CancellationToken,
    wake_now: Arc<Notify>,
    watchdog_tx: SyncSender<WatchdogSignal>,
    /// The schema version of this build: a beat that reads a minimum above
    /// it stops the worker.
    own_schema_version: i64,
}

async fn run_beat_writer_loop(args: BeatWriterArgs) {
    let mut consecutive_failures: u32 = 0;
    let mut failure_log = LogGate::new(BEAT_FAILURE_LOG_INTERVAL);

    loop {
        if args.cancel.is_cancelled() || args.stopping.load(Ordering::Acquire) {
            return;
        }

        // Increment beat_count strictly BEFORE sending so an ambiguous or lost
        // commit can never repeat a counter value.
        let beat_count = args.liveness.next_beat_count();
        let beat_sent_at = Instant::now();
        let deadline = WorkDeadline::runner_beat_with_connect(
            args.timing.beat_interval,
            beat_connect_bound(&args),
        );

        let outcome = tokio::select! {
            biased;
            () = args.cancel.cancelled() => return,
            result = write_beat_on_paths(&args, beat_count, deadline) => result,
        };

        let wait_duration = match outcome {
            Ok(BeatOutcome::Alive {
                drain_requested_at,
                schema,
            }) => {
                if let Some(stop) = SchemaStop::of_read(schema, args.own_schema_version) {
                    return stop_for_schema(&args, stop).await;
                }
                args.liveness.record_committed_beat(beat_sent_at);
                if consecutive_failures > 0 {
                    // A beat committed after a failed one: liveness was
                    // confirmed again after a loss.
                    args.regains.note();
                }
                consecutive_failures = 0;

                if args.leases_open.load(Ordering::Acquire) {
                    let lease = compute_seat_occupant_lease(
                        Instant::now(),
                        beat_sent_at,
                        args.timing.self_stop_after,
                    );
                    args.lease_sink.on_lease_updated(lease);
                }

                if let Some(requested_at) = drain_requested_at {
                    if args.liveness.mark_drain_requested(requested_at) {
                        tracing::info!(
                            worker_id = args.worker_id,
                            drain_requested_at = %requested_at,
                            "worker {} observed operator drain request; closing claim gate and \
                             starting graceful drain",
                            args.worker_id,
                        );
                    }
                }

                args.timing.beat_interval
            }
            Ok(BeatOutcome::DeclaredDead) => {
                tracing::error!(
                    worker_id = args.worker_id,
                    beat_count,
                    "worker {} beat updated 0 rows: a reaper declared the worker dead, or a \
                     failover lost its registration; signaling watchdog",
                    args.worker_id,
                );
                args.liveness.mark_declared_dead();
                // Mark graceful writer exit so WriterExitGuard does not replace
                // DeclaredDead with BeatWriterDied.
                args.leases_open.store(false, Ordering::Release);
                let _ = args.watchdog_tx.try_send(WatchdogSignal::CheckNow);
                // Wait until cancelled by watchdog/stop so WriterExitGuard stays quiet.
                args.cancel.cancelled().await;
                return;
            }
            Err(error) => {
                args.liveness.note_failed_beat();
                args.liveness.note_lost_beat();
                consecutive_failures = consecutive_failures.saturating_add(1);
                if failure_log.due(Instant::now()) {
                    tracing::warn!(
                        worker_id = args.worker_id,
                        beat_count,
                        consecutive_failures,
                        %error,
                        "worker {} beat failed (attempt {consecutive_failures}): {error}",
                        args.worker_id,
                    );
                }
                retry_delay(consecutive_failures, args.timing.beat_interval)
            }
        };

        tokio::select! {
            biased;
            () = args.cancel.cancelled() => return,
            () = args.wake_now.notified() => {}
            () = tokio::time::sleep(wait_duration) => {}
        }
    }
}

/// Why a beat did not commit: the main statement failed, or the session path
/// check of a separate session URL failed.
enum BeatPathError {
    Main(BeatError),
    Session(StatementFailure),
}

impl std::fmt::Display for BeatPathError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Main(error) => write!(formatter, "{error}"),
            Self::Session(failure) => write!(formatter, "the session path check failed: {failure}"),
        }
    }
}

/// Writes one beat on the main pool and, when the worker has a separate
/// session URL, checks the session path of the same beat at the same time: after
/// the loss of a host both paths wait for it, and one after the other they could
/// use up the self-stop time.
async fn write_beat_on_paths(
    args: &BeatWriterArgs,
    beat_count: i64,
    deadline: WorkDeadline,
) -> Result<BeatOutcome, BeatPathError> {
    let main = write_worker_beat(
        &args.pool,
        args.statement_log,
        args.registration,
        beat_count,
        deadline,
    );
    let (written, checked) = tokio::join!(main, check_session_path(args, deadline));
    let outcome = written.map_err(BeatPathError::Main)?;
    checked.map_err(BeatPathError::Session)?;
    Ok(outcome)
}

/// Asks the session path for an answer. A worker with one URL has none to ask.
async fn check_session_path(
    args: &BeatWriterArgs,
    deadline: WorkDeadline,
) -> Result<(), StatementFailure> {
    let Some(session_pool) = &args.session_pool else {
        return Ok(());
    };
    let bound = SESSION_PATH_CHECK.bind().finish();
    args.statement_log.log(&SESSION_PATH_CHECK);
    let _answer = session_pool
        .read(CheckoutClass::Reserved, &bound, deadline)
        .await?;
    Ok(())
}

/// The schema stop of the beat writer: the claim gate closes, the watchdog
/// is told, and the writer waits until it is cancelled, as after a death
/// declaration. The beat that read the stop is not noted as a committed
/// beat: the worker serves no more.
async fn stop_for_schema(args: &BeatWriterArgs, stop: SchemaStop) {
    tracing::error!(
        worker_id = args.worker_id,
        newest_version = stop.newest_version,
        minimum_compatible = stop.minimum_compatible,
        own_version = stop.own_version,
        "worker {} stops: {stop}",
        args.worker_id,
    );
    args.liveness.request_schema_stop(stop);
    args.leases_open.store(false, Ordering::Release);
    let _ = args.watchdog_tx.try_send(WatchdogSignal::CheckNow);
    args.cancel.cancelled().await;
}

struct WatchdogArgs {
    worker_id: i32,
    timing: WorkerLivenessTiming,
    watch_interval: Duration,
    liveness: LivenessState,
    stopping: Arc<AtomicBool>,
    writer_died: Arc<AtomicBool>,
    leases_open: Arc<AtomicBool>,
    writer_cancel: CancellationToken,
    writer_wake: Arc<Notify>,
    rx: mpsc::Receiver<WatchdogSignal>,
    suspend_watch: SuspendWatch,
    wall_clock_watch: WallClockWatch,
    child_kill_hook: Arc<dyn ChildKillHook>,
    self_stop_hook: Arc<dyn SelfStopHook>,
}

/// Asks for a beat when the wall clock jumped ahead of the monotonic clock: the
/// machine can have stood still for a time that its monotonic clock did not
/// count, and a reaper can have declared this worker dead in it.
fn beat_at_a_wall_clock_jump(args: &mut WatchdogArgs) {
    match args.wall_clock_watch.tick() {
        WallClockSeen::NoJumpAhead => {}
        WallClockSeen::JumpedAhead { gap } => {
            tracing::warn!(
                worker_id = args.worker_id,
                gap_s = gap.as_secs_f64(),
                "the wall clock of worker {} jumped {:.3}s ahead of its monotonic clock; the \
                 worker sends a beat now",
                args.worker_id,
                gap.as_secs_f64(),
            );
            args.writer_wake.notify_one();
        }
    }
}

fn run_watchdog_loop(mut args: WatchdogArgs) {
    let mut unread_log = LogGate::new(BEAT_FAILURE_LOG_INTERVAL);

    loop {
        if args.stopping.load(Ordering::Acquire) {
            return;
        }

        beat_at_a_wall_clock_jump(&mut args);
        if let Some((reason, now, elapsed)) = evaluate_watchdog_tick(&mut args, &mut unread_log) {
            // 1. Immediately close claim gate so no new claim can start.
            args.liveness.close_claim_gate();
            // Stop any further seat-occupant lease frame emissions.
            args.leases_open.store(false, Ordering::Release);
            args.stopping.store(true, Ordering::Release);
            args.writer_cancel.cancel();
            args.writer_wake.notify_one();

            // 2. Kill held child processes (waiting up to child_kill_wait).
            let child_kill_outcome = args
                .child_kill_hook
                .kill_held_children(&reason, args.timing.child_kill_wait);

            // 3. A schema stop ends `serve` with the schema refusal; any other
            // reason invokes the self-stop hook (in production:
            // ProcessExit::end(5)).
            if let SelfStopReason::SchemaMinimumAboveBuild(_) = &reason {
                tracing::error!(
                    worker_id = args.worker_id,
                    ?child_kill_outcome,
                    "the held children were killed for a schema stop; serve ends with the \
                     schema refusal",
                );
                args.liveness.raise_schema_stop();
                return;
            }
            let exit_code = SELF_STOPPED_BY_LIVENESS_EXIT_CODE;
            let trigger = SelfStopTrigger {
                reason,
                exit_code,
                elapsed_since_last_beat: elapsed,
                triggered_at: now,
                child_kill_outcome,
            };
            args.self_stop_hook.on_self_stop(trigger);
            return;
        }

        match args.rx.recv_timeout(args.watch_interval) {
            Ok(WatchdogSignal::Stop) | Err(RecvTimeoutError::Disconnected) => return,
            Ok(WatchdogSignal::CheckNow) | Err(RecvTimeoutError::Timeout) => {}
        }
    }
}

fn evaluate_watchdog_tick(
    args: &mut WatchdogArgs,
    unread_log: &mut LogGate,
) -> Option<(SelfStopReason, Instant, Duration)> {
    let last_beat = args.liveness.last_committed_beat_sent_at();
    let observation = args.suspend_watch.tick(last_beat);
    let now = observation.now();
    let monotonic_elapsed = observation.monotonic_elapsed();

    // Priority 1: reaper declared this worker dead (exit 5).
    if args.liveness.is_declared_dead() {
        return Some((
            SelfStopReason::DeclaredDead {
                worker_id: args.worker_id,
            },
            now,
            monotonic_elapsed,
        ));
    }

    // Priority 2: a beat read a schema chain that this build is too old for.
    if let Some(stop) = args.liveness.schema_stop() {
        return Some((
            SelfStopReason::SchemaMinimumAboveBuild(stop),
            now,
            monotonic_elapsed,
        ));
    }

    // Priority 3: the end path asked for the stop (exit 5).
    match args.liveness.end_path_stop() {
        EndPathStopSeen::Requested(cause) => {
            return Some((SelfStopReason::EndPath(cause), now, monotonic_elapsed));
        }
        EndPathStopSeen::NotRequested => {}
    }

    // Handle suspend observation side-effects (waking beat writer or logging unread boot clock).
    match &observation {
        SuspendObservation::Suspended {
            gap,
            effective_elapsed,
            ..
        } => {
            tracing::warn!(
                worker_id = args.worker_id,
                suspend_gap_s = gap.as_secs_f64(),
                effective_elapsed_s = effective_elapsed.as_secs_f64(),
                "worker {} detected host suspend jump of {:.3}s; waking beat writer immediately",
                args.worker_id,
                gap.as_secs_f64(),
            );
            args.writer_wake.notify_one();
        }
        SuspendObservation::BootClockUnread { cause, .. } => {
            if unread_log.due(now) {
                tracing::error!(
                    worker_id = args.worker_id,
                    %cause,
                    "liveness watchdog could not read boot clock: {cause}",
                );
            }
        }
        SuspendObservation::Quiet { .. } => {}
    }

    // Priority 3: monotonic beat silence reached self_stop_after (exit 5).
    if monotonic_elapsed >= args.timing.self_stop_after {
        return Some((
            SelfStopReason::BeatSilenceElapsed {
                elapsed: monotonic_elapsed,
                self_stop_after: args.timing.self_stop_after,
            },
            now,
            monotonic_elapsed,
        ));
    }

    // Priority 4: host suspend jump pushed effective silence to self_stop_after (exit 5).
    let effective_elapsed = observation.effective_elapsed();
    if effective_elapsed >= args.timing.self_stop_after {
        return Some((
            SelfStopReason::HostSuspendElapsed {
                monotonic_elapsed,
                suspend_gap: observation.accumulated_suspend(),
                effective_elapsed,
                self_stop_after: args.timing.self_stop_after,
            },
            now,
            effective_elapsed,
        ));
    }

    // Priority 5: beat writer OS thread died unexpectedly (exit 5).
    if args.writer_died.load(Ordering::Acquire) {
        return Some((SelfStopReason::BeatWriterDied, now, monotonic_elapsed));
    }

    None
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::worker::liveness::EndPathStop;

    #[test]
    fn retry_delay_doubles_up_to_its_bounds() {
        let interval = Duration::from_secs(30);
        assert_eq!(retry_delay(1, interval), Duration::from_millis(250));
        assert_eq!(retry_delay(2, interval), Duration::from_millis(500));
        assert_eq!(retry_delay(5, interval), Duration::from_secs(4));
        assert_eq!(retry_delay(6, interval), BEAT_RETRY_MAX_DELAY);
        assert_eq!(retry_delay(u32::MAX, interval), BEAT_RETRY_MAX_DELAY);
        assert_eq!(
            retry_delay(6, Duration::from_secs(1)),
            Duration::from_secs(1)
        );
    }

    #[test]
    fn log_gate_limits_repeated_failure_logs_to_once_per_interval() {
        let start = Instant::now();
        let mut gate = LogGate::new(Duration::from_millis(500));
        let failures_at = (0..24_u32).map(|step| start + Duration::from_millis(50) * step);
        let logged = failures_at.filter(|at| gate.due(*at)).count();
        assert_eq!(logged, 3);

        let mut every_minute = LogGate::new(BEAT_FAILURE_LOG_INTERVAL);
        assert!(every_minute.due(start));
        assert!(!every_minute.due(start + BEAT_FAILURE_LOG_INTERVAL - Duration::from_millis(1)));
        assert!(every_minute.due(start + BEAT_FAILURE_LOG_INTERVAL));
    }

    #[test]
    fn each_self_stop_reason_names_what_failed() {
        let silence = SelfStopReason::BeatSilenceElapsed {
            elapsed: Duration::from_secs(121),
            self_stop_after: Duration::from_secs(120),
        };
        assert!(silence.to_string().contains("121.000s"), "{silence}");
        assert!(silence.to_string().contains("120.000s"), "{silence}");

        let suspend = SelfStopReason::HostSuspendElapsed {
            monotonic_elapsed: Duration::from_secs(10),
            suspend_gap: Duration::from_secs(115),
            effective_elapsed: Duration::from_secs(125),
            self_stop_after: Duration::from_secs(120),
        };
        assert!(suspend.to_string().contains("115.000s"), "{suspend}");
        assert!(suspend.to_string().contains("125.000s"), "{suspend}");

        let declared = SelfStopReason::DeclaredDead { worker_id: 42 };
        assert!(declared.to_string().contains("worker 42"), "{declared}");

        let writer = SelfStopReason::BeatWriterDied;
        assert!(writer.to_string().contains("beat writer"), "{writer}");

        let end_path = SelfStopReason::EndPath(EndPathStop::PastSelfStop {
            subject: crate::worker::held_ends::EndSubject::TaskRun(uuid::Uuid::nil()),
            held_for: Duration::from_secs(130),
            self_stop_after: Duration::from_secs(120),
        });
        assert!(!end_path.to_string().is_empty());

        let schema = SelfStopReason::SchemaMinimumAboveBuild(SchemaStop {
            newest_version: 3,
            minimum_compatible: 2,
            own_version: 1,
        });
        assert!(schema.to_string().contains('2'), "{schema}");
    }

    #[test]
    fn a_dead_beat_writer_triggers_the_watchdog_with_beat_writer_died() {
        let liveness = LivenessState::new(CancellationToken::new());
        let gate = liveness.gate();
        let stopping = Arc::new(AtomicBool::new(false));
        let writer_died = Arc::new(AtomicBool::new(false));
        let leases_open = Arc::new(AtomicBool::new(true));
        let writer_cancel = CancellationToken::new();
        let writer_wake = Arc::new(Notify::new());
        let (tx, rx) = mpsc::sync_channel::<WatchdogSignal>(4);
        let killed = Arc::new(AtomicBool::new(false));
        let killed_clone = Arc::clone(&killed);
        let trigger_slot: Arc<Mutex<Option<SelfStopTrigger>>> = Arc::new(Mutex::new(None));
        let trigger_clone = Arc::clone(&trigger_slot);

        let dog_stopping = Arc::clone(&stopping);
        let dog_writer_died = Arc::clone(&writer_died);
        let dog = thread::spawn(move || {
            run_watchdog_loop(WatchdogArgs {
                worker_id: 11,
                timing: WorkerLivenessTiming::default(),
                watch_interval: Duration::from_millis(10),
                liveness,
                stopping: dog_stopping,
                writer_died: dog_writer_died,
                leases_open,
                writer_cancel,
                writer_wake,
                rx,
                suspend_watch: SuspendWatch::system(Duration::from_millis(10)),
                wall_clock_watch: WallClockWatch::system(Duration::from_millis(10)),
                child_kill_hook: Arc::new(FnChildKillHook(
                    move |reason: &SelfStopReason, _: Duration| {
                        assert_eq!(*reason, SelfStopReason::BeatWriterDied);
                        killed_clone.store(true, Ordering::Release);
                        ChildKillOutcome::AllExited { killed: 1 }
                    },
                )),
                self_stop_hook: Arc::new(FnSelfStopHook(move |trigger| {
                    *trigger_clone.lock().expect("lock") = Some(trigger);
                })),
            });
        });

        // Dropping WriterExitGuard while `stopping` is false simulates the beat writer
        // thread terminating unexpectedly: the watchdog closes the gate, kills held
        // children and invokes the self-stop hook with BeatWriterDied (exit 5).
        {
            let _guard = WriterExitGuard {
                stopping: Arc::clone(&stopping),
                writer_died: Arc::clone(&writer_died),
                watchdog_tx: tx.clone(),
            };
        }
        dog.join().expect("watchdog exits after self-stop");
        assert!(!gate.is_claim_allowed(), "claim gate must be closed");
        assert!(
            killed.load(Ordering::Acquire),
            "held children must be killed"
        );
        let trigger = trigger_slot
            .lock()
            .expect("lock")
            .take()
            .expect("self_stop_hook must be called");
        assert_eq!(trigger.reason, SelfStopReason::BeatWriterDied);
        assert_eq!(trigger.exit_code, SELF_STOPPED_BY_LIVENESS_EXIT_CODE);
    }

    /// The watchdog asks for a beat at a jump of the wall clock, and only then.
    #[test]
    fn a_wall_clock_jump_asks_for_a_beat() {
        let jump_ms = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let read_jump = Arc::clone(&jump_ms);
        let (first, first_wall) = (Instant::now(), std::time::SystemTime::now());
        let read = Box::new(move || {
            let monotonic = Instant::now();
            let jump = Duration::from_millis(read_jump.load(Ordering::Acquire));
            wall_clock::WallReading {
                monotonic,
                wall: first_wall + monotonic.saturating_duration_since(first) + jump,
            }
        });
        let writer_wake = Arc::new(Notify::new());
        let (_tx, rx) = mpsc::sync_channel::<WatchdogSignal>(4);
        let mut args = WatchdogArgs {
            worker_id: 12,
            timing: WorkerLivenessTiming::default(),
            watch_interval: Duration::from_millis(10),
            liveness: LivenessState::new(CancellationToken::new()),
            stopping: Arc::new(AtomicBool::new(false)),
            writer_died: Arc::new(AtomicBool::new(false)),
            leases_open: Arc::new(AtomicBool::new(true)),
            writer_cancel: CancellationToken::new(),
            writer_wake: Arc::clone(&writer_wake),
            rx,
            suspend_watch: SuspendWatch::system(Duration::from_secs(3600)),
            wall_clock_watch: WallClockWatch::of_reader(read, Duration::from_millis(100)),
            child_kill_hook: Arc::new(NoopChildKillHook),
            self_stop_hook: Arc::new(FnSelfStopHook(|_| {})),
        };
        let asked = || {
            use std::future::Future;
            let mut wake = Box::pin(writer_wake.notified());
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            wake.as_mut().poll(&mut context).is_ready()
        };

        beat_at_a_wall_clock_jump(&mut args);
        assert!(!asked(), "the clocks ran beside each other");
        jump_ms.store(5_000, Ordering::Release);
        beat_at_a_wall_clock_jump(&mut args);
        assert!(asked(), "the wall clock jumped");
        beat_at_a_wall_clock_jump(&mut args);
        assert!(!asked(), "one jump asks for one beat");
    }

    /// The beat pool keeps a `connect_timeout` set by the URL and sizes its
    /// checkout wait above `ConnectPlan::attempt_bound` (`connect_timeout *
    /// host_count`) so a silently lost host 1 never cuts off the dial to host 2.
    #[test]
    fn worker_beat_pool_keeps_url_connect_timeout_and_sizes_checkout_wait_for_all_hosts() {
        let env = ConnectionEnvironment::isolated();

        let two_hosts_default = PostgresConfig::from_database_url(
            "postgresql://postgres@host-a:5432,host-b:5432/perennial?sslmode=disable",
        );
        let pool_default = worker_beat_pool(&two_hosts_default, &env).expect("beat pool opens");
        assert_eq!(
            pool_default
                .connect_plan()
                .first_attempt()
                .get_connect_timeout(),
            Some(&perennial_core_db::db::DEFAULT_CONNECT_TIMEOUT),
            "unset connect_timeout uses DEFAULT_CONNECT_TIMEOUT"
        );
        assert_eq!(
            pool_default.connect_plan().attempt_bound(),
            Duration::from_secs(20)
        );
        assert!(
            pool_default.plan().checkout_wait > pool_default.connect_plan().attempt_bound(),
            "checkout_wait ({:?}) must exceed 2-host attempt_bound ({:?})",
            pool_default.plan().checkout_wait,
            pool_default.connect_plan().attempt_bound()
        );

        let two_hosts_url_timeout = PostgresConfig::from_database_url(
            "postgresql://postgres@host-a:5432,host-b:5432/perennial?connect_timeout=3&sslmode=disable",
        );
        let pool_url = worker_beat_pool(&two_hosts_url_timeout, &env).expect("beat pool opens");
        assert_eq!(
            pool_url
                .connect_plan()
                .first_attempt()
                .get_connect_timeout(),
            Some(&Duration::from_secs(3)),
            "beat pool must not override a connect_timeout set in the URL"
        );
        assert_eq!(
            pool_url.connect_plan().attempt_bound(),
            Duration::from_secs(6)
        );
        assert!(
            pool_url.plan().checkout_wait > pool_url.connect_plan().attempt_bound(),
            "checkout_wait ({:?}) must exceed 2-host URL attempt_bound ({:?})",
            pool_url.plan().checkout_wait,
            pool_url.connect_plan().attempt_bound()
        );

        let three_hosts = PostgresConfig::from_database_url(
            "postgresql://postgres@host-a:5432,host-b:5432,host-c:5432/perennial?connect_timeout=4&sslmode=disable",
        );
        let pool_three = worker_beat_pool(&three_hosts, &env).expect("beat pool opens");
        assert_eq!(
            pool_three.connect_plan().attempt_bound(),
            Duration::from_secs(12)
        );
        assert!(
            pool_three.plan().checkout_wait > pool_three.connect_plan().attempt_bound(),
            "checkout_wait ({:?}) must exceed 3-host attempt_bound ({:?})",
            pool_three.plan().checkout_wait,
            pool_three.connect_plan().attempt_bound()
        );
    }
}
