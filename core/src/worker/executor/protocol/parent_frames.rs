//! Frames from the worker parent to a child: `init`, `run`, `shared_run`,
//! `cancel_run`, `run_lease`, `events` and `stop`.

use std::collections::BTreeMap;
use std::fmt;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

use super::attempt_frames::{decode_attempt_reply, AttemptReplyFrame, ReplyKind};
use super::child_frames::RunRef;
use super::event_batch::{decode_event_batch, EventBatch};
use super::header::{pack, EncodedFrame, FrameEncodeError, NO_BODY};
use super::lineage_frame::{decode_lineage, lineage_wire, LineageWire};
use super::metadata::{
    check_protocol, no_body, parse_metadata, text_body, time_text, Fields, MalformedFrame,
    ProtocolCheck, ProtocolMismatch,
};
use super::notice_frames::{NoticeForwarding, WorkerEndedSpanFrame};
use super::run_workflow::RunWorkflow;
use super::PROTOCOL_VERSION;
use perennial_core_durable::host::running_body::wake_up_report::WakeUpCancelCause;
use perennial_core_model::catalog::{BuiltInCode, SeatEndCode, WorkflowRunState};
use perennial_core_model::core::child_start::MemoryLimit;
use perennial_core_model::core::child_start::{AsyncSeats, ThreadSeats};
use perennial_core_model::core::codec::check_json_text;
use perennial_core_model::core::config::broker::POOL_IDLE_CLOSE_DEFAULT_SECONDS;
use perennial_core_model::core::config::socket::{TcpKeepalivesConfig, TcpUserTimeoutConfig};
use perennial_core_model::core::config::{PostgresConfig, PostgresConfigError, SessionDatabase};
use perennial_core_model::core::declarations::SegmentStepLimit;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::frame_bounds::{
    CancelGraceMicros, DatabaseStepConnections, ExecutorThreads, MaxDrainTimeMicros, PoolMaxSize,
    PoolMinSize, RunLeaseMicros, StartHookMicros, StoredValueLimitBytes, TaskTimeoutMicros,
};
use perennial_core_model::core::frame_values::{RefusalReason, TaskInputText};
use perennial_core_model::core::mask_database_url;
use perennial_core_model::core::reported_work::DispatchNumber;
use perennial_core_model::core::served_app::{
    DefinitionField, DefinitionFields, DefinitionName, FieldDigest, ServedApp, ServedDefinitions,
};
use perennial_core_model::core::task::fencing::{AttemptPlace, ClaimedPlace, TaskAttempt};
use perennial_core_model::core::task::{AttemptLineage, TaskRunOrigin};
use perennial_core_model::core::value_codec::CodecRoot;
use perennial_core_model::events::{
    AttemptNumber, EventValue, MaxRetries, QueueName, RunTrace, StepNumber, TraceCarrierText,
};
use perennial_core_model::manifest::PoolIdleClose;
use perennial_core_model::worker_manifest::WorkerEndedSpans;
use perennial_core_operations::client_calls::config::{OtlpEndpointText, SendsAndStarts};
use perennial_core_store::broker::core_rows::StatementLog;

/// The database URL a child connects with. It holds a password, so it
/// travels in the init frame (never in argv, which `ps` shows) and its debug
/// form is masked.
#[derive(Clone, PartialEq, Eq)]
pub struct DatabaseUrl(String);

impl DatabaseUrl {
    pub fn new(url: String) -> Self {
        Self(url)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for DatabaseUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DatabaseUrl({})", mask_database_url(&self.0))
    }
}

/// The log level of a child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildLogLevel {
    Debug,
    Info,
    Warning,
    Error,
    Critical,
}

impl ChildLogLevel {
    fn as_str(self) -> &'static str {
        match self {
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Error => "error",
            Self::Critical => "critical",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "debug" => Some(Self::Debug),
            "info" => Some(Self::Info),
            "warning" => Some(Self::Warning),
            "error" => Some(Self::Error),
            "critical" => Some(Self::Critical),
            _ => None,
        }
    }
}

/// Optional database settings sent in [`InitFrame`] when the child requires a
/// database pool (for example workflow wake-up children).
///
/// Plain task children receive `database: None` and open zero database
/// connections.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildDatabaseInit {
    pub database_url: DatabaseUrl,
    /// The settings of each connection of the child's pool.
    pub connection: ChildConnection,
}

/// What a Python child imports before it reports ready.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PythonProgram {
    /// Where the app is, for example `module:attribute` or a file path.
    pub app_locator: String,
    /// Task modules to import after the app.
    pub imports: Vec<String>,
    /// Directories the child puts first on `sys.path`.
    pub sys_path_roots: Vec<String>,
    /// The `sys.path` of the worker process.
    pub parent_sys_path: Vec<String>,
    /// The `sys.argv` of the worker process.
    pub parent_argv: Vec<String>,
}

/// The program that a child runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChildProgram {
    /// The Python child program; it imports the app.
    Python(PythonProgram),
    /// The app program started again in child mode; its tasks are compiled in.
    Host,
}

/// The connection pool of a child: `min_size` connections stay open,
/// at most `max_size`. `check` pings every pooled connection at checkout
/// (psycopg's `check_connection`). The pool refuses a `min_size` above
/// `max_size` when it opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildPool {
    pub min_size: PoolMinSize,
    pub max_size: PoolMaxSize,
    pub check: bool,
}

/// A child that runs one task at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IsolatedChild {
    pub pool: ChildPool,
}

/// A child that runs up to `seats` async tasks at once on one event loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SharedAsyncChild {
    pub seats: AsyncSeats,
    pub pool: ChildPool,
    pub executor_threads: ExecutorThreads,
    /// The most time that the child runs once it drains (a seat occupant
    /// is stuck) before the worker kills it.
    pub max_drain_time: MaxDrainTimeMicros,
    /// The connections of the child's pool for the bodies of its database
    /// steps.
    pub database_step_connections: DatabaseStepConnections,
}

/// A child that runs up to `seats` blocking tasks at once, each on a thread.
///
/// `recycle_above` is the resident-memory limit of the child (the
/// `recycle.above` of the profile). The parent recycles the child at it. A
/// host that runs its own seats reads it from the start facts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SharedThreadChild {
    pub seats: ThreadSeats,
    pub pool: ChildPool,
    pub recycle_above: MemoryLimit,
    /// As [`SharedAsyncChild::max_drain_time`].
    pub max_drain_time: MaxDrainTimeMicros,
    /// As [`SharedAsyncChild::database_step_connections`].
    pub database_step_connections: DatabaseStepConnections,
}

/// The kind of a child. It decides which frames the child takes after its
/// ready frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildKind {
    Isolated(IsolatedChild),
    SharedAsync(SharedAsyncChild),
    SharedThread(SharedThreadChild),
    /// A child that runs the event handlers of the app. It runs no task:
    /// it takes `events` frames and no run frame, and writes nothing to the
    /// database itself.
    Handler,
}

/// How the server sessions of `database_url` are pooled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerSessions {
    /// A direct server or PgBouncer session pooling: each connection keeps
    /// its server session.
    Kept,
    /// `database_url` is a PgBouncer transaction-pool endpoint: a connection
    /// sends unnamed statements only (Python `prepare_threshold=None`).
    /// `session_database_url` is the session URL of the parent's config,
    /// which [`PostgresConfig::validate`] requires in this mode.
    PgBouncerTransactionMode { session_database_url: DatabaseUrl },
}

/// The connection settings of the parent's config that each connection of
/// a child takes (Python `PostgresConfig.pooled_connect_args`,
/// `clients/python/perennial/core/models/broker.py:384-395`, sent as the `connect_kwargs` of
/// the init frame).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildConnection {
    pub tcp_keepalives: TcpKeepalivesConfig,
    pub tcp_user_timeout: TcpUserTimeoutConfig,
    /// When the pool of the child closes an idle connection.
    pub pool_idle_close: PoolIdleClose,
    pub server_sessions: ServerSessions,
    /// Whether the child logs each statement that it runs, as the worker does
    /// ([`PostgresConfig::echo`]).
    pub(crate) statement_log: StatementLog,
}

impl ChildConnection {
    /// The connection settings of `config`.
    ///
    /// Errors: the [`PostgresConfigError`] of [`PostgresConfig::validate`].
    pub fn of_config(config: &PostgresConfig) -> Result<Self, PostgresConfigError> {
        config.validate()?;
        let server_sessions = match &config.session_database {
            SessionDatabase::SameAsDatabaseUrl => ServerSessions::Kept,
            SessionDatabase::Separate { url } => ServerSessions::PgBouncerTransactionMode {
                session_database_url: DatabaseUrl::new(url.clone()),
            },
        };
        Ok(Self {
            tcp_keepalives: config
                .tcp_keepalives
                .checked()
                .expect("PostgresConfig::validate checked the keepalive values"),
            tcp_user_timeout: config
                .tcp_user_timeout
                .checked()
                .expect("PostgresConfig::validate checked the TCP user timeout"),
            pool_idle_close: config.pool_idle_close,
            server_sessions,
            statement_log: StatementLog::from_echo(config.echo),
        })
    }
}

/// The defaults of [`PostgresConfig`]: keepalives on (30 s idle, 10 s
/// interval, 3 probes), a 30 s TCP user timeout, idle connections closed after
/// [`POOL_IDLE_CLOSE_DEFAULT_SECONDS`], kept server sessions, and no statement
/// log.
impl Default for ChildConnection {
    fn default() -> Self {
        Self {
            tcp_keepalives: TcpKeepalivesConfig::default(),
            tcp_user_timeout: TcpUserTimeoutConfig::default(),
            pool_idle_close: PoolIdleClose::after_seconds(POOL_IDLE_CLOSE_DEFAULT_SECONDS),
            server_sessions: ServerSessions::Kept,
            statement_log: StatementLog::Off,
        }
    }
}

/// The first frame to a child: everything it needs to boot. The protocol
/// version is always [`PROTOCOL_VERSION`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitFrame {
    pub program: ChildProgram,
    pub log_level: ChildLogLevel,
    /// Present only when the child opens its own database pool; `None` for
    /// plain task children (zero child database connections).
    pub database: Option<ChildDatabaseInit>,
    pub process_name: String,
    pub child_kind: ChildKind,
    /// The start hook that the child runs before it takes work, with its
    /// time limit, or none.
    pub start_hook: StartHookLimit,
    /// The registered stored value limit of the cluster: the largest value
    /// that the child sends to be stored.
    pub stored_value_limit: StoredValueLimitBytes,
    /// Whether the client that serves the worker runs the creating calls. A
    /// child that runs a wake-up refuses the creating calls of its inline
    /// steps by it. The creating calls of a task run in the worker parent.
    pub sends_and_starts: SendsAndStarts,
    /// Whether the child sends the feed events that it commits to the
    /// parent, for the handlers of the app.
    pub notice_forwarding: NoticeForwarding,
    /// The worker's setting for the spans of the attempts that it ends. The
    /// handler child builds its span maker from it; a task child ignores it
    /// and gets [`WorkerEndedSpans::NoSpans`].
    pub ended_spans: WorkerEndedSpans,
    /// The app that the worker serves. A child whose program serves another
    /// one reports it and takes no work.
    pub served_app: ServedApp,
}

/// Whether a child runs the app's start hook before it takes work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartHookLimit {
    /// The child runs the app's start hook, for at most this long; a hook
    /// that runs longer ends the child with exit code 173.
    Within(StartHookMicros),
    /// The child runs no start hook.
    NoStartHook,
}

/// Stored options of a claimed row that the worker cannot use. The child
/// sets the row RUNNING and fails the task with `TASK_RUN_RECORD_UNREADABLE`
/// before it resolves the task. No task code runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredOptionsRefusal {
    /// The stored `task_options` text does not parse, or is not an object,
    /// or its `retry_policy` does not validate (the reason starts with
    /// `stored retry_policy does not validate: `, as Python's).
    OptionsUnreadable(RefusalReason),
    /// The stored `timeout_micros` is not a whole number inside its bounds, or a
    /// shared class has none.
    TimeoutValueInvalid(RefusalReason),
    /// The stored `cancel_grace_micros` of a `SHARED_ASYNC` row is missing, or
    /// the stored `cancel_grace_micros` of a `SHARED_ASYNC` or `ISOLATED` row is
    /// outside its bounds.
    CancelGraceInvalid(RefusalReason),
}

/// What an isolated child does with the task of a run frame. The parent
/// holds the deadline of an isolated task, so the frame carries none; it
/// carries `cancel_grace_micros` so the child waits the task's cancel grace
/// (or the core default when none is declared) for left work before
/// cancelling it, matching shared async children.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IsolatedWork {
    Run {
        cancel_grace_micros: CancelGraceMicros,
    },
    Refusal(StoredOptionsRefusal),
}

/// What a seat of a shared child does with the task of a run. A shared
/// async child takes `AsyncTask` or `Refusal`, a shared thread child
/// `ThreadTask` or `Refusal`; any other work is a bad parent frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SharedWork {
    /// The child cancels the task `timeout_micros` after it starts it; the task
    /// then gets `cancel_grace_micros` to stop.
    AsyncTask {
        timeout_micros: TaskTimeoutMicros,
        cancel_grace_micros: CancelGraceMicros,
    },
    /// The child reports the deadline `timeout_micros` after it takes the run;
    /// a thread cannot be cancelled.
    ThreadTask {
        timeout_micros: TaskTimeoutMicros,
    },
    Refusal(StoredOptionsRefusal),
}

/// Run one already-begun attempt in an isolated child. The body is the decoded
/// task input; for a hook task run (`origin` 5 or 6), the end hook input text
/// that the parent built from the run's subject
/// ([`perennial_core_store::workflow_engine::hooks::input_text`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunFrame {
    pub task_id: Uuid,
    pub task_name: String,
    /// The queue of the task row.
    pub queue_name: QueueName,
    /// The attempt number (`1..=32767`).
    pub attempt: AttemptNumber,
    /// The retry budget (`max_attempts - 1`).
    pub max_retries: MaxRetries,
    /// Registered numeric worker id that owns the begun attempt.
    pub worker_id: i32,
    /// Monotonic `perennial_claim_generation` fence committed by parent batch `begin`.
    pub claim_generation: i64,
    /// Committed `begun_at` timestamp from parent batch `begin`.
    pub begun_at: DateTime<Utc>,
    /// Partition retention class id of the task run.
    pub retention_class_id: i16,
    /// The codec root of the run's tree
    /// ([`perennial_core_model::core::value_codec::value_tree_root`]): the root of every
    /// value that an attempt call of the run writes. The child gives it to
    /// no call: the parent holds it for the run.
    pub tree_root: Uuid,
    /// The first task run of the operation chain of the run
    /// ([`perennial_core_model::core::task::fencing::operation_chain_root`]): the id that the
    /// body gives as its operation key.
    pub operation_chain_root: Uuid,
    /// Task run origin (`1..=8`).
    pub origin: i16,
    /// The workflow node that the task run is: the claim knows it.
    pub workflow: RunWorkflow,
    /// The rerun epoch, the origin and the root origin of the task run.
    pub lineage: AttemptLineage,
    pub work: IsolatedWork,
    /// The trace carrier that the send stored on the task row.
    pub trace: RunTrace,
    pub input: TaskInputText,
}

impl RunFrame {
    /// The attempt facts of the run: its task id, attempt number and retry
    /// budget.
    pub(crate) fn task_attempt(&self) -> TaskAttempt {
        TaskAttempt::new(
            self.task_id,
            self.operation_chain_root,
            self.attempt,
            self.max_retries,
        )
        .placed(AttemptPlace::Claimed(ClaimedPlace {
            worker_id: self.worker_id,
            retention_class_id: self.retention_class_id,
            origin_code: self.origin,
        }))
        .with_lineage(self.lineage.clone())
    }

    /// The typed codec root of this run's tree: workflow-owned origins (`4`,
    /// `5`, `6`) root at a workflow run; all other task origins root at a task
    /// run.
    pub fn codec_root(&self) -> CodecRoot {
        codec_root_of_origin(self.origin, self.tree_root)
    }
}

/// Run one already-begun attempt on a free seat of a shared child. Every frame
/// of the child about this run carries `dispatch`. The body is as the body of
/// [`RunFrame`]: the decoded task input, or a hook task run's end hook input
/// text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedRunFrame {
    pub dispatch: DispatchNumber,
    pub task_id: Uuid,
    pub task_name: String,
    /// As [`RunFrame::queue_name`].
    pub queue_name: QueueName,
    /// As [`RunFrame::attempt`].
    pub attempt: AttemptNumber,
    /// As [`RunFrame::max_retries`].
    pub max_retries: MaxRetries,
    /// As [`RunFrame::worker_id`].
    pub worker_id: i32,
    /// As [`RunFrame::claim_generation`].
    pub claim_generation: i64,
    /// As [`RunFrame::begun_at`].
    pub begun_at: DateTime<Utc>,
    /// As [`RunFrame::retention_class_id`].
    pub retention_class_id: i16,
    /// As [`RunFrame::tree_root`].
    pub tree_root: Uuid,
    /// As [`RunFrame::operation_chain_root`].
    pub operation_chain_root: Uuid,
    /// As [`RunFrame::origin`].
    pub origin: i16,
    /// As [`RunFrame::workflow`].
    pub workflow: RunWorkflow,
    /// As [`RunFrame::lineage`].
    pub lineage: AttemptLineage,
    pub work: SharedWork,
    /// As [`RunFrame::trace`].
    pub trace: RunTrace,
    pub input: TaskInputText,
}

/// The codec root of the tree `tree_root` of a task run whose origin has the
/// stored code `origin`: a workflow-owned origin roots at a workflow run, any
/// other origin at a task run. Pure.
///
/// Panics on a code outside `1..=8`: frame decode refuses such a code, so a
/// frame that holds one was built wrong.
pub(super) fn codec_root_of_origin(origin: i16, tree_root: Uuid) -> CodecRoot {
    let Some(origin) = TaskRunOrigin::from_db_code(origin) else {
        panic!("a run frame has the origin {origin}, outside 1 to 8");
    };
    match origin.has_workflow_owner() {
        true => CodecRoot::workflow_run(tree_root),
        false => CodecRoot::task_run(tree_root),
    }
}

impl SharedRunFrame {
    /// The typed codec root of this run's tree: as [`RunFrame::codec_root`].
    pub fn codec_root(&self) -> CodecRoot {
        codec_root_of_origin(self.origin, self.tree_root)
    }
}

/// Lifecycle events for a handler child, in the order that the core emitted
/// them. Sent only to a handler child. The body is the JSON array of their
/// wire forms.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventsFrame {
    pub events: EventBatch,
}

/// The run that a `cancel_run` frame names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelTarget {
    /// The run of an isolated child, by its task.
    Isolated { task_id: Uuid },
    /// A run on a seat of a shared child.
    Shared(RunRef),
}

/// Why the parent stops a run with `cancel_run`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelRunCause {
    /// An operator cancelled the task run (`stop_cause = 3`).
    Operator,
    /// Owning workflow run entered ending (`stop_cause = 4`).
    WorkflowEnding,
    /// Owning workflow code called `stop_steps` (`stop_cause = 6`).
    WorkflowStopSteps,
    /// Another run cancelled the task run (`stop_cause = 7`).
    RunCancel,
    /// The claim fence of the attempt was lost.
    ClaimLost,
    /// The wake-up reached its `wake_up_time_limit`.
    WakeUpTimeLimit,
    /// The worker is draining; cooperative task code may finish cleanly
    /// before `shutdown_wait_limit`.
    WorkerDraining,
    /// The timeout of the run passed. Only the run of an isolated child gets
    /// this cause: a shared child holds the deadlines of its runs itself.
    Timeout,
}

impl CancelRunCause {
    fn as_str(self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::WorkflowEnding => "workflow_ending",
            Self::WorkflowStopSteps => "workflow_stop_steps",
            Self::RunCancel => "run_cancel",
            Self::ClaimLost => "claim_lost",
            Self::WakeUpTimeLimit => "wake_up_time_limit",
            Self::WorkerDraining => "worker_draining",
            Self::Timeout => "timeout",
        }
    }
}

/// The wire text of a workflow form. Pure.
fn workflow_form_text(form: WorkflowForm) -> &'static str {
    match form {
        WorkflowForm::Graph => "graph",
        WorkflowForm::DurableFunction => "durable_function",
    }
}

/// How long a child may run the runs it holds without a newer confirmation
/// of their claims by the parent. The parent sends it with each run frame
/// and renews it after each covered beat pass (`run_lease`). The child
/// counts it on its monotonic clock from the receipt of the frame. When it
/// ends while the child holds a run, the child ends its process with
/// [`super::RUN_LEASE_ENDED_EXIT_CODE`]; a child with no run ignores it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunLease {
    /// The lease ends `remaining_micros` after the receipt of the frame: the
    /// parent's fail-closed window less the time since the coverage start
    /// of its newest covered beat pass.
    Until { remaining_micros: RunLeaseMicros },
    /// No lease: no reaper of this worker fails RUNNING rows
    /// (`fail_stale_running` off), so nothing needs the guard.
    NotEnforced,
}

impl RunLease {
    /// The time the lease leaves after the receipt of its frame, or `None`
    /// for [`RunLease::NotEnforced`]. Pure.
    pub fn remaining(self) -> Option<Duration> {
        match self {
            Self::Until { remaining_micros } => Some(Duration::from_micros(remaining_micros.get())),
            Self::NotEnforced => None,
        }
    }

    /// The lease that is left once `waited` more passed: less by that time, and
    /// never below 0. Pure.
    fn after(self, waited: Duration) -> Self {
        match self {
            Self::Until { remaining_micros } => {
                let waited = u64::try_from(waited.as_micros()).unwrap_or(u64::MAX);
                let left = remaining_micros.get().saturating_sub(waited);
                match RunLeaseMicros::new(left) {
                    Some(remaining_micros) => Self::Until { remaining_micros },
                    None => unreachable!("a shorter lease is within the bound of its frame"),
                }
            }
            Self::NotEnforced => Self::NotEnforced,
        }
    }
}

/// Run one already-begun workflow wake-up in a child process (isolated or shared seat).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpFrame {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub workflow_version_id: i32,
    pub pending_version_id: Option<i32>,
    /// The workflow whose code the child runs: the version that the wake-up
    /// runs (the pending version of a move, else the run's version).
    pub workflow_name: String,
    pub workflow_version: i16,
    /// The form of the workflow: the engine that the child runs.
    pub form: WorkflowForm,
    /// The step limit of one segment of a durable function version, from its
    /// checked declaration; `None` for a graph.
    pub max_steps_per_segment: Option<SegmentStepLimit>,
    /// The facts that the begin of the wake-up read under the run's row lock.
    pub run_state: WorkflowRunState,
    pub wake_up_placement: i16,
    pub wake_up_crash_count: i16,
    pub wake_up_suspect_count: i16,
    pub deadline: Option<DateTime<Utc>>,
    pub end_window_ends_at: Option<DateTime<Utc>>,
    /// The begin closed an older generation that had not recorded its end.
    pub had_older_running_defect: bool,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub began_at: DateTime<Utc>,
    pub wake_up_time_limit_micros: u64,
    pub wake_up_time_slice_micros: u64,
    pub wake_up_linger_micros: u64,
    pub cancel_grace_micros: u64,
    pub wake_up_crash_limit: i16,
    pub trace: RunTrace,
    /// The trace id of the run span tree.
    pub run_trace_id: Uuid,
    /// The span id of the run span.
    pub run_span_id: i64,
    /// The span id of this wake-up.
    pub wake_up_span_id: i64,
}

/// A frame from the worker parent to a child.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParentFrame {
    Init(InitFrame),
    /// Run one task in an isolated child, with the first run lease of the
    /// run, computed when the frame is sent.
    Run {
        run: RunFrame,
        run_lease: RunLease,
    },
    /// Run one task on a free seat of a shared child, with the run lease
    /// computed when the frame is sent.
    SharedRun {
        run: SharedRunFrame,
        run_lease: RunLease,
    },
    /// Run one already-begun workflow wake-up in an isolated child process.
    RunWakeUp {
        wake_up: WakeUpFrame,
        run_lease: RunLease,
    },
    /// Run one already-begun workflow wake-up on a free seat of a shared child.
    SharedRunWakeUp {
        dispatch: DispatchNumber,
        wake_up: WakeUpFrame,
        run_lease: RunLease,
    },
    /// Wake a lingering wake-up because new inbox/change work arrived for it.
    WakeUpLingerWake {
        workflow_run_id: Uuid,
        claim_generation: i64,
    },
    /// Ask a lingering wake-up to suspend immediately so its seat serves queued work.
    SuspendLingerNow {
        workflow_run_id: Uuid,
        claim_generation: i64,
    },
    /// Stop a running wake-up for `cause`.
    CancelWakeUp {
        workflow_run_id: Uuid,
        claim_generation: i64,
        cause: WakeUpCancelCause,
    },
    /// Stop the run `target` for `cause`: an operator cancelled its task, its
    /// claim is lost, or the timeout of an isolated run passed. The child
    /// gives the cancel, with its cause, to the
    /// task code and reports the end of the run as cancelled. A cancel of a
    /// run that the child does not run (it ended while the frame was on its
    /// way) is ignored. No body.
    CancelRun {
        target: CancelTarget,
        cause: CancelRunCause,
    },
    /// The renewed run lease of every run that the child holds. Sent to
    /// each child that holds a run after each covered beat pass. No body.
    RunLease(RunLease),
    Events(EventsFrame),
    /// The answer to a call of a task attempt: no run lease, no seat state.
    AttemptReply(AttemptReplyFrame),
    /// The facts of the span of an attempt that the worker ended. Sent to a
    /// handler child only. No body.
    WorkerEndedSpan(WorkerEndedSpanFrame),
    /// Exit normally. Sent only to a child with no task.
    Stop,
}

/// Why a child refuses a parent frame.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParentFrameRefusal {
    /// The child exits with the bad-frame code.
    #[error(transparent)]
    Malformed(#[from] MalformedFrame),
    /// Only an init frame gives this; the child exits with the
    /// protocol-mismatch code.
    #[error(transparent)]
    ProtocolMismatch(ProtocolMismatch),
}

fn protocol_refusal(check: ProtocolCheck) -> ParentFrameRefusal {
    match check {
        ProtocolCheck::Mismatch(mismatch) => ParentFrameRefusal::ProtocolMismatch(mismatch),
        ProtocolCheck::Malformed(malformed) => ParentFrameRefusal::Malformed(malformed),
    }
}

// ---------------------------------------------------------------------------
// Encoding
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct DatabaseInitWire<'a> {
    database_url: &'a str,
    connection: ConnectionWire<'a>,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ServedAppWire<'a> {
    OfClient {
        definitions: Vec<ServedDefinitionWire<'a>>,
    },
    NoClient,
}

/// The digest of each field of one definition, by the name of the field.
type FieldDigestsWire = BTreeMap<&'static str, String>;

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ServedDefinitionWire<'a> {
    Task {
        name: &'a str,
        fields: FieldDigestsWire,
    },
    Workflow {
        name: &'a str,
        fields: FieldDigestsWire,
    },
    WorkflowVersion {
        name: &'a str,
        version: i16,
        fields: FieldDigestsWire,
    },
    Schedule {
        name: &'a str,
        fields: FieldDigestsWire,
    },
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ParentWire<'a> {
    Init {
        protocol: u32,
        program: ProgramWire<'a>,
        log_level: &'static str,
        database: Option<DatabaseInitWire<'a>>,
        process_name: &'a str,
        child_kind: ChildKindWire,
        start_hook: StartHookWire,
        stored_value_limit_bytes: u64,
        sends_and_starts: &'static str,
        notice_forwarding: &'static str,
        ended_spans: EndedSpansWire<'a>,
        served_app: ServedAppWire<'a>,
    },
    Run {
        task_id: Uuid,
        task_name: &'a str,
        queue_name: &'a str,
        attempt: u32,
        max_retries: u32,
        worker_id: i32,
        claim_generation: i64,
        begun_at: String,
        retention_class_id: i16,
        tree_root: Uuid,
        operation_chain_root: Uuid,
        origin: i16,
        workflow: WorkflowWire,
        lineage: LineageWire<'a>,
        work: IsolatedWorkWire<'a>,
        trace: TraceWire<'a>,
        run_lease: RunLeaseWire,
    },
    SharedRun {
        dispatch: u64,
        task_id: Uuid,
        task_name: &'a str,
        queue_name: &'a str,
        attempt: u32,
        max_retries: u32,
        worker_id: i32,
        claim_generation: i64,
        begun_at: String,
        retention_class_id: i16,
        tree_root: Uuid,
        operation_chain_root: Uuid,
        origin: i16,
        workflow: WorkflowWire,
        lineage: LineageWire<'a>,
        work: SharedWorkWire<'a>,
        trace: TraceWire<'a>,
        run_lease: RunLeaseWire,
    },
    CancelRun {
        target: CancelTargetWire,
        cause: &'static str,
    },
    RunWakeUp {
        workflow_run_id: Uuid,
        retention_class_id: i16,
        workflow_version_id: i32,
        pending_version_id: Option<i32>,
        workflow_name: &'a str,
        workflow_version: i16,
        form: &'static str,
        max_steps_per_segment: Option<i32>,
        run_state: &'static str,
        wake_up_placement: i16,
        wake_up_crash_count: i16,
        wake_up_suspect_count: i16,
        deadline: Option<String>,
        end_window_ends_at: Option<String>,
        had_older_running_defect: bool,
        worker_id: i32,
        claim_generation: i64,
        begun_at: String,
        wake_up_time_limit_micros: u64,
        wake_up_time_slice_micros: u64,
        wake_up_linger_micros: u64,
        cancel_grace_micros: u64,
        wake_up_crash_limit: i16,
        trace: TraceWire<'a>,
        run_trace_id: Uuid,
        run_span_id: u64,
        wake_up_span_id: u64,
        run_lease: RunLeaseWire,
    },
    SharedRunWakeUp {
        dispatch: u64,
        workflow_run_id: Uuid,
        retention_class_id: i16,
        workflow_version_id: i32,
        pending_version_id: Option<i32>,
        workflow_name: &'a str,
        workflow_version: i16,
        form: &'static str,
        max_steps_per_segment: Option<i32>,
        run_state: &'static str,
        wake_up_placement: i16,
        wake_up_crash_count: i16,
        wake_up_suspect_count: i16,
        deadline: Option<String>,
        end_window_ends_at: Option<String>,
        had_older_running_defect: bool,
        worker_id: i32,
        claim_generation: i64,
        begun_at: String,
        wake_up_time_limit_micros: u64,
        wake_up_time_slice_micros: u64,
        wake_up_linger_micros: u64,
        cancel_grace_micros: u64,
        wake_up_crash_limit: i16,
        trace: TraceWire<'a>,
        run_trace_id: Uuid,
        run_span_id: u64,
        wake_up_span_id: u64,
        run_lease: RunLeaseWire,
    },
    WakeUpLingerWake {
        workflow_run_id: Uuid,
        claim_generation: i64,
    },
    SuspendLingerNow {
        workflow_run_id: Uuid,
        claim_generation: i64,
    },
    CancelWakeUp {
        workflow_run_id: Uuid,
        claim_generation: i64,
        cause: &'static str,
    },
    RunLease {
        lease: RunLeaseWire,
    },
    Events,
    AttemptReply {
        call_id: u64,
        reply: AttemptReplyWire,
    },
    WorkerEndedSpan {
        task_id: Uuid,
        task_name: &'a str,
        queue_name: &'a str,
        attempt: u32,
        worker_id: &'a str,
        child_execution: serde_json::Value,
        seat_end: &'static str,
        error_code: &'static str,
        started_at: String,
        ended_at: String,
        trace: TraceWire<'a>,
        workflow: WorkflowWire,
    },
    Stop,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum AttemptReplyWire {
    Answered { meta_bytes: u64 },
    Refused { meta_bytes: u64 },
    ParentDefect,
}

/// The reply object of an `attempt_reply` frame. Pure.
fn attempt_reply_wire(reply: &AttemptReplyFrame) -> AttemptReplyWire {
    let meta_bytes = reply.meta_len() as u64;
    match reply.kind() {
        ReplyKind::Answered => AttemptReplyWire::Answered { meta_bytes },
        ReplyKind::Refused => AttemptReplyWire::Refused { meta_bytes },
        ReplyKind::ParentDefect => AttemptReplyWire::ParentDefect,
    }
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum RunLeaseWire {
    Until { remaining_micros: u64 },
    NotEnforced,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum CancelTargetWire {
    Isolated { task_id: Uuid },
    Shared { dispatch: u64, task_id: Uuid },
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ProgramWire<'a> {
    Python {
        app_locator: &'a str,
        imports: &'a [String],
        sys_path_roots: &'a [String],
        parent_sys_path: &'a [String],
        parent_argv: &'a [String],
    },
    Host,
}

#[derive(Serialize)]
struct ConnectionWire<'a> {
    tcp_keepalives: KeepalivesWire,
    tcp_user_timeout: UserTimeoutWire,
    pool_idle_close: IdleCloseWire,
    server_sessions: ServerSessionsWire<'a>,
    statement_log: &'static str,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum KeepalivesWire {
    Off,
    On {
        idle_seconds: u32,
        interval_seconds: u32,
        probes: u32,
    },
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum UserTimeoutWire {
    SystemDefault,
    After { microseconds: u64 },
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum IdleCloseWire {
    Never,
    After { microseconds: u64 },
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ServerSessionsWire<'a> {
    Kept,
    #[serde(rename = "pgbouncer_transaction_mode")]
    PgBouncerTransactionMode {
        session_database_url: &'a str,
    },
}

#[derive(Serialize)]
struct PoolWire {
    min_size: u64,
    max_size: u64,
    check: bool,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum MemoryLimitWire {
    Off,
    AtBytes { bytes: u64 },
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ChildKindWire {
    Isolated {
        pool: PoolWire,
    },
    SharedAsync {
        seats: u64,
        pool: PoolWire,
        executor_threads: u64,
        max_drain_time_micros: u64,
        database_step_connections: u64,
    },
    SharedThread {
        seats: u64,
        pool: PoolWire,
        recycle_above: MemoryLimitWire,
        max_drain_time_micros: u64,
        database_step_connections: u64,
    },
    Handler,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum WorkflowWire {
    NotInWorkflow,
    InWorkflow {
        workflow_id: Uuid,
        step_seq: u32,
        root_workflow_id: Uuid,
    },
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum EndedSpansWire<'a> {
    MakeSpans { endpoint: &'a str },
    NoSpans,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum StartHookWire {
    Within { max_micros: u64 },
    NoStartHook,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum TraceWire<'a> {
    Carrier { text: &'a str },
    NoCarrier,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum RefusalWire<'a> {
    OptionsUnreadable { reason: &'a str },
    ValueInvalid { reason: &'a str },
    GraceInvalid { reason: &'a str },
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum IsolatedWorkWire<'a> {
    Run { cancel_grace_micros: u64 },
    Refusal { refusal: RefusalWire<'a> },
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum SharedWorkWire<'a> {
    Task {
        timeout_micros: u64,
        cancel_grace_micros: u64,
    },
    ThreadTask {
        timeout_micros: u64,
    },
    Refusal {
        refusal: RefusalWire<'a>,
    },
}

fn program_wire(program: &ChildProgram) -> ProgramWire<'_> {
    match program {
        ChildProgram::Python(python) => ProgramWire::Python {
            app_locator: &python.app_locator,
            imports: &python.imports,
            sys_path_roots: &python.sys_path_roots,
            parent_sys_path: &python.parent_sys_path,
            parent_argv: &python.parent_argv,
        },
        ChildProgram::Host => ProgramWire::Host,
    }
}

fn connection_wire(connection: &ChildConnection) -> ConnectionWire<'_> {
    ConnectionWire {
        tcp_keepalives: match connection.tcp_keepalives {
            TcpKeepalivesConfig::Off => KeepalivesWire::Off,
            TcpKeepalivesConfig::On {
                idle_seconds,
                interval_seconds,
                probes,
            } => KeepalivesWire::On {
                idle_seconds: idle_seconds.get(),
                interval_seconds: interval_seconds.get(),
                probes: probes.get(),
            },
        },
        tcp_user_timeout: match connection.tcp_user_timeout {
            TcpUserTimeoutConfig::SystemDefault => UserTimeoutWire::SystemDefault,
            TcpUserTimeoutConfig::After { microseconds } => UserTimeoutWire::After {
                microseconds: microseconds.get(),
            },
        },
        pool_idle_close: match connection.pool_idle_close {
            PoolIdleClose::Never => IdleCloseWire::Never,
            PoolIdleClose::AfterMicroseconds { microseconds } => IdleCloseWire::After {
                microseconds: microseconds.get(),
            },
        },
        server_sessions: match &connection.server_sessions {
            ServerSessions::Kept => ServerSessionsWire::Kept,
            ServerSessions::PgBouncerTransactionMode {
                session_database_url,
            } => ServerSessionsWire::PgBouncerTransactionMode {
                session_database_url: session_database_url.as_str(),
            },
        },
        statement_log: statement_log_text(connection.statement_log),
    }
}

/// The wire text of the statement log setting. Pure.
const fn statement_log_text(setting: StatementLog) -> &'static str {
    match setting {
        StatementLog::Info => "info",
        StatementLog::Off => "off",
    }
}

fn pool_wire(pool: ChildPool) -> PoolWire {
    PoolWire {
        min_size: pool.min_size.get(),
        max_size: pool.max_size.get(),
        check: pool.check,
    }
}

fn memory_limit_wire(limit: MemoryLimit) -> MemoryLimitWire {
    match limit {
        MemoryLimit::Off => MemoryLimitWire::Off,
        MemoryLimit::AtBytes(bytes) => MemoryLimitWire::AtBytes { bytes: bytes.get() },
    }
}

fn child_kind_wire(kind: ChildKind) -> ChildKindWire {
    match kind {
        ChildKind::Isolated(child) => ChildKindWire::Isolated {
            pool: pool_wire(child.pool),
        },
        ChildKind::SharedAsync(child) => ChildKindWire::SharedAsync {
            seats: child.seats.get(),
            pool: pool_wire(child.pool),
            executor_threads: child.executor_threads.get(),
            max_drain_time_micros: child.max_drain_time.get(),
            database_step_connections: child.database_step_connections.get(),
        },
        ChildKind::SharedThread(child) => ChildKindWire::SharedThread {
            seats: child.seats.get(),
            pool: pool_wire(child.pool),
            recycle_above: memory_limit_wire(child.recycle_above),
            max_drain_time_micros: child.max_drain_time.get(),
            database_step_connections: child.database_step_connections.get(),
        },
        ChildKind::Handler => ChildKindWire::Handler,
    }
}

fn workflow_wire(workflow: RunWorkflow) -> WorkflowWire {
    match workflow {
        RunWorkflow::NotInWorkflow => WorkflowWire::NotInWorkflow,
        RunWorkflow::InWorkflow {
            workflow_id,
            step_seq,
            root_workflow_id,
        } => WorkflowWire::InWorkflow {
            workflow_id,
            step_seq: step_seq.get(),
            root_workflow_id,
        },
    }
}

/// The wire text of the sends and starts setting. Pure.
const fn sends_and_starts_text(setting: SendsAndStarts) -> &'static str {
    match setting {
        SendsAndStarts::Allowed => "allowed",
        SendsAndStarts::TurnedOff => "turned_off",
    }
}

fn ended_spans_wire(spans: &WorkerEndedSpans) -> EndedSpansWire<'_> {
    match spans {
        WorkerEndedSpans::MakeSpans { endpoint } => EndedSpansWire::MakeSpans {
            endpoint: endpoint.as_str(),
        },
        WorkerEndedSpans::NoSpans => EndedSpansWire::NoSpans,
    }
}

fn served_app_wire(app: &ServedApp) -> ServedAppWire<'_> {
    match app {
        ServedApp::OfClient(served) => ServedAppWire::OfClient {
            definitions: served
                .iter()
                .map(|(name, fields)| served_definition_wire(name, fields))
                .collect(),
        },
        ServedApp::NoClient => ServedAppWire::NoClient,
    }
}

fn served_definition_wire<'a>(
    name: &'a DefinitionName,
    fields: &DefinitionFields,
) -> ServedDefinitionWire<'a> {
    let fields: FieldDigestsWire = fields
        .iter()
        .map(|(field, digest)| (field.as_str(), digest.to_hex()))
        .collect();
    match name {
        DefinitionName::Task(name) => ServedDefinitionWire::Task { name, fields },
        DefinitionName::Workflow(name) => ServedDefinitionWire::Workflow { name, fields },
        DefinitionName::WorkflowVersion { workflow, version } => {
            ServedDefinitionWire::WorkflowVersion {
                name: workflow,
                version: *version,
                fields,
            }
        }
        DefinitionName::Schedule(name) => ServedDefinitionWire::Schedule { name, fields },
    }
}

fn start_hook_wire(limit: StartHookLimit) -> StartHookWire {
    match limit {
        StartHookLimit::Within(max) => StartHookWire::Within {
            max_micros: max.get(),
        },
        StartHookLimit::NoStartHook => StartHookWire::NoStartHook,
    }
}

fn trace_wire(trace: &RunTrace) -> TraceWire<'_> {
    match trace {
        RunTrace::Carrier { text } => TraceWire::Carrier {
            text: text.as_str(),
        },
        RunTrace::NoCarrier => TraceWire::NoCarrier,
    }
}

fn refusal_wire(refusal: &StoredOptionsRefusal) -> RefusalWire<'_> {
    match refusal {
        StoredOptionsRefusal::OptionsUnreadable(reason) => RefusalWire::OptionsUnreadable {
            reason: reason.as_str(),
        },
        StoredOptionsRefusal::TimeoutValueInvalid(reason) => RefusalWire::ValueInvalid {
            reason: reason.as_str(),
        },
        StoredOptionsRefusal::CancelGraceInvalid(reason) => RefusalWire::GraceInvalid {
            reason: reason.as_str(),
        },
    }
}

fn isolated_work_wire(work: &IsolatedWork) -> IsolatedWorkWire<'_> {
    match work {
        IsolatedWork::Run {
            cancel_grace_micros,
        } => IsolatedWorkWire::Run {
            cancel_grace_micros: cancel_grace_micros.get(),
        },
        IsolatedWork::Refusal(refusal) => IsolatedWorkWire::Refusal {
            refusal: refusal_wire(refusal),
        },
    }
}

fn run_lease_wire(lease: RunLease) -> RunLeaseWire {
    match lease {
        RunLease::Until { remaining_micros } => RunLeaseWire::Until {
            remaining_micros: remaining_micros.get(),
        },
        RunLease::NotEnforced => RunLeaseWire::NotEnforced,
    }
}

fn cancel_target_wire(target: CancelTarget) -> CancelTargetWire {
    match target {
        CancelTarget::Isolated { task_id } => CancelTargetWire::Isolated { task_id },
        CancelTarget::Shared(run) => CancelTargetWire::Shared {
            dispatch: run.dispatch.get(),
            task_id: run.task_id,
        },
    }
}

fn shared_work_wire(work: &SharedWork) -> SharedWorkWire<'_> {
    match work {
        SharedWork::AsyncTask {
            timeout_micros,
            cancel_grace_micros,
        } => SharedWorkWire::Task {
            timeout_micros: timeout_micros.get(),
            cancel_grace_micros: cancel_grace_micros.get(),
        },
        SharedWork::ThreadTask { timeout_micros } => SharedWorkWire::ThreadTask {
            timeout_micros: timeout_micros.get(),
        },
        SharedWork::Refusal(refusal) => SharedWorkWire::Refusal {
            refusal: refusal_wire(refusal),
        },
    }
}

/// Encode a parent frame. `Err`: the metadata or the input is over a bound
/// of the header; nothing is sent then.
pub fn encode_parent_frame(frame: &ParentFrame) -> Result<EncodedFrame<'_>, FrameEncodeError> {
    encode_waited_parent_frame(frame, Duration::ZERO)
}

/// [`encode_parent_frame`] for a frame that waited for `waited` since it was
/// made: its run lease, if it carries one, has that time less, so the child
/// never counts a longer lease than its worker has.
pub fn encode_waited_parent_frame(
    frame: &ParentFrame,
    waited: Duration,
) -> Result<EncodedFrame<'_>, FrameEncodeError> {
    match frame {
        ParentFrame::Init(init) => pack(
            &ParentWire::Init {
                protocol: PROTOCOL_VERSION,
                program: program_wire(&init.program),
                log_level: init.log_level.as_str(),
                database: init.database.as_ref().map(|db| DatabaseInitWire {
                    database_url: db.database_url.as_str(),
                    connection: connection_wire(&db.connection),
                }),
                process_name: &init.process_name,
                child_kind: child_kind_wire(init.child_kind),
                start_hook: start_hook_wire(init.start_hook),
                stored_value_limit_bytes: init.stored_value_limit.get(),
                sends_and_starts: sends_and_starts_text(init.sends_and_starts),
                notice_forwarding: init.notice_forwarding.as_str(),
                ended_spans: ended_spans_wire(&init.ended_spans),
                served_app: served_app_wire(&init.served_app),
            },
            NO_BODY,
        ),
        ParentFrame::Run { run, run_lease } => pack(
            &ParentWire::Run {
                task_id: run.task_id,
                task_name: &run.task_name,
                queue_name: run.queue_name.as_str(),
                attempt: run.attempt.get(),
                max_retries: run.max_retries.get(),
                worker_id: run.worker_id,
                claim_generation: run.claim_generation,
                begun_at: time_text(&run.begun_at),
                retention_class_id: run.retention_class_id,
                tree_root: run.tree_root,
                operation_chain_root: run.operation_chain_root,
                origin: run.origin,
                workflow: workflow_wire(run.workflow),
                lineage: lineage_wire(&run.lineage),
                work: isolated_work_wire(&run.work),
                trace: trace_wire(&run.trace),
                run_lease: run_lease_wire(run_lease.after(waited)),
            },
            run.input.as_str().as_bytes(),
        ),
        ParentFrame::SharedRun { run, run_lease } => pack(
            &ParentWire::SharedRun {
                dispatch: run.dispatch.get(),
                task_id: run.task_id,
                task_name: &run.task_name,
                queue_name: run.queue_name.as_str(),
                attempt: run.attempt.get(),
                max_retries: run.max_retries.get(),
                worker_id: run.worker_id,
                claim_generation: run.claim_generation,
                begun_at: time_text(&run.begun_at),
                retention_class_id: run.retention_class_id,
                tree_root: run.tree_root,
                operation_chain_root: run.operation_chain_root,
                origin: run.origin,
                workflow: workflow_wire(run.workflow),
                lineage: lineage_wire(&run.lineage),
                work: shared_work_wire(&run.work),
                trace: trace_wire(&run.trace),
                run_lease: run_lease_wire(run_lease.after(waited)),
            },
            run.input.as_str().as_bytes(),
        ),
        ParentFrame::RunWakeUp { wake_up, run_lease } => pack(
            &ParentWire::RunWakeUp {
                workflow_run_id: wake_up.workflow_run_id,
                retention_class_id: wake_up.retention_class_id,
                workflow_version_id: wake_up.workflow_version_id,
                pending_version_id: wake_up.pending_version_id,
                workflow_name: &wake_up.workflow_name,
                workflow_version: wake_up.workflow_version,
                form: workflow_form_text(wake_up.form),
                max_steps_per_segment: wake_up.max_steps_per_segment.map(|limit| {
                    i32::try_from(limit.get()).expect("the segment limit fits in an i32")
                }),
                run_state: wake_up.run_state.as_str(),
                wake_up_placement: wake_up.wake_up_placement,
                wake_up_crash_count: wake_up.wake_up_crash_count,
                wake_up_suspect_count: wake_up.wake_up_suspect_count,
                deadline: wake_up.deadline.as_ref().map(time_text),
                end_window_ends_at: wake_up.end_window_ends_at.as_ref().map(time_text),
                had_older_running_defect: wake_up.had_older_running_defect,
                worker_id: wake_up.worker_id,
                claim_generation: wake_up.claim_generation,
                begun_at: time_text(&wake_up.began_at),
                wake_up_time_limit_micros: wake_up.wake_up_time_limit_micros,
                wake_up_time_slice_micros: wake_up.wake_up_time_slice_micros,
                wake_up_linger_micros: wake_up.wake_up_linger_micros,
                cancel_grace_micros: wake_up.cancel_grace_micros,
                wake_up_crash_limit: wake_up.wake_up_crash_limit,
                trace: trace_wire(&wake_up.trace),
                run_trace_id: wake_up.run_trace_id,
                run_span_id: wake_up.run_span_id as u64,
                wake_up_span_id: wake_up.wake_up_span_id as u64,
                run_lease: run_lease_wire(run_lease.after(waited)),
            },
            NO_BODY,
        ),
        ParentFrame::SharedRunWakeUp {
            dispatch,
            wake_up,
            run_lease,
        } => pack(
            &ParentWire::SharedRunWakeUp {
                dispatch: dispatch.get(),
                workflow_run_id: wake_up.workflow_run_id,
                retention_class_id: wake_up.retention_class_id,
                workflow_version_id: wake_up.workflow_version_id,
                pending_version_id: wake_up.pending_version_id,
                workflow_name: &wake_up.workflow_name,
                workflow_version: wake_up.workflow_version,
                form: workflow_form_text(wake_up.form),
                max_steps_per_segment: wake_up.max_steps_per_segment.map(|limit| {
                    i32::try_from(limit.get()).expect("the segment limit fits in an i32")
                }),
                run_state: wake_up.run_state.as_str(),
                wake_up_placement: wake_up.wake_up_placement,
                wake_up_crash_count: wake_up.wake_up_crash_count,
                wake_up_suspect_count: wake_up.wake_up_suspect_count,
                deadline: wake_up.deadline.as_ref().map(time_text),
                end_window_ends_at: wake_up.end_window_ends_at.as_ref().map(time_text),
                had_older_running_defect: wake_up.had_older_running_defect,
                worker_id: wake_up.worker_id,
                claim_generation: wake_up.claim_generation,
                begun_at: time_text(&wake_up.began_at),
                wake_up_time_limit_micros: wake_up.wake_up_time_limit_micros,
                wake_up_time_slice_micros: wake_up.wake_up_time_slice_micros,
                wake_up_linger_micros: wake_up.wake_up_linger_micros,
                cancel_grace_micros: wake_up.cancel_grace_micros,
                wake_up_crash_limit: wake_up.wake_up_crash_limit,
                trace: trace_wire(&wake_up.trace),
                run_trace_id: wake_up.run_trace_id,
                run_span_id: wake_up.run_span_id as u64,
                wake_up_span_id: wake_up.wake_up_span_id as u64,
                run_lease: run_lease_wire(run_lease.after(waited)),
            },
            NO_BODY,
        ),
        ParentFrame::WakeUpLingerWake {
            workflow_run_id,
            claim_generation,
        } => pack(
            &ParentWire::WakeUpLingerWake {
                workflow_run_id: *workflow_run_id,
                claim_generation: *claim_generation,
            },
            NO_BODY,
        ),
        ParentFrame::SuspendLingerNow {
            workflow_run_id,
            claim_generation,
        } => pack(
            &ParentWire::SuspendLingerNow {
                workflow_run_id: *workflow_run_id,
                claim_generation: *claim_generation,
            },
            NO_BODY,
        ),
        ParentFrame::CancelWakeUp {
            workflow_run_id,
            claim_generation,
            cause,
        } => pack(
            &ParentWire::CancelWakeUp {
                workflow_run_id: *workflow_run_id,
                claim_generation: *claim_generation,
                cause: cause.as_str(),
            },
            NO_BODY,
        ),
        ParentFrame::CancelRun { target, cause } => pack(
            &ParentWire::CancelRun {
                target: cancel_target_wire(*target),
                cause: cause.as_str(),
            },
            NO_BODY,
        ),
        ParentFrame::RunLease(lease) => pack(
            &ParentWire::RunLease {
                lease: run_lease_wire(lease.after(waited)),
            },
            NO_BODY,
        ),
        ParentFrame::Events(events) => pack(&ParentWire::Events, events.events.body().as_bytes()),
        ParentFrame::AttemptReply(reply) => pack(
            &ParentWire::AttemptReply {
                call_id: reply.call_id.get(),
                reply: attempt_reply_wire(reply),
            },
            reply.body(),
        ),
        ParentFrame::WorkerEndedSpan(span) => encode_worker_ended_span(span),
        ParentFrame::Stop => pack(&ParentWire::Stop, NO_BODY),
    }
}

// ---------------------------------------------------------------------------
// Decoding
// ---------------------------------------------------------------------------

/// Build a parent frame from received bytes. Used by a child.
///
/// An init frame names its protocol version first: a frame of another
/// version gives [`ParentFrameRefusal::ProtocolMismatch`] before any other
/// field is read.
pub fn decode_parent_frame(meta: &[u8], body: Vec<u8>) -> Result<ParentFrame, ParentFrameRefusal> {
    let map = parse_metadata(meta)?;
    let fields = Fields::root(&map);
    match fields.kind()? {
        "init" => {
            check_protocol(&map).map_err(protocol_refusal)?;
            no_body("init", &body)?;
            Ok(ParentFrame::Init(decode_init(&fields)?))
        }
        "run" => Ok(ParentFrame::Run {
            run: decode_run(&fields, body)?,
            run_lease: decode_run_lease(&fields.object("run_lease")?)?,
        }),
        "shared_run" => Ok(ParentFrame::SharedRun {
            run: decode_shared_run(&fields, body)?,
            run_lease: decode_run_lease(&fields.object("run_lease")?)?,
        }),
        "run_wake_up" => {
            no_body("run_wake_up", &body)?;
            Ok(ParentFrame::RunWakeUp {
                wake_up: decode_wake_up(&fields, false)?,
                run_lease: decode_run_lease(&fields.object("run_lease")?)?,
            })
        }
        "shared_run_wake_up" => {
            no_body("shared_run_wake_up", &body)?;
            Ok(ParentFrame::SharedRunWakeUp {
                dispatch: fields.dispatch("dispatch")?,
                wake_up: decode_wake_up(&fields, true)?,
                run_lease: decode_run_lease(&fields.object("run_lease")?)?,
            })
        }
        "wake_up_linger_wake" => {
            fields.only(&["kind", "workflow_run_id", "claim_generation"])?;
            no_body("wake_up_linger_wake", &body)?;
            Ok(ParentFrame::WakeUpLingerWake {
                workflow_run_id: fields.task_id("workflow_run_id")?,
                claim_generation: fields.positive_i64("claim_generation")?,
            })
        }
        "suspend_linger_now" => {
            fields.only(&["kind", "workflow_run_id", "claim_generation"])?;
            no_body("suspend_linger_now", &body)?;
            Ok(ParentFrame::SuspendLingerNow {
                workflow_run_id: fields.task_id("workflow_run_id")?,
                claim_generation: fields.positive_i64("claim_generation")?,
            })
        }
        "cancel_wake_up" => {
            fields.only(&["kind", "workflow_run_id", "claim_generation", "cause"])?;
            no_body("cancel_wake_up", &body)?;
            Ok(ParentFrame::CancelWakeUp {
                workflow_run_id: fields.task_id("workflow_run_id")?,
                claim_generation: fields.positive_i64("claim_generation")?,
                cause: decode_wake_up_cancel_cause(&fields)?,
            })
        }
        "cancel_run" => {
            fields.only(&["kind", "target", "cause"])?;
            no_body("cancel_run", &body)?;
            Ok(decode_cancel_run(&fields)?)
        }
        "run_lease" => {
            fields.only(&["kind", "lease"])?;
            no_body("run_lease", &body)?;
            Ok(ParentFrame::RunLease(decode_run_lease(
                &fields.object("lease")?,
            )?))
        }
        "events" => {
            fields.only(&["kind"])?;
            Ok(ParentFrame::Events(EventsFrame {
                events: decode_event_batch(body)?,
            }))
        }
        "attempt_reply" => Ok(ParentFrame::AttemptReply(decode_attempt_reply(
            &fields, body,
        )?)),
        "worker_ended_span" => {
            no_body("worker_ended_span", &body)?;
            Ok(ParentFrame::WorkerEndedSpan(decode_worker_ended_span(
                &fields,
            )?))
        }
        "stop" => {
            fields.only(&["kind"])?;
            no_body("stop", &body)?;
            Ok(ParentFrame::Stop)
        }
        other => Err(fields.unknown_kind(other).into()),
    }
}

/// A `cancel_run` frame. The cause `timeout` fits the run of an isolated child
/// only.
fn decode_cancel_run(fields: &Fields<'_>) -> Result<ParentFrame, MalformedFrame> {
    let target = decode_cancel_target(&fields.object("target")?)?;
    let cause = decode_cancel_run_cause(fields)?;
    match (target, cause) {
        (CancelTarget::Shared(_), CancelRunCause::Timeout) => Err(fields.broken_rule(
            "cause",
            "is timeout for the run of a shared child, which holds the deadline itself",
        )),
        (CancelTarget::Isolated { .. }, _)
        | (
            CancelTarget::Shared(_),
            CancelRunCause::Operator
            | CancelRunCause::WorkflowEnding
            | CancelRunCause::WorkflowStopSteps
            | CancelRunCause::RunCancel
            | CancelRunCause::ClaimLost
            | CancelRunCause::WakeUpTimeLimit
            | CancelRunCause::WorkerDraining,
        ) => Ok(ParentFrame::CancelRun { target, cause }),
    }
}

/// The run of a `cancel_run` frame: `isolated` with its task, or `shared`
/// with its dispatch and task.
fn decode_cancel_target(target: &Fields<'_>) -> Result<CancelTarget, MalformedFrame> {
    match target.kind()? {
        "isolated" => {
            target.only(&["kind", "task_id"])?;
            Ok(CancelTarget::Isolated {
                task_id: target.task_id("task_id")?,
            })
        }
        "shared" => {
            target.only(&["kind", "dispatch", "task_id"])?;
            Ok(CancelTarget::Shared(RunRef {
                dispatch: target.dispatch("dispatch")?,
                task_id: target.task_id("task_id")?,
            }))
        }
        other => Err(target.unknown_kind(other)),
    }
}

/// A run lease: `until` with `remaining_micros`, or `not_enforced`.
fn decode_run_lease(lease: &Fields<'_>) -> Result<RunLease, MalformedFrame> {
    match lease.kind()? {
        "until" => {
            lease.only(&["kind", "remaining_micros"])?;
            Ok(RunLease::Until {
                remaining_micros: lease.bounded_count("remaining_micros")?,
            })
        }
        "not_enforced" => {
            lease.only(&["kind"])?;
            Ok(RunLease::NotEnforced)
        }
        other => Err(lease.unknown_kind(other)),
    }
}

/// The `cause` of a `cancel_run` frame.
fn decode_wake_up_cancel_cause(fields: &Fields<'_>) -> Result<WakeUpCancelCause, MalformedFrame> {
    match fields.text("cause")? {
        "worker_stop" => Ok(WakeUpCancelCause::WorkerStop),
        _ => Err(fields.broken_rule("cause", "is not worker_stop")),
    }
}

fn decode_run_state(fields: &Fields<'_>) -> Result<WorkflowRunState, MalformedFrame> {
    WorkflowRunState::from_str_code(fields.text("run_state")?)
        .ok_or_else(|| fields.broken_rule("run_state", "is not a workflow run state"))
}

fn decode_workflow_form(fields: &Fields<'_>) -> Result<WorkflowForm, MalformedFrame> {
    match fields.text("form")? {
        "graph" => Ok(WorkflowForm::Graph),
        "durable_function" => Ok(WorkflowForm::DurableFunction),
        _ => Err(fields.broken_rule("form", "is not one of graph, durable_function")),
    }
}

fn decode_cancel_run_cause(fields: &Fields<'_>) -> Result<CancelRunCause, MalformedFrame> {
    match fields.text("cause")? {
        "operator" => Ok(CancelRunCause::Operator),
        "workflow_ending" => Ok(CancelRunCause::WorkflowEnding),
        "workflow_stop_steps" => Ok(CancelRunCause::WorkflowStopSteps),
        "run_cancel" => Ok(CancelRunCause::RunCancel),
        "claim_lost" => Ok(CancelRunCause::ClaimLost),
        "wake_up_time_limit" => Ok(CancelRunCause::WakeUpTimeLimit),
        "worker_draining" => Ok(CancelRunCause::WorkerDraining),
        "timeout" => Ok(CancelRunCause::Timeout),
        _ => Err(fields.broken_rule(
            "cause",
            "is not one of operator, workflow_ending, workflow_stop_steps, run_cancel, claim_lost, \
             wake_up_time_limit, worker_draining, timeout",
        )),
    }
}

fn decode_database_init(db: &Fields<'_>) -> Result<ChildDatabaseInit, MalformedFrame> {
    db.only(&["database_url", "connection"])?;
    Ok(ChildDatabaseInit {
        database_url: DatabaseUrl::new(db.owned_text("database_url")?),
        connection: decode_connection(&db.object("connection")?)?,
    })
}

fn decode_init(fields: &Fields<'_>) -> Result<InitFrame, MalformedFrame> {
    fields.only(&[
        "kind",
        "protocol",
        "program",
        "log_level",
        "database",
        "process_name",
        "child_kind",
        "start_hook",
        "stored_value_limit_bytes",
        "sends_and_starts",
        "notice_forwarding",
        "ended_spans",
        "served_app",
    ])?;
    let database = match fields.optional_object("database")? {
        Some(db_fields) => Some(decode_database_init(&db_fields)?),
        None => None,
    };
    Ok(InitFrame {
        program: decode_program(&fields.object("program")?)?,
        log_level: decode_log_level(fields)?,
        database,
        process_name: fields.owned_text("process_name")?,
        child_kind: decode_child_kind(&fields.object("child_kind")?)?,
        start_hook: decode_start_hook(&fields.object("start_hook")?)?,
        stored_value_limit: fields.bounded_count("stored_value_limit_bytes")?,
        sends_and_starts: decode_sends_and_starts(fields)?,
        notice_forwarding: decode_notice_forwarding(fields)?,
        ended_spans: decode_ended_spans(&fields.object("ended_spans")?)?,
        served_app: decode_served_app(&fields.object("served_app")?)?,
    })
}

fn decode_workflow(workflow: &Fields<'_>) -> Result<RunWorkflow, MalformedFrame> {
    match workflow.kind()? {
        "not_in_workflow" => {
            workflow.only(&["kind"])?;
            Ok(RunWorkflow::NotInWorkflow)
        }
        "in_workflow" => {
            workflow.only(&["kind", "workflow_id", "step_seq", "root_workflow_id"])?;
            let step_seq = StepNumber::try_from(workflow.positive_i32("step_seq")?.unsigned_abs())
                .map_err(|_outside| workflow.out_of_bounds("step_seq"))?;
            Ok(RunWorkflow::InWorkflow {
                workflow_id: workflow.task_id("workflow_id")?,
                step_seq,
                root_workflow_id: workflow.task_id("root_workflow_id")?,
            })
        }
        other => Err(workflow.unknown_kind(other)),
    }
}

fn decode_ended_spans(spans: &Fields<'_>) -> Result<WorkerEndedSpans, MalformedFrame> {
    match spans.kind()? {
        "make_spans" => {
            spans.only(&["kind", "endpoint"])?;
            let endpoint = OtlpEndpointText::new(spans.owned_text("endpoint")?).map_err(|_| {
                spans.broken_rule("endpoint", "is not an endpoint of 1 to the bound in bytes")
            })?;
            Ok(WorkerEndedSpans::MakeSpans { endpoint })
        }
        "no_spans" => {
            spans.only(&["kind"])?;
            Ok(WorkerEndedSpans::NoSpans)
        }
        other => Err(spans.unknown_kind(other)),
    }
}

fn decode_served_app(app: &Fields<'_>) -> Result<ServedApp, MalformedFrame> {
    match app.kind()? {
        "of_client" => {
            app.only(&["kind", "definitions"])?;
            let mut definitions = BTreeMap::new();
            for definition in app.objects("definitions")? {
                let (name, fields) = decode_served_definition(&definition)?;
                if definitions.insert(name, fields).is_some() {
                    return Err(definition.broken_rule("name", "names a definition twice"));
                }
            }
            Ok(ServedApp::OfClient(Arc::new(ServedDefinitions::of_frame(
                definitions,
            ))))
        }
        "no_client" => {
            app.only(&["kind"])?;
            Ok(ServedApp::NoClient)
        }
        other => Err(app.unknown_kind(other)),
    }
}

fn decode_served_definition(
    definition: &Fields<'_>,
) -> Result<(DefinitionName, DefinitionFields), MalformedFrame> {
    let name_only = || -> Result<String, MalformedFrame> {
        definition.only(&["kind", "name", "fields"])?;
        definition.owned_text("name")
    };
    let name = match definition.kind()? {
        "task" => DefinitionName::Task(name_only()?),
        "workflow" => DefinitionName::Workflow(name_only()?),
        "schedule" => DefinitionName::Schedule(name_only()?),
        "workflow_version" => {
            definition.only(&["kind", "name", "version", "fields"])?;
            DefinitionName::WorkflowVersion {
                workflow: definition.owned_text("name")?,
                version: i16::try_from(definition.whole("version")?)
                    .map_err(|_| definition.out_of_bounds("version"))?,
            }
        }
        other => return Err(definition.unknown_kind(other)),
    };
    let digests = definition.object("fields")?;
    let fields = digests
        .keys()
        .map(|key| {
            let field = DefinitionField::of_text(key)
                .ok_or_else(|| digests.broken_rule(key, "is no field of a definition"))?;
            let digest = FieldDigest::of_hex(digests.text(key)?)
                .ok_or_else(|| digests.broken_rule(key, "is not 16 hexadecimal digits"))?;
            Ok((field, digest))
        })
        .collect::<Result<DefinitionFields, MalformedFrame>>()?;
    Ok((name, fields))
}

fn decode_sends_and_starts(fields: &Fields<'_>) -> Result<SendsAndStarts, MalformedFrame> {
    match fields.text("sends_and_starts")? {
        "allowed" => Ok(SendsAndStarts::Allowed),
        "turned_off" => Ok(SendsAndStarts::TurnedOff),
        _ => Err(fields.broken_rule("sends_and_starts", "is not one of allowed, turned_off")),
    }
}

fn decode_notice_forwarding(fields: &Fields<'_>) -> Result<NoticeForwarding, MalformedFrame> {
    NoticeForwarding::parse(fields.text("notice_forwarding")?)
        .ok_or_else(|| fields.broken_rule("notice_forwarding", "is not forwarded or not_forwarded"))
}

fn encode_worker_ended_span(
    span: &WorkerEndedSpanFrame,
) -> Result<EncodedFrame<'_>, FrameEncodeError> {
    pack(
        &ParentWire::WorkerEndedSpan {
            task_id: span.task_id,
            task_name: span.task_name.as_str(),
            queue_name: span.queue_name.as_str(),
            attempt: span.attempt.get(),
            worker_id: span.worker_id.as_str(),
            child_execution: wire_of(&span.child_execution),
            seat_end: span.seat_end.as_str(),
            error_code: span.error_code.as_str(),
            started_at: time_text(&span.started_at),
            ended_at: time_text(&span.ended_at),
            trace: trace_wire(&span.trace),
            workflow: workflow_wire(span.workflow),
        },
        NO_BODY,
    )
}

/// The wire value of a closed type of the event contract. The closed types
/// give no refusal: a choice is its name.
fn wire_of<T: EventValue>(value: &T) -> serde_json::Value {
    match value.to_wire() {
        Ok(wire) => wire,
        Err(refusal) => unreachable!("a choice of the contract has a wire form: {refusal}"),
    }
}

/// The value of a closed type of the event contract from the field `key`.
fn closed_value<T: EventValue>(fields: &Fields<'_>, key: &str) -> Result<T, MalformedFrame> {
    let text = fields.text(key)?;
    T::from_wire(&serde_json::Value::String(text.to_owned()))
        .map_err(|_unknown| fields.broken_rule(key, "is not a value of its closed type"))
}

fn decode_worker_ended_span(fields: &Fields<'_>) -> Result<WorkerEndedSpanFrame, MalformedFrame> {
    fields.only(&[
        "kind",
        "task_id",
        "task_name",
        "queue_name",
        "attempt",
        "worker_id",
        "child_execution",
        "seat_end",
        "error_code",
        "started_at",
        "ended_at",
        "trace",
        "workflow",
    ])?;
    let attempt = u32::try_from(fields.whole("attempt")?)
        .ok()
        .and_then(|attempt| AttemptNumber::try_from(attempt).ok())
        .ok_or_else(|| fields.out_of_bounds("attempt"))?;
    Ok(WorkerEndedSpanFrame {
        task_id: fields.task_id("task_id")?,
        task_name: fields.bounded_text("task_name")?,
        queue_name: fields.bounded_text("queue_name")?,
        attempt,
        worker_id: fields.bounded_text("worker_id")?,
        child_execution: closed_value(fields, "child_execution")?,
        seat_end: SeatEndCode::from_str_code(fields.text("seat_end")?)
            .ok_or_else(|| fields.broken_rule("seat_end", "is not a seat end code"))?,
        error_code: BuiltInCode::from_str_code(fields.text("error_code")?)
            .ok_or_else(|| fields.broken_rule("error_code", "is not a built-in code"))?,
        started_at: fields.time("started_at")?,
        ended_at: fields.time("ended_at")?,
        trace: decode_trace(&fields.object("trace")?)?,
        workflow: decode_workflow(&fields.object("workflow")?)?,
    })
}

fn decode_start_hook(hook: &Fields<'_>) -> Result<StartHookLimit, MalformedFrame> {
    match hook.kind()? {
        "within" => {
            hook.only(&["kind", "max_micros"])?;
            Ok(StartHookLimit::Within(hook.bounded_count("max_micros")?))
        }
        "no_start_hook" => {
            hook.only(&["kind"])?;
            Ok(StartHookLimit::NoStartHook)
        }
        other => Err(hook.unknown_kind(other)),
    }
}

fn decode_program(program: &Fields<'_>) -> Result<ChildProgram, MalformedFrame> {
    match program.kind()? {
        "python" => {
            program.only(&[
                "kind",
                "app_locator",
                "imports",
                "sys_path_roots",
                "parent_sys_path",
                "parent_argv",
            ])?;
            Ok(ChildProgram::Python(PythonProgram {
                app_locator: program.owned_text("app_locator")?,
                imports: program.text_list("imports")?,
                sys_path_roots: program.text_list("sys_path_roots")?,
                parent_sys_path: program.text_list("parent_sys_path")?,
                parent_argv: program.text_list("parent_argv")?,
            }))
        }
        "host" => {
            program.only(&["kind"])?;
            Ok(ChildProgram::Host)
        }
        other => Err(program.unknown_kind(other)),
    }
}

fn decode_log_level(fields: &Fields<'_>) -> Result<ChildLogLevel, MalformedFrame> {
    ChildLogLevel::parse(fields.text("log_level")?).ok_or_else(|| {
        fields.broken_rule(
            "log_level",
            "is not one of debug, info, warning, error, critical",
        )
    })
}

/// A whole number read through the `TryFrom<u32>` of its config type, which
/// holds its bounds.
fn config_count<T: TryFrom<u32>>(fields: &Fields<'_>, key: &str) -> Result<T, MalformedFrame> {
    u32::try_from(fields.whole(key)?)
        .ok()
        .and_then(|value| T::try_from(value).ok())
        .ok_or_else(|| fields.out_of_bounds(key))
}

/// The 64-bit member `key` as the bounded type `T`.
fn bounded_count_of<T: TryFrom<u64>>(fields: &Fields<'_>, key: &str) -> Result<T, MalformedFrame> {
    T::try_from(fields.whole(key)?)
        .ok()
        .ok_or_else(|| fields.out_of_bounds(key))
}

fn decode_connection(connection: &Fields<'_>) -> Result<ChildConnection, MalformedFrame> {
    connection.only(&[
        "tcp_keepalives",
        "tcp_user_timeout",
        "pool_idle_close",
        "server_sessions",
        "statement_log",
    ])?;
    Ok(ChildConnection {
        tcp_keepalives: decode_keepalives(&connection.object("tcp_keepalives")?)?,
        tcp_user_timeout: decode_user_timeout(&connection.object("tcp_user_timeout")?)?,
        pool_idle_close: decode_idle_close(&connection.object("pool_idle_close")?)?,
        server_sessions: decode_server_sessions(&connection.object("server_sessions")?)?,
        statement_log: decode_statement_log(connection)?,
    })
}

fn decode_statement_log(connection: &Fields<'_>) -> Result<StatementLog, MalformedFrame> {
    match connection.text("statement_log")? {
        "info" => Ok(StatementLog::Info),
        "off" => Ok(StatementLog::Off),
        _ => Err(connection.broken_rule("statement_log", "is not one of info, off")),
    }
}

fn decode_keepalives(keepalives: &Fields<'_>) -> Result<TcpKeepalivesConfig, MalformedFrame> {
    match keepalives.kind()? {
        "off" => {
            keepalives.only(&["kind"])?;
            Ok(TcpKeepalivesConfig::Off)
        }
        "on" => {
            keepalives.only(&["kind", "idle_seconds", "interval_seconds", "probes"])?;
            Ok(TcpKeepalivesConfig::On {
                idle_seconds: config_count(keepalives, "idle_seconds")?,
                interval_seconds: config_count(keepalives, "interval_seconds")?,
                probes: config_count(keepalives, "probes")?,
            })
        }
        other => Err(keepalives.unknown_kind(other)),
    }
}

fn decode_user_timeout(timeout: &Fields<'_>) -> Result<TcpUserTimeoutConfig, MalformedFrame> {
    match timeout.kind()? {
        "system_default" => {
            timeout.only(&["kind"])?;
            Ok(TcpUserTimeoutConfig::SystemDefault)
        }
        "after" => {
            timeout.only(&["kind", "microseconds"])?;
            Ok(TcpUserTimeoutConfig::After {
                microseconds: bounded_count_of(timeout, "microseconds")?,
            })
        }
        other => Err(timeout.unknown_kind(other)),
    }
}

fn decode_idle_close(idle_close: &Fields<'_>) -> Result<PoolIdleClose, MalformedFrame> {
    match idle_close.kind()? {
        "never" => {
            idle_close.only(&["kind"])?;
            Ok(PoolIdleClose::Never)
        }
        "after" => {
            idle_close.only(&["kind", "microseconds"])?;
            Ok(PoolIdleClose::after_micros(
                idle_close.whole("microseconds")?,
            ))
        }
        other => Err(idle_close.unknown_kind(other)),
    }
}

fn decode_server_sessions(sessions: &Fields<'_>) -> Result<ServerSessions, MalformedFrame> {
    match sessions.kind()? {
        "kept" => {
            sessions.only(&["kind"])?;
            Ok(ServerSessions::Kept)
        }
        "pgbouncer_transaction_mode" => {
            sessions.only(&["kind", "session_database_url"])?;
            Ok(ServerSessions::PgBouncerTransactionMode {
                session_database_url: DatabaseUrl::new(
                    sessions.owned_text("session_database_url")?,
                ),
            })
        }
        other => Err(sessions.unknown_kind(other)),
    }
}

fn decode_pool(pool: &Fields<'_>) -> Result<ChildPool, MalformedFrame> {
    pool.only(&["min_size", "max_size", "check"])?;
    Ok(ChildPool {
        min_size: pool.bounded_count("min_size")?,
        max_size: pool.bounded_count("max_size")?,
        check: pool.flag("check")?,
    })
}

fn decode_memory_limit(limit: &Fields<'_>) -> Result<MemoryLimit, MalformedFrame> {
    match limit.kind()? {
        "off" => {
            limit.only(&["kind"])?;
            Ok(MemoryLimit::Off)
        }
        "at_bytes" => {
            limit.only(&["kind", "bytes"])?;
            let bytes = limit.whole("bytes")?;
            let bytes =
                perennial_core_model::core::config::worker_profile::MemoryBytes::try_from(bytes)
                    .map_err(|_| limit.out_of_bounds("bytes"))?;
            Ok(MemoryLimit::AtBytes(NonZeroU64::from(bytes)))
        }
        other => Err(limit.unknown_kind(other)),
    }
}

fn decode_child_kind(kind: &Fields<'_>) -> Result<ChildKind, MalformedFrame> {
    match kind.kind()? {
        "isolated" => {
            kind.only(&["kind", "pool"])?;
            Ok(ChildKind::Isolated(IsolatedChild {
                pool: decode_pool(&kind.object("pool")?)?,
            }))
        }
        "shared_async" => {
            kind.only(&[
                "kind",
                "seats",
                "pool",
                "executor_threads",
                "max_drain_time_micros",
                "database_step_connections",
            ])?;
            Ok(ChildKind::SharedAsync(SharedAsyncChild {
                seats: kind.bounded_count("seats")?,
                pool: decode_pool(&kind.object("pool")?)?,
                executor_threads: kind.bounded_count("executor_threads")?,
                max_drain_time: kind.bounded_count("max_drain_time_micros")?,
                database_step_connections: kind.bounded_count("database_step_connections")?,
            }))
        }
        "shared_thread" => {
            kind.only(&[
                "kind",
                "seats",
                "pool",
                "recycle_above",
                "max_drain_time_micros",
                "database_step_connections",
            ])?;
            Ok(ChildKind::SharedThread(SharedThreadChild {
                seats: kind.bounded_count("seats")?,
                pool: decode_pool(&kind.object("pool")?)?,
                recycle_above: decode_memory_limit(&kind.object("recycle_above")?)?,
                max_drain_time: kind.bounded_count("max_drain_time_micros")?,
                database_step_connections: kind.bounded_count("database_step_connections")?,
            }))
        }
        "handler" => {
            kind.only(&["kind"])?;
            Ok(ChildKind::Handler)
        }
        other => Err(kind.unknown_kind(other)),
    }
}

fn decode_refusal(refusal: &Fields<'_>) -> Result<StoredOptionsRefusal, MalformedFrame> {
    let kind = refusal.kind()?;
    refusal.only(&["kind", "reason"])?;
    match kind {
        "options_unreadable" => Ok(StoredOptionsRefusal::OptionsUnreadable(
            refusal.bounded_text("reason")?,
        )),
        "value_invalid" => Ok(StoredOptionsRefusal::TimeoutValueInvalid(
            refusal.bounded_text("reason")?,
        )),
        "grace_invalid" => Ok(StoredOptionsRefusal::CancelGraceInvalid(
            refusal.bounded_text("reason")?,
        )),
        other => Err(refusal.unknown_kind(other)),
    }
}

fn decode_isolated_work(work: &Fields<'_>) -> Result<IsolatedWork, MalformedFrame> {
    match work.kind()? {
        "run" => {
            work.only(&["kind", "cancel_grace_micros"])?;
            Ok(IsolatedWork::Run {
                cancel_grace_micros: work.bounded_count("cancel_grace_micros")?,
            })
        }
        "refusal" => {
            work.only(&["kind", "refusal"])?;
            Ok(IsolatedWork::Refusal(decode_refusal(
                &work.object("refusal")?,
            )?))
        }
        other => Err(work.unknown_kind(other)),
    }
}

fn decode_shared_work(work: &Fields<'_>) -> Result<SharedWork, MalformedFrame> {
    match work.kind()? {
        "task" => {
            work.only(&["kind", "timeout_micros", "cancel_grace_micros"])?;
            Ok(SharedWork::AsyncTask {
                timeout_micros: work.bounded_count("timeout_micros")?,
                cancel_grace_micros: work.bounded_count("cancel_grace_micros")?,
            })
        }
        "thread_task" => {
            work.only(&["kind", "timeout_micros"])?;
            Ok(SharedWork::ThreadTask {
                timeout_micros: work.bounded_count("timeout_micros")?,
            })
        }
        "refusal" => {
            work.only(&["kind", "refusal"])?;
            Ok(SharedWork::Refusal(decode_refusal(
                &work.object("refusal")?,
            )?))
        }
        other => Err(work.unknown_kind(other)),
    }
}

/// The trace carrier of a run: the stored text, at most
/// [`perennial_core_model::events::MAX_EVENT_TRACE_CARRIER_CHARS`] characters, which is one
/// JSON object of texts, the form that the send stores.
fn decode_trace(trace: &Fields<'_>) -> Result<RunTrace, MalformedFrame> {
    match trace.kind()? {
        "carrier" => {
            trace.only(&["kind", "text"])?;
            let text: TraceCarrierText = trace.bounded_text("text")?;
            match is_carrier_object(text.as_str()) {
                true => Ok(RunTrace::Carrier { text }),
                false => Err(trace.broken_rule("text", "is not one JSON object of texts")),
            }
        }
        "no_carrier" => {
            trace.only(&["kind"])?;
            Ok(RunTrace::NoCarrier)
        }
        other => Err(trace.unknown_kind(other)),
    }
}

/// Whether `text` is one strict JSON object whose values are texts. Pure.
pub(crate) fn is_carrier_object(text: &str) -> bool {
    check_json_text(text).is_ok() && serde_json::from_str::<BTreeMap<String, String>>(text).is_ok()
}

fn decode_origin(fields: &Fields<'_>) -> Result<i16, MalformedFrame> {
    let origin = fields.positive_i16("origin")?;
    if !(1..=8).contains(&origin) {
        return Err(fields.out_of_bounds("origin"));
    }
    Ok(origin)
}

fn decode_run(fields: &Fields<'_>, body: Vec<u8>) -> Result<RunFrame, MalformedFrame> {
    fields.only(&[
        "kind",
        "task_id",
        "task_name",
        "queue_name",
        "attempt",
        "max_retries",
        "worker_id",
        "claim_generation",
        "begun_at",
        "retention_class_id",
        "tree_root",
        "operation_chain_root",
        "origin",
        "workflow",
        "lineage",
        "work",
        "trace",
        "run_lease",
    ])?;
    Ok(RunFrame {
        task_id: fields.task_id("task_id")?,
        task_name: fields.owned_text("task_name")?,
        queue_name: fields.bounded_text("queue_name")?,
        attempt: config_count(fields, "attempt")?,
        max_retries: config_count(fields, "max_retries")?,
        worker_id: fields.positive_i32("worker_id")?,
        claim_generation: fields.positive_i64("claim_generation")?,
        begun_at: fields.time("begun_at")?,
        retention_class_id: fields.positive_i16("retention_class_id")?,
        tree_root: fields.task_id("tree_root")?,
        operation_chain_root: fields.task_id("operation_chain_root")?,
        origin: decode_origin(fields)?,
        workflow: decode_workflow(&fields.object("workflow")?)?,
        lineage: decode_lineage(fields)?,
        work: decode_isolated_work(&fields.object("work")?)?,
        trace: decode_trace(&fields.object("trace")?)?,
        input: TaskInputText::new(text_body(body)?),
    })
}

fn decode_shared_run(fields: &Fields<'_>, body: Vec<u8>) -> Result<SharedRunFrame, MalformedFrame> {
    fields.only(&[
        "kind",
        "dispatch",
        "task_id",
        "task_name",
        "queue_name",
        "attempt",
        "max_retries",
        "worker_id",
        "claim_generation",
        "begun_at",
        "retention_class_id",
        "tree_root",
        "operation_chain_root",
        "origin",
        "workflow",
        "lineage",
        "work",
        "trace",
        "run_lease",
    ])?;
    Ok(SharedRunFrame {
        dispatch: fields.dispatch("dispatch")?,
        task_id: fields.task_id("task_id")?,
        task_name: fields.owned_text("task_name")?,
        queue_name: fields.bounded_text("queue_name")?,
        attempt: config_count(fields, "attempt")?,
        max_retries: config_count(fields, "max_retries")?,
        worker_id: fields.positive_i32("worker_id")?,
        claim_generation: fields.positive_i64("claim_generation")?,
        begun_at: fields.time("begun_at")?,
        retention_class_id: fields.positive_i16("retention_class_id")?,
        tree_root: fields.task_id("tree_root")?,
        operation_chain_root: fields.task_id("operation_chain_root")?,
        origin: decode_origin(fields)?,
        workflow: decode_workflow(&fields.object("workflow")?)?,
        lineage: decode_lineage(fields)?,
        work: decode_shared_work(&fields.object("work")?)?,
        trace: decode_trace(&fields.object("trace")?)?,
        input: TaskInputText::new(text_body(body)?),
    })
}

fn decode_wake_up(fields: &Fields<'_>, with_dispatch: bool) -> Result<WakeUpFrame, MalformedFrame> {
    if with_dispatch {
        fields.only(&[
            "kind",
            "dispatch",
            "workflow_run_id",
            "retention_class_id",
            "workflow_version_id",
            "pending_version_id",
            "workflow_name",
            "workflow_version",
            "form",
            "max_steps_per_segment",
            "run_state",
            "wake_up_placement",
            "wake_up_crash_count",
            "wake_up_suspect_count",
            "deadline",
            "end_window_ends_at",
            "had_older_running_defect",
            "worker_id",
            "claim_generation",
            "begun_at",
            "wake_up_time_limit_micros",
            "wake_up_time_slice_micros",
            "wake_up_linger_micros",
            "cancel_grace_micros",
            "wake_up_crash_limit",
            "trace",
            "run_trace_id",
            "run_span_id",
            "wake_up_span_id",
            "run_lease",
        ])?;
    } else {
        fields.only(&[
            "kind",
            "workflow_run_id",
            "retention_class_id",
            "workflow_version_id",
            "pending_version_id",
            "workflow_name",
            "workflow_version",
            "form",
            "max_steps_per_segment",
            "run_state",
            "wake_up_placement",
            "wake_up_crash_count",
            "wake_up_suspect_count",
            "deadline",
            "end_window_ends_at",
            "had_older_running_defect",
            "worker_id",
            "claim_generation",
            "begun_at",
            "wake_up_time_limit_micros",
            "wake_up_time_slice_micros",
            "wake_up_linger_micros",
            "cancel_grace_micros",
            "wake_up_crash_limit",
            "trace",
            "run_trace_id",
            "run_span_id",
            "wake_up_span_id",
            "run_lease",
        ])?;
    }
    let max_steps_per_segment = match fields.optional_positive_i32("max_steps_per_segment")? {
        Some(limit) => {
            let whole =
                u32::try_from(limit).map_err(|_| fields.out_of_bounds("max_steps_per_segment"))?;
            Some(
                SegmentStepLimit::new(whole)
                    .map_err(|_| fields.out_of_bounds("max_steps_per_segment"))?,
            )
        }
        None => None,
    };
    let form = decode_workflow_form(fields)?;
    match (form, max_steps_per_segment.is_some()) {
        (WorkflowForm::DurableFunction, false) => {
            return Err(fields.broken_rule(
                "max_steps_per_segment",
                "a durable function wake-up needs its segment limit",
            ));
        }
        (WorkflowForm::Graph, true) => {
            return Err(fields.broken_rule(
                "max_steps_per_segment",
                "a graph wake-up has no segment limit",
            ));
        }
        (WorkflowForm::DurableFunction, true) | (WorkflowForm::Graph, false) => {}
    }
    let wake_up_time_limit_micros = fields.whole("wake_up_time_limit_micros")?;
    let wake_up_time_slice_micros = fields.whole("wake_up_time_slice_micros")?;
    let wake_up_linger_micros = fields.whole("wake_up_linger_micros")?;
    let cancel_grace_micros = fields.whole("cancel_grace_micros")?;
    if wake_up_time_slice_micros == 0 {
        return Err(fields.out_of_bounds("wake_up_time_slice_micros"));
    }
    if cancel_grace_micros == 0 {
        return Err(fields.out_of_bounds("cancel_grace_micros"));
    }
    if wake_up_time_limit_micros <= wake_up_time_slice_micros.saturating_add(wake_up_linger_micros)
    {
        return Err(fields.broken_rule(
            "wake_up_time_limit_micros",
            "must exceed wake_up_time_slice_micros + wake_up_linger_micros",
        ));
    }
    Ok(WakeUpFrame {
        workflow_run_id: fields.task_id("workflow_run_id")?,
        retention_class_id: fields.positive_i16("retention_class_id")?,
        workflow_version_id: fields.positive_i32("workflow_version_id")?,
        pending_version_id: fields.optional_positive_i32("pending_version_id")?,
        workflow_name: fields.owned_text("workflow_name")?,
        workflow_version: fields.positive_i16("workflow_version")?,
        form,
        max_steps_per_segment,
        run_state: decode_run_state(fields)?,
        wake_up_placement: fields.positive_i16("wake_up_placement")?,
        wake_up_crash_count: fields.non_negative_i16("wake_up_crash_count")?,
        wake_up_suspect_count: fields.non_negative_i16("wake_up_suspect_count")?,
        deadline: fields.optional_time("deadline")?,
        end_window_ends_at: fields.optional_time("end_window_ends_at")?,
        had_older_running_defect: fields.flag("had_older_running_defect")?,
        worker_id: fields.positive_i32("worker_id")?,
        claim_generation: fields.positive_i64("claim_generation")?,
        began_at: fields.time("begun_at")?,
        wake_up_time_limit_micros,
        wake_up_time_slice_micros,
        wake_up_linger_micros,
        cancel_grace_micros,
        wake_up_crash_limit: fields.positive_i16("wake_up_crash_limit")?,
        trace: decode_trace(&fields.object("trace")?)?,
        run_trace_id: fields.task_id("run_trace_id")?,
        run_span_id: decode_span_id(fields, "run_span_id")?,
        wake_up_span_id: decode_span_id(fields, "wake_up_span_id")?,
    })
}

fn decode_span_id(fields: &Fields<'_>, name: &'static str) -> Result<i64, MalformedFrame> {
    let raw = fields.whole(name)?;
    if raw == 0 || raw > i64::MAX as u64 {
        return Err(fields.out_of_bounds(name));
    }
    Ok(raw as i64)
}
