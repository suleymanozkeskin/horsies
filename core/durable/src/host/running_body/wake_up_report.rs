//! How a wake-up ended, or that it did not stop: what its host answers to the
//! process that gave it. The frame codec writes these values to the socket.

use uuid::Uuid;

use perennial_core_model::core::reported_work::{DispatchNumber, RssReading, StuckWork};

/// Execution phase of a workflow wake-up turn used to attribute
/// `WAKE_UP_TIME_LIMIT` cleanly (codes `9`, `17`, and `18`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WakeUpPhase {
    /// Workflow replay, graph builder, or durable function user code.
    ReplayOrUserCode,
    /// Inline step user code executing inside the wake-up seat.
    InlineStep,
    /// Database step user SQL executing inside the wake-up seat.
    DatabaseStepUserSql,
    /// Perennial-owned database wait/query (pool checkout, lock wait, SQL call).
    PerennialDbCall,
    /// Final wake-up suspend/re-arm/yield/end commit after body drop.
    FinalCommit,
}

impl WakeUpPhase {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReplayOrUserCode => "replay_or_user_code",
            Self::InlineStep => "inline_step",
            Self::DatabaseStepUserSql => "database_step_user_sql",
            Self::PerennialDbCall => "perennial_db_call",
            Self::FinalCommit => "final_commit",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "replay_or_user_code" => Some(Self::ReplayOrUserCode),
            "inline_step" => Some(Self::InlineStep),
            "database_step_user_sql" => Some(Self::DatabaseStepUserSql),
            "perennial_db_call" => Some(Self::PerennialDbCall),
            "final_commit" => Some(Self::FinalCommit),
            _ => None,
        }
    }

    /// Whether a time limit firing in this phase happened inside a Perennial
    /// database call (maps to unblamed code `18`, `TimeLimitInDatabaseCall`).
    pub const fn is_database_call_phase(self) -> bool {
        match self {
            Self::PerennialDbCall | Self::FinalCommit => true,
            Self::ReplayOrUserCode | Self::InlineStep | Self::DatabaseStepUserSql => false,
        }
    }
}

/// A workflow wake-up turn ended on a child seat (isolated or shared).
#[derive(Debug, Clone, PartialEq)]
pub struct WakeUpEndedFrame {
    pub dispatch: Option<DispatchNumber>,
    pub workflow_run_id: Uuid,
    pub claim_generation: i64,
    /// Database `SeatEndCode` value (`1..=18`, `21`, `24..=26`, `28`, `29`).
    pub ended_how: i16,
    pub steps_recorded: i32,
    pub phase_at_end: WakeUpPhase,
    /// Asserts that the wake-up body future was dropped strictly before the
    /// final suspend/re-arm/end commit ran.
    pub body_dropped_before_commit: bool,
    pub rss: RssReading,
    pub child: ChildAfterFrame,
}

/// A workflow wake-up turn did not stop within cancel grace after its time limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpStuckFrame {
    pub dispatch: Option<DispatchNumber>,
    pub workflow_run_id: Uuid,
    pub claim_generation: i64,
    pub phase: WakeUpPhase,
    pub work: StuckWork,
}

/// What a child does once the frame that ends a run is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildAfterFrame {
    /// The child takes the next run.
    ServesOn,
    /// The child ends itself once the frame is written. The parent sends it
    /// no run, waits for its exit, and starts a new child. Two causes, told
    /// apart by the exit code: the core of the child stopped
    /// ([`CORE_STOPPED_EXIT_CODE`](perennial_core_worker::worker::executor::protocol::CORE_STOPPED_EXIT_CODE)), or the
    /// start of the run of an isolated child was refused for good
    /// (its start statement failed with a cause that no resend clears, exit code 1).
    EndsItself,
}

impl ChildAfterFrame {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ServesOn => "serves_on",
            Self::EndsItself => "ends_itself",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "serves_on" => Some(Self::ServesOn),
            "ends_itself" => Some(Self::EndsItself),
            _ => None,
        }
    }
}

/// Why the worker stops a running wake-up (`cancel_wake_up`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpCancelCause {
    /// The worker stops serving (its graceful stop or an operator's drain
    /// request): the wake-up ends as soon as its body stopped, and its run is
    /// due again for any worker. The worker kills the child of a body that goes
    /// on at its drain deadline.
    WorkerStop,
}

impl WakeUpCancelCause {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WorkerStop => "worker_stop",
        }
    }
}
