//! Frames from a child to the worker parent.

use std::collections::HashSet;
use std::num::NonZeroU64;

use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

use super::attempt_frames::{
    decode_attempt_call, decode_occupant, AttemptCallFrame, AttemptOccupant,
};
use super::bounds::MAX_EVENT_HANDLERS;
use super::header::{pack, EncodedFrame, FrameBody, FrameEncodeError, MAX_BODY_BYTES, NO_BODY};
use super::metadata::{
    check_protocol, no_body, parse_metadata, text_body, time_text, Fields, MalformedFrame,
    ProtocolCheck, ProtocolMismatch,
};
use super::notice_frames::NoticeBatch;
use super::timing::END_WORK_PER_BYTE;
use super::values::{
    BlockedWhere, BootDetail, BootErrorName, BoundedCount, DispatchNumber, FailureDetail,
    HandlerName, LeftoverName, LoopHoldsTasks, ProcessId, ReportedError, ReportedResult,
    ReportedValue, RssReading, StuckWork,
};
use super::PROTOCOL_VERSION;
use crate::core::codec::{check_json_bytes_with, TextRule};
use crate::core::value_codec::PlainStoredValue;
use crate::events::AttemptStart;

pub use crate::core::boot_failure::ShortageErrno;

/// A boot failure cause that a child can report (Python
/// `core/models/boot_failure.py`). A spawn failure is the parent's to see,
/// so a child cannot report it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportedBootCause {
    /// Locating or importing the app or its task modules failed. Repeats.
    AppLoadFailed,
    /// The program of the child serves another app than the worker. Repeats.
    AnotherAppServed,
    /// The child could not set up its connection pool. Repeats.
    ChildPoolSetupFailed,
    /// A boot step failed with an errno of a resource limit. Can clear.
    ResourceShortage(ShortageErrno),
    /// The child could not create the event loop for async tasks. Repeats.
    TaskLoopCreateFailed,
    /// The OS refused a thread that the child starts at boot. Can clear.
    ThreadStartRefused,
    /// A start hook of the child returned an error, panicked or ran past its
    /// bound; the detail is the cause. The worker boots no further child for
    /// it. After this frame the child writes its last log
    /// lines and ends itself with
    /// [`CHILD_HOOK_FAILED_EXIT_CODE`](super::CHILD_HOOK_FAILED_EXIT_CODE).
    StartHookFailed,
}

/// How an already-begun run ended in its child (Protocol v11).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunEnd {
    /// The task produced a value or a task error. It travels in the body.
    Result(ReportedResult),
    /// The worker code of the child failed, not the task.
    WorkerFailure(FailureDetail),
    /// The body returned at a worker drain: it saw the stop request of the
    /// drain and left its attempt unfinished. The attempt goes back to the
    /// queue with no retry used. No body travels.
    StoppedAtDrain,
}

/// What the body of a task returned. The body ran, so it did not stop
/// before running.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BodyEnd {
    Result(ReportedResult),
    WorkerFailure(FailureDetail),
    /// The body returned at a worker drain, as [`RunEnd::StoppedAtDrain`].
    StoppedAtDrain,
}

impl From<BodyEnd> for RunEnd {
    fn from(end: BodyEnd) -> Self {
        match end {
            BodyEnd::Result(result) => Self::Result(result),
            BodyEnd::WorkerFailure(detail) => Self::WorkerFailure(detail),
            BodyEnd::StoppedAtDrain => Self::StoppedAtDrain,
        }
    }
}

/// Whether the body of a run that an operator cancelled ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelledBody {
    /// The body ran and has ended; what it returned is dropped.
    Ran,
    /// The cancel came after the start write and before the body started:
    /// the child did not start the body.
    NotStarted,
}

impl CancelledBody {
    fn as_str(self) -> &'static str {
        match self {
            Self::Ran => "ran",
            Self::NotStarted => "not_started",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "ran" => Some(Self::Ran),
            "not_started" => Some(Self::NotStarted),
            _ => None,
        }
    }
}

/// How a run of a shared child ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SeatEnd {
    /// The run ended before its deadline.
    Finished(RunEnd),
    /// The deadline fired and the task has ended; what it returned is
    /// dropped.
    TimedOut,
    /// An operator cancel reached the run before it ended, and the run has
    /// ended; what the body returned is dropped. The child sent
    /// `cancel_fired` for the run first. The start write had returned, so
    /// the frame reports the start.
    Cancelled(CancelledBody),
}

/// The task loop of an isolated child after a task that left no work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoLeftWork {
    /// The child has no task loop.
    NoTaskLoop,
    /// The loop holds no task that is not done.
    LoopHoldsNoTask,
}

/// How the work that an isolated task left on its loop ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeftWorkEnd {
    /// It ended before the child cancelled it.
    InGrace,
    /// It was alive at the end of the grace and ended after a cancel.
    Cancelled,
}

impl LeftWorkEnd {
    fn as_str(self) -> &'static str {
        match self {
            Self::InGrace => "in_grace",
            Self::Cancelled => "cancelled",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "in_grace" => Some(Self::InGrace),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }
}

/// What a child does once the frame that ends a run is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildAfterFrame {
    /// The child takes the next run.
    ServesOn,
    /// The child ends itself once the frame is written. The parent sends it
    /// no run, waits for its exit, and starts a new child. Two causes, told
    /// apart by the exit code: the core of the child stopped
    /// ([`CORE_STOPPED_EXIT_CODE`](super::CORE_STOPPED_EXIT_CODE)), or the
    /// start of the run of an isolated child was refused for good
    /// (its start statement failed with a cause that no resend clears, exit code 1).
    EndsItself,
}

impl ChildAfterFrame {
    fn as_str(self) -> &'static str {
        match self {
            Self::ServesOn => "serves_on",
            Self::EndsItself => "ends_itself",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "serves_on" => Some(Self::ServesOn),
            "ends_itself" => Some(Self::EndsItself),
            _ => None,
        }
    }
}

/// One run of a shared child: its number and its task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RunRef {
    pub dispatch: DispatchNumber,
    pub task_id: Uuid,
}

/// What held a blocked loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoopCulprit {
    /// The task of this run, or a task with its mark.
    Run(RunRef),
    /// The body of the wake-up with this dispatch number, of this workflow
    /// run: a wake-up belongs to no task run.
    WakeUp {
        dispatch: DispatchNumber,
        workflow_run_id: Uuid,
    },
    /// Code that belongs to no run.
    Unknown,
}

/// Boot finished; the child can take a task. The protocol version is always
/// [`PROTOCOL_VERSION`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ReadyFrame {
    pub pid: ProcessId,
    pub rss: RssReading,
}

/// In place of the ready frame: the boot failed, and the child exits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootFailedFrame {
    pub cause: ReportedBootCause,
    pub error_name: BootErrorName,
    pub detail: BootDetail,
}

/// An isolated task ended and left no work on a task loop.
///
/// `started_at` is the start of the attempt: `Reported` for an end with a
/// result envelope, `NotReported` for a stop before running, either for a
/// worker failure.
#[derive(Debug, Clone, PartialEq)]
pub struct ResultFrame {
    pub task_id: Uuid,
    pub end: RunEnd,
    pub started_at: AttemptStart,
    pub rss: RssReading,
    pub task_loop: NoLeftWork,
    pub child: ChildAfterFrame,
}

/// The body of an isolated task returned, and work that it started is still
/// on the task loop. The deadline no longer applies. The body ran, so the
/// attempt started at `started_at`, the time of its start write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodyReturnedFrame {
    pub task_id: Uuid,
    pub returned: BodyEnd,
    pub started_at: DateTime<Utc>,
    pub left: LoopHoldsTasks,
}

/// The work an isolated task left has ended. The parent writes what the body
/// returned and replaces the child.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LeftWorkEndedFrame {
    pub task_id: Uuid,
    pub end: LeftWorkEnd,
    pub rss: RssReading,
}

/// The work an isolated task left did not stop after the cancel rounds. The
/// parent kills the child.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeftWorkStuckFrame {
    pub task_id: Uuid,
    pub still: LoopHoldsTasks,
}

/// A run of a shared child ended; its seat is free.
///
/// `started_at` is the start of the attempt, by the rule of
/// [`ResultFrame::started_at`]; a timed out run reports it or not.
#[derive(Debug, Clone, PartialEq)]
pub struct SharedResultFrame {
    pub run: RunRef,
    pub end: SeatEnd,
    pub started_at: AttemptStart,
    pub rss: RssReading,
    pub child: ChildAfterFrame,
}

/// The task loop of an isolated child after a run that an operator
/// cancelled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelledLoop {
    /// No work that the body started is left.
    NoLeftWork(NoLeftWork),
    /// Work that the body started is still on the loop. The child does not
    /// wait for it; the parent kills the child before the run ends.
    WorkLeft(LoopHoldsTasks),
}

/// An isolated run that a `cancel_run` stopped has ended. The child sends it
/// in place of `result`, once a `cancel_run` for the run came and the body
/// ended or was not started. The start write had returned, so the attempt
/// started at `started_at`.
#[derive(Debug, Clone, PartialEq)]
pub struct RunCancelledFrame {
    pub task_id: Uuid,
    pub body: CancelledBody,
    pub started_at: DateTime<Utc>,
    pub rss: RssReading,
    pub task_loop: CancelledLoop,
    pub child: ChildAfterFrame,
}

/// A run did not stop after its second cancel and its cancel rounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunStuckFrame {
    pub run: RunRef,
    pub work: StuckWork,
}

/// The largest `work` of an `end_progress` frame:
/// [`END_WORK_PER_BYTE`] times one byte more than the largest body. A frame
/// above it is malformed.
pub const END_WORK_BOUND: u64 = END_WORK_PER_BYTE * (MAX_BODY_BYTES + 1);

/// The end-path work of a run since its body returned: the bytes and the
/// values that the passes of its end path handled, from 0 to
/// [`END_WORK_BOUND`].
pub type EndWork = BoundedCount<0, END_WORK_BOUND>;

/// The body of a run returned before its deadline, and its end path still
/// works: `work` is the count of that end path so far. The child sends it
/// only after its latch accepted the return, at most once per
/// `END_PROGRESS_INTERVAL`, and only with a larger `work` than the frame
/// before.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndProgressFrame {
    pub run: RunRef,
    pub work: EndWork,
}

/// How the start of the seat of a run stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostSeatReport {
    /// The seat starts, and the body waits for it.
    Starting,
    /// The seat is ready: the body begins now.
    Ready,
}

impl HostSeatReport {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Ready => "ready",
        }
    }
}

/// The body of a run needs a seat of the host that is not ready
/// (`HostSeat::Starting`). The child sends `Starting` before it waits, and
/// `Ready` when the body begins. No time of the start counts against the
/// timeout of the run. A run that finds a ready seat sends neither, and a run
/// whose seat did not start sends its result after `Starting`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostSeatFrame {
    pub occupant: AttemptOccupant,
    pub report: HostSeatReport,
}

/// The body of an isolated run returned before its deadline, and its end
/// path works. `work` is the count of that end path so far, as in
/// [`EndProgressFrame`].
///
/// The child sends the first frame of a run at its latch, before the end
/// path starts, with `work` 0: the deadline no longer applies to the run.
/// Each later frame comes at most once per `END_PROGRESS_INTERVAL`, and only
/// with a larger `work` than the frame before. A shared child sends
/// [`EndProgressFrame`] in its place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IsolatedEndPathFrame {
    pub task_id: Uuid,
    pub work: EndWork,
}

/// The body of a run returned before its deadline, and work with its mark
/// was still alive one cancel grace later; the child cancels it in rounds.
/// The body ran, so the attempt started at `started_at`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeftoverCancelFrame {
    pub run: RunRef,
    pub returned: BodyEnd,
    pub started_at: DateTime<Utc>,
}

/// The work a run left after its return did not stop after its cancel
/// rounds. The body ran, so the attempt started at `started_at`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeftoverStuckFrame {
    pub run: RunRef,
    pub work: StuckWork,
    pub returned: BodyEnd,
    pub started_at: DateTime<Utc>,
}

/// The event loop of a shared async child has not turned for `blocked_micros`.
/// The parent kills the child at once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoopBlockedFrame {
    pub culprit: LoopCulprit,
    pub blocked_micros: u64,
    pub location: BlockedWhere,
}

/// The cumulative counts of one event handler since its child started.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerCounts {
    /// The name of the handler; not empty.
    pub handler: HandlerName,
    /// The events for which the handler failed.
    pub errors: u64,
    /// The events that the full queue of the handler dropped.
    pub dropped: u64,
}

/// The counts of each event handler of a handler child: at most
/// [`MAX_EVENT_HANDLERS`] handlers, each name once and not empty. A child
/// with no handler has none. Only [`HandlerCountsList::new`] builds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerCountsList(Vec<HandlerCounts>);

/// Why a list of handler counts is not valid.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HandlerCountsInvalid {
    #[error(
        "a handler_stats frame counts at most {max} handlers, not {count}",
        max = MAX_EVENT_HANDLERS
    )]
    TooMany { count: usize },
    #[error("a handler has an empty name")]
    EmptyName,
    #[error("the handler '{name}' is counted twice")]
    RepeatedName { name: HandlerName },
}

impl HandlerCountsList {
    /// The counts of `handlers`, in their order. Pure.
    ///
    /// Errors: [`HandlerCountsInvalid`].
    pub fn new(handlers: Vec<HandlerCounts>) -> Result<Self, HandlerCountsInvalid> {
        match handlers.len() <= MAX_EVENT_HANDLERS {
            true => {}
            false => {
                return Err(HandlerCountsInvalid::TooMany {
                    count: handlers.len(),
                })
            }
        }
        check_handler_names(&handlers)?;
        Ok(Self(handlers))
    }

    pub fn handlers(&self) -> &[HandlerCounts] {
        &self.0
    }
}

/// Every name of `handlers` is not empty and is there once. Pure.
fn check_handler_names(handlers: &[HandlerCounts]) -> Result<(), HandlerCountsInvalid> {
    let mut names = HashSet::with_capacity(handlers.len());
    for counts in handlers {
        let name = counts.handler.as_str();
        match (name.is_empty(), names.insert(name)) {
            (true, _) => return Err(HandlerCountsInvalid::EmptyName),
            (false, false) => {
                return Err(HandlerCountsInvalid::RepeatedName {
                    name: counts.handler.clone(),
                })
            }
            (false, true) => {}
        }
    }
    Ok(())
}

/// The counts of each event handler of a handler child since it started, and
/// its RSS. The child sends one at a fixed
/// interval. Each holds the totals, so a lost frame loses no count.
#[derive(Debug, Clone, PartialEq)]
pub struct HandlerStatsFrame {
    pub handlers: HandlerCountsList,
    pub rss: RssReading,
}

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

/// A workflow wake-up turn ended, and the child could not commit its last
/// transaction: the worker runs the release statement of `ended_how` (the
/// end that the child owed) for it. The body was dropped before the commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpEndNotWrittenFrame {
    pub dispatch: Option<DispatchNumber>,
    pub workflow_run_id: Uuid,
    pub claim_generation: i64,
    /// Database `SeatEndCode` value of the end that the child owed.
    pub ended_how: i16,
    pub steps_recorded: i32,
    /// Why the commit failed: what failed, and the database's answer.
    pub detail: FailureDetail,
}

/// The child has no code of the workflow version that a wake-up names: nothing
/// of the wake-up ran, and the child serves on. The worker gives the wake-up
/// back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeUpCodeMissingFrame {
    pub dispatch: Option<DispatchNumber>,
    pub workflow_run_id: Uuid,
    pub claim_generation: i64,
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

/// A frame from a child to the worker parent.
#[derive(Debug, Clone, PartialEq)]
pub enum ChildFrame {
    Ready(ReadyFrame),
    BootFailed(BootFailedFrame),
    Result(ResultFrame),
    BodyReturned(BodyReturnedFrame),
    LeftWorkEnded(LeftWorkEndedFrame),
    LeftWorkStuck(LeftWorkStuckFrame),
    SharedResult(SharedResultFrame),
    /// The deadline of a run fired. A shared async child cancelled its task.
    DeadlineFired(RunRef),
    /// The cancel grace of a run ran out while it was alive; the child sent
    /// the second cancel.
    SecondCancel(RunRef),
    /// A shared child applied the operator cancel of `cancel_run` to the
    /// run: it gave the cancel to the task, or it will not start the body.
    /// Sent once per run, before its `shared_result` with `cancelled`.
    CancelFired(RunRef),
    /// An isolated run that a `cancel_run` stopped has ended.
    RunCancelled(RunCancelledFrame),
    RunStuck(RunStuckFrame),
    LeftoverCancel(LeftoverCancelFrame),
    LeftoverStuck(LeftoverStuckFrame),
    /// The end path of a run that returned before its deadline still works.
    EndProgress(EndProgressFrame),
    /// The end path of an isolated run that returned before its deadline
    /// works; the first frame is the latch of the run.
    IsolatedEndPath(IsolatedEndPathFrame),
    /// The seat of the host that a run waits for starts, or is ready.
    HostSeat(HostSeatFrame),
    LoopBlocked(LoopBlockedFrame),
    HandlerStats(HandlerStatsFrame),
    /// The feed events that the child committed, for the handlers of the app.
    NoticeEvents(NoticeBatch),
    /// A wake-up of the child committed since its last such frame, so feed
    /// events of the child may wait for their order.
    FeedWritten,
    /// A workflow wake-up turn ended on a child seat.
    WakeUpEnded(WakeUpEndedFrame),
    /// A workflow wake-up turn ended and its last transaction was not
    /// committed: the worker writes it.
    WakeUpEndNotWritten(WakeUpEndNotWrittenFrame),
    /// The child has no code of the workflow version of a wake-up, and ran
    /// nothing of it.
    WakeUpCodeMissing(WakeUpCodeMissingFrame),
    /// A workflow wake-up turn remained stuck after cancel grace.
    WakeUpStuck(WakeUpStuckFrame),
    /// A call of the body of a task attempt: the parent runs it and answers
    /// with an `attempt_reply` frame.
    AttemptCall(AttemptCallFrame),
}

/// Why the parent refuses a child frame. Each refusal kills the child.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ChildFrameRefusal {
    #[error(transparent)]
    Malformed(#[from] MalformedFrame),
    /// Only a ready frame gives this.
    #[error(transparent)]
    ProtocolMismatch(ProtocolMismatch),
}

fn protocol_refusal(check: ProtocolCheck) -> ChildFrameRefusal {
    match check {
        ProtocolCheck::Mismatch(mismatch) => ChildFrameRefusal::ProtocolMismatch(mismatch),
        ProtocolCheck::Malformed(malformed) => ChildFrameRefusal::Malformed(malformed),
    }
}

// ---------------------------------------------------------------------------
// Encoding
// ---------------------------------------------------------------------------

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ChildWire<'a> {
    Ready {
        protocol: u32,
        pid: u32,
        rss_mb: Option<f64>,
    },
    BootFailed {
        cause: BootCauseWire,
        error_name: &'a str,
        detail: &'a str,
    },
    Result {
        task_id: Uuid,
        end: EndWire<'a>,
        started_at: StartWire,
        rss_mb: Option<f64>,
        task_loop: TaskLoopWire,
        child: &'static str,
    },
    BodyReturned {
        task_id: Uuid,
        returned: EndWire<'a>,
        started_at: String,
        left: HeldWire<'a>,
    },
    LeftWorkEnded {
        task_id: Uuid,
        end: &'static str,
        rss_mb: Option<f64>,
    },
    LeftWorkStuck {
        task_id: Uuid,
        still: HeldWire<'a>,
    },
    SharedResult {
        dispatch: u64,
        task_id: Uuid,
        end: EndWire<'a>,
        started_at: StartWire,
        rss_mb: Option<f64>,
        child: &'static str,
    },
    DeadlineFired {
        dispatch: u64,
        task_id: Uuid,
    },
    SecondCancel {
        dispatch: u64,
        task_id: Uuid,
    },
    CancelFired {
        dispatch: u64,
        task_id: Uuid,
    },
    RunCancelled {
        task_id: Uuid,
        body: &'static str,
        started_at: String,
        rss_mb: Option<f64>,
        task_loop: CancelledLoopWire<'a>,
        child: &'static str,
    },
    RunStuck {
        dispatch: u64,
        task_id: Uuid,
        tasks: u64,
        executor_items: u64,
        names: &'a [LeftoverName],
    },
    LeftoverCancel {
        dispatch: u64,
        task_id: Uuid,
        returned: EndWire<'a>,
        started_at: String,
    },
    LeftoverStuck {
        dispatch: u64,
        task_id: Uuid,
        tasks: u64,
        executor_items: u64,
        names: &'a [LeftoverName],
        returned: EndWire<'a>,
        started_at: String,
    },
    EndProgress {
        dispatch: u64,
        task_id: Uuid,
        work: u64,
    },
    IsolatedEndPath {
        task_id: Uuid,
        work: u64,
    },
    HostSeat {
        dispatch: Option<u64>,
        task_id: Uuid,
        claim_generation: Option<i64>,
        report: &'static str,
    },
    LoopBlocked {
        culprit: CulpritWire,
        blocked_micros: u64,
        #[serde(rename = "where")]
        location: &'a str,
    },
    HandlerStats {
        handlers: Vec<HandlerCountsWire<'a>>,
        rss_mb: Option<f64>,
    },
    FeedWritten,
    NoticeEvents {
        count: u16,
    },
    WakeUpEnded {
        dispatch: Option<u64>,
        workflow_run_id: Uuid,
        claim_generation: i64,
        ended_how: i16,
        steps_recorded: i32,
        phase_at_end: &'static str,
        body_dropped_before_commit: bool,
        rss_mb: Option<f64>,
        child: &'static str,
    },
    WakeUpEndNotWritten {
        dispatch: Option<u64>,
        workflow_run_id: Uuid,
        claim_generation: i64,
        ended_how: i16,
        steps_recorded: i32,
        detail: &'a str,
    },
    WakeUpCodeMissing {
        dispatch: Option<u64>,
        workflow_run_id: Uuid,
        claim_generation: i64,
    },
    WakeUpStuck {
        dispatch: Option<u64>,
        workflow_run_id: Uuid,
        claim_generation: i64,
        phase: &'static str,
        tasks: u64,
        executor_items: u64,
        names: &'a [LeftoverName],
    },
    AttemptCall {
        call_id: u64,
        dispatch: Option<u64>,
        task_id: Uuid,
        claim_generation: Option<i64>,
        call_meta_bytes: u64,
    },
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum StartWire {
    Reported { time: String },
    NotReported,
}

#[derive(Serialize)]
struct HandlerCountsWire<'a> {
    handler: &'a str,
    errors: u64,
    dropped: u64,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum BootCauseWire {
    AppLoadFailed,
    AnotherAppServed,
    ChildPoolSetupFailed,
    ResourceShortage { errno: &'static str },
    TaskLoopCreateFailed,
    ThreadStartRefused,
    StartHookFailed,
}

/// The end of a run, a returned body or a seat. A value and an error travel
/// in the body, so they have no field of their own: the body of `value` is the
/// plain stored form of the value, and the body of `error` is the result
/// envelope of the error.
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum EndWire<'a> {
    Value,
    Error,
    WorkerFailure { detail: &'a str },
    StoppedAtDrain,
    TimedOut,
    Cancelled { body: &'static str },
}

#[derive(Serialize)]
#[serde(tag = "kind")]
enum TaskLoopWire {
    #[serde(rename = "none")]
    NoTaskLoop,
    #[serde(rename = "empty")]
    LoopHoldsNoTask,
}

#[derive(Serialize)]
#[serde(tag = "kind")]
enum CancelledLoopWire<'a> {
    #[serde(rename = "none")]
    NoTaskLoop,
    #[serde(rename = "empty")]
    LoopHoldsNoTask,
    #[serde(rename = "held")]
    WorkLeft {
        count: u64,
        names: &'a [LeftoverName],
    },
}

#[derive(Serialize)]
struct HeldWire<'a> {
    count: u64,
    names: &'a [LeftoverName],
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum CulpritWire {
    Run {
        dispatch: u64,
        task_id: Uuid,
    },
    WakeUp {
        dispatch: u64,
        workflow_run_id: Uuid,
    },
    Unknown,
}

fn boot_cause_wire(cause: ReportedBootCause) -> BootCauseWire {
    match cause {
        ReportedBootCause::AppLoadFailed => BootCauseWire::AppLoadFailed,
        ReportedBootCause::AnotherAppServed => BootCauseWire::AnotherAppServed,
        ReportedBootCause::ChildPoolSetupFailed => BootCauseWire::ChildPoolSetupFailed,
        ReportedBootCause::ResourceShortage(errno) => BootCauseWire::ResourceShortage {
            errno: errno.as_str(),
        },
        ReportedBootCause::TaskLoopCreateFailed => BootCauseWire::TaskLoopCreateFailed,
        ReportedBootCause::ThreadStartRefused => BootCauseWire::ThreadStartRefused,
        ReportedBootCause::StartHookFailed => BootCauseWire::StartHookFailed,
    }
}

/// The body of a frame that carries none.
const NO_FRAME_BODY: FrameBody<'static> = FrameBody::Bytes(NO_BODY);

fn result_wire(result: &ReportedResult) -> EndWire<'static> {
    match result {
        ReportedResult::Value(_) => EndWire::Value,
        ReportedResult::Error(_) => EndWire::Error,
    }
}

/// The metadata of a run end, and the body it carries.
fn run_end_wire(end: &RunEnd) -> (EndWire<'_>, FrameBody<'_>) {
    match end {
        RunEnd::Result(result) => (result_wire(result), result.into()),
        RunEnd::WorkerFailure(detail) => (
            EndWire::WorkerFailure {
                detail: detail.as_str(),
            },
            NO_FRAME_BODY,
        ),
        RunEnd::StoppedAtDrain => (EndWire::StoppedAtDrain, NO_FRAME_BODY),
    }
}

fn body_end_wire(end: &BodyEnd) -> (EndWire<'_>, FrameBody<'_>) {
    match end {
        BodyEnd::Result(result) => (result_wire(result), result.into()),
        BodyEnd::WorkerFailure(detail) => (
            EndWire::WorkerFailure {
                detail: detail.as_str(),
            },
            NO_FRAME_BODY,
        ),
        BodyEnd::StoppedAtDrain => (EndWire::StoppedAtDrain, NO_FRAME_BODY),
    }
}

fn seat_end_wire(end: &SeatEnd) -> (EndWire<'_>, FrameBody<'_>) {
    match end {
        SeatEnd::Finished(run_end) => run_end_wire(run_end),
        SeatEnd::TimedOut => (EndWire::TimedOut, NO_FRAME_BODY),
        SeatEnd::Cancelled(body) => (
            EndWire::Cancelled {
                body: body.as_str(),
            },
            NO_FRAME_BODY,
        ),
    }
}

fn cancelled_loop_wire(task_loop: &CancelledLoop) -> CancelledLoopWire<'_> {
    match task_loop {
        CancelledLoop::NoLeftWork(NoLeftWork::NoTaskLoop) => CancelledLoopWire::NoTaskLoop,
        CancelledLoop::NoLeftWork(NoLeftWork::LoopHoldsNoTask) => {
            CancelledLoopWire::LoopHoldsNoTask
        }
        CancelledLoop::WorkLeft(held) => CancelledLoopWire::WorkLeft {
            count: held.count().get(),
            names: held.names(),
        },
    }
}

fn task_loop_wire(task_loop: NoLeftWork) -> TaskLoopWire {
    match task_loop {
        NoLeftWork::NoTaskLoop => TaskLoopWire::NoTaskLoop,
        NoLeftWork::LoopHoldsNoTask => TaskLoopWire::LoopHoldsNoTask,
    }
}

fn held_wire(held: &LoopHoldsTasks) -> HeldWire<'_> {
    HeldWire {
        count: held.count().get(),
        names: held.names(),
    }
}

fn start_wire(started_at: AttemptStart) -> StartWire {
    match started_at {
        AttemptStart::Reported { started_at } => StartWire::Reported {
            time: time_text(&started_at),
        },
        AttemptStart::NotReported => StartWire::NotReported,
    }
}

fn handler_counts_wire(handlers: &HandlerCountsList) -> Vec<HandlerCountsWire<'_>> {
    handlers
        .handlers()
        .iter()
        .map(|counts| HandlerCountsWire {
            handler: counts.handler.as_str(),
            errors: counts.errors,
            dropped: counts.dropped,
        })
        .collect()
}

fn culprit_wire(culprit: LoopCulprit) -> CulpritWire {
    match culprit {
        LoopCulprit::Run(run) => CulpritWire::Run {
            dispatch: run.dispatch.get(),
            task_id: run.task_id,
        },
        LoopCulprit::WakeUp {
            dispatch,
            workflow_run_id,
        } => CulpritWire::WakeUp {
            dispatch: dispatch.get(),
            workflow_run_id,
        },
        LoopCulprit::Unknown => CulpritWire::Unknown,
    }
}

/// Encode a child frame. `Err`: the metadata or the result is over a bound
/// of the header; nothing is sent then.
pub fn encode_child_frame(frame: &ChildFrame) -> Result<EncodedFrame<'_>, FrameEncodeError> {
    match frame {
        ChildFrame::Ready(ready) => pack(
            &ChildWire::Ready {
                protocol: PROTOCOL_VERSION,
                pid: ready.pid.get(),
                rss_mb: ready.rss.wire(),
            },
            NO_BODY,
        ),
        ChildFrame::BootFailed(failed) => pack(
            &ChildWire::BootFailed {
                cause: boot_cause_wire(failed.cause),
                error_name: failed.error_name.as_str(),
                detail: failed.detail.as_str(),
            },
            NO_BODY,
        ),
        ChildFrame::Result(result) => {
            let (end, body) = run_end_wire(&result.end);
            pack(
                &ChildWire::Result {
                    task_id: result.task_id,
                    end,
                    started_at: start_wire(result.started_at),
                    rss_mb: result.rss.wire(),
                    task_loop: task_loop_wire(result.task_loop),
                    child: result.child.as_str(),
                },
                body,
            )
        }
        ChildFrame::BodyReturned(returned) => {
            let (end, body) = body_end_wire(&returned.returned);
            pack(
                &ChildWire::BodyReturned {
                    task_id: returned.task_id,
                    returned: end,
                    started_at: time_text(&returned.started_at),
                    left: held_wire(&returned.left),
                },
                body,
            )
        }
        ChildFrame::LeftWorkEnded(ended) => pack(
            &ChildWire::LeftWorkEnded {
                task_id: ended.task_id,
                end: ended.end.as_str(),
                rss_mb: ended.rss.wire(),
            },
            NO_BODY,
        ),
        ChildFrame::LeftWorkStuck(stuck) => pack(
            &ChildWire::LeftWorkStuck {
                task_id: stuck.task_id,
                still: held_wire(&stuck.still),
            },
            NO_BODY,
        ),
        ChildFrame::SharedResult(result) => {
            let (end, body) = seat_end_wire(&result.end);
            pack(
                &ChildWire::SharedResult {
                    dispatch: result.run.dispatch.get(),
                    task_id: result.run.task_id,
                    end,
                    started_at: start_wire(result.started_at),
                    rss_mb: result.rss.wire(),
                    child: result.child.as_str(),
                },
                body,
            )
        }
        ChildFrame::DeadlineFired(run) => pack(
            &ChildWire::DeadlineFired {
                dispatch: run.dispatch.get(),
                task_id: run.task_id,
            },
            NO_BODY,
        ),
        ChildFrame::SecondCancel(run) => pack(
            &ChildWire::SecondCancel {
                dispatch: run.dispatch.get(),
                task_id: run.task_id,
            },
            NO_BODY,
        ),
        ChildFrame::CancelFired(run) => pack(
            &ChildWire::CancelFired {
                dispatch: run.dispatch.get(),
                task_id: run.task_id,
            },
            NO_BODY,
        ),
        ChildFrame::RunCancelled(cancelled) => pack(
            &ChildWire::RunCancelled {
                task_id: cancelled.task_id,
                body: cancelled.body.as_str(),
                started_at: time_text(&cancelled.started_at),
                rss_mb: cancelled.rss.wire(),
                task_loop: cancelled_loop_wire(&cancelled.task_loop),
                child: cancelled.child.as_str(),
            },
            NO_BODY,
        ),
        ChildFrame::RunStuck(stuck) => pack(
            &ChildWire::RunStuck {
                dispatch: stuck.run.dispatch.get(),
                task_id: stuck.run.task_id,
                tasks: stuck.work.tasks(),
                executor_items: stuck.work.executor_items(),
                names: stuck.work.names(),
            },
            NO_BODY,
        ),
        ChildFrame::LeftoverCancel(cancel) => {
            let (end, body) = body_end_wire(&cancel.returned);
            pack(
                &ChildWire::LeftoverCancel {
                    dispatch: cancel.run.dispatch.get(),
                    task_id: cancel.run.task_id,
                    returned: end,
                    started_at: time_text(&cancel.started_at),
                },
                body,
            )
        }
        ChildFrame::LeftoverStuck(stuck) => {
            let (end, body) = body_end_wire(&stuck.returned);
            pack(
                &ChildWire::LeftoverStuck {
                    dispatch: stuck.run.dispatch.get(),
                    task_id: stuck.run.task_id,
                    tasks: stuck.work.tasks(),
                    executor_items: stuck.work.executor_items(),
                    names: stuck.work.names(),
                    returned: end,
                    started_at: time_text(&stuck.started_at),
                },
                body,
            )
        }
        ChildFrame::EndProgress(progress) => pack(
            &ChildWire::EndProgress {
                dispatch: progress.run.dispatch.get(),
                task_id: progress.run.task_id,
                work: progress.work.get(),
            },
            NO_BODY,
        ),
        ChildFrame::HostSeat(seat) => pack(
            &ChildWire::HostSeat {
                dispatch: seat.occupant.dispatch().map(DispatchNumber::get),
                task_id: seat.occupant.task_id(),
                claim_generation: seat.occupant.claim_generation(),
                report: seat.report.as_str(),
            },
            NO_BODY,
        ),
        ChildFrame::IsolatedEndPath(end_path) => pack(
            &ChildWire::IsolatedEndPath {
                task_id: end_path.task_id,
                work: end_path.work.get(),
            },
            NO_BODY,
        ),
        ChildFrame::LoopBlocked(blocked) => pack(
            &ChildWire::LoopBlocked {
                culprit: culprit_wire(blocked.culprit),
                blocked_micros: blocked.blocked_micros,
                location: blocked.location.as_str(),
            },
            NO_BODY,
        ),
        ChildFrame::HandlerStats(stats) => pack(
            &ChildWire::HandlerStats {
                handlers: handler_counts_wire(&stats.handlers),
                rss_mb: stats.rss.wire(),
            },
            NO_BODY,
        ),
        ChildFrame::FeedWritten => pack(&ChildWire::FeedWritten, NO_BODY),
        ChildFrame::NoticeEvents(batch) => pack(
            &ChildWire::NoticeEvents {
                count: batch.event_count() as u16,
            },
            batch.packed(),
        ),
        ChildFrame::WakeUpEnded(ended) => pack(
            &ChildWire::WakeUpEnded {
                dispatch: ended.dispatch.map(DispatchNumber::get),
                workflow_run_id: ended.workflow_run_id,
                claim_generation: ended.claim_generation,
                ended_how: ended.ended_how,
                steps_recorded: ended.steps_recorded,
                phase_at_end: ended.phase_at_end.as_str(),
                body_dropped_before_commit: ended.body_dropped_before_commit,
                rss_mb: ended.rss.wire(),
                child: ended.child.as_str(),
            },
            NO_BODY,
        ),
        ChildFrame::WakeUpEndNotWritten(not_written) => pack(
            &ChildWire::WakeUpEndNotWritten {
                dispatch: not_written.dispatch.map(DispatchNumber::get),
                workflow_run_id: not_written.workflow_run_id,
                claim_generation: not_written.claim_generation,
                ended_how: not_written.ended_how,
                steps_recorded: not_written.steps_recorded,
                detail: not_written.detail.as_str(),
            },
            NO_BODY,
        ),
        ChildFrame::WakeUpCodeMissing(missing) => pack(
            &ChildWire::WakeUpCodeMissing {
                dispatch: missing.dispatch.map(DispatchNumber::get),
                workflow_run_id: missing.workflow_run_id,
                claim_generation: missing.claim_generation,
            },
            NO_BODY,
        ),
        ChildFrame::WakeUpStuck(stuck) => pack(
            &ChildWire::WakeUpStuck {
                dispatch: stuck.dispatch.map(DispatchNumber::get),
                workflow_run_id: stuck.workflow_run_id,
                claim_generation: stuck.claim_generation,
                phase: stuck.phase.as_str(),
                tasks: stuck.work.tasks(),
                executor_items: stuck.work.executor_items(),
                names: stuck.work.names(),
            },
            NO_BODY,
        ),
        ChildFrame::AttemptCall(call) => pack(
            &ChildWire::AttemptCall {
                call_id: call.call_id.get(),
                dispatch: call.occupant.dispatch().map(DispatchNumber::get),
                task_id: call.occupant.task_id(),
                claim_generation: call.occupant.claim_generation(),
                call_meta_bytes: call.meta_len() as u64,
            },
            call.body(),
        ),
    }
}

// ---------------------------------------------------------------------------
// Decoding
// ---------------------------------------------------------------------------

/// Build a child frame from received bytes. Used by the parent.
///
/// A ready frame names its protocol version first: a frame of another
/// version gives [`ChildFrameRefusal::ProtocolMismatch`] before any other
/// field is read.
pub fn decode_child_frame(meta: &[u8], body: Vec<u8>) -> Result<ChildFrame, ChildFrameRefusal> {
    let map = parse_metadata(meta)?;
    let fields = Fields::root(&map);
    let frame = match fields.kind()? {
        "ready" => {
            check_protocol(&map).map_err(protocol_refusal)?;
            ChildFrame::Ready(decode_ready(&fields, &body)?)
        }
        "boot_failed" => ChildFrame::BootFailed(decode_boot_failed(&fields, &body)?),
        "result" => ChildFrame::Result(decode_result(&fields, body)?),
        "body_returned" => ChildFrame::BodyReturned(decode_body_returned(&fields, body)?),
        "left_work_ended" => ChildFrame::LeftWorkEnded(decode_left_work_ended(&fields, &body)?),
        "left_work_stuck" => ChildFrame::LeftWorkStuck(decode_left_work_stuck(&fields, &body)?),
        "shared_result" => ChildFrame::SharedResult(decode_shared_result(&fields, body)?),
        "deadline_fired" => ChildFrame::DeadlineFired(decode_run_report(&fields, &body)?),
        "second_cancel" => ChildFrame::SecondCancel(decode_run_report(&fields, &body)?),
        "cancel_fired" => ChildFrame::CancelFired(decode_run_report(&fields, &body)?),
        "run_cancelled" => ChildFrame::RunCancelled(decode_run_cancelled(&fields, &body)?),
        "run_stuck" => ChildFrame::RunStuck(decode_run_stuck(&fields, &body)?),
        "leftover_cancel" => ChildFrame::LeftoverCancel(decode_leftover_cancel(&fields, body)?),
        "leftover_stuck" => ChildFrame::LeftoverStuck(decode_leftover_stuck(&fields, body)?),
        "end_progress" => ChildFrame::EndProgress(decode_end_progress(&fields, &body)?),
        "isolated_end_path" => {
            ChildFrame::IsolatedEndPath(decode_isolated_end_path(&fields, &body)?)
        }
        "host_seat" => ChildFrame::HostSeat(decode_host_seat(&fields, &body)?),
        "loop_blocked" => ChildFrame::LoopBlocked(decode_loop_blocked(&fields, &body)?),
        "handler_stats" => ChildFrame::HandlerStats(decode_handler_stats(&fields, &body)?),
        "notice_events" => ChildFrame::NoticeEvents(decode_notice_events(&fields, body)?),
        "feed_written" => {
            fields.only(&["kind"])?;
            no_body("feed_written", &body)?;
            ChildFrame::FeedWritten
        }
        "wake_up_ended" => ChildFrame::WakeUpEnded(decode_wake_up_ended(&fields, &body)?),
        "wake_up_end_not_written" => {
            ChildFrame::WakeUpEndNotWritten(decode_wake_up_end_not_written(&fields, &body)?)
        }
        "wake_up_code_missing" => {
            ChildFrame::WakeUpCodeMissing(decode_wake_up_code_missing(&fields, &body)?)
        }
        "wake_up_stuck" => ChildFrame::WakeUpStuck(decode_wake_up_stuck(&fields, &body)?),
        "attempt_call" => ChildFrame::AttemptCall(decode_attempt_call(&fields, body)?),
        other => return Err(fields.unknown_kind(other).into()),
    };
    Ok(frame)
}

fn decode_ready(fields: &Fields<'_>, body: &[u8]) -> Result<ReadyFrame, MalformedFrame> {
    fields.only(&["kind", "protocol", "pid", "rss_mb"])?;
    no_body("ready", body)?;
    let pid = u32::try_from(fields.whole("pid")?)
        .ok()
        .and_then(ProcessId::new)
        .ok_or_else(|| fields.out_of_bounds("pid"))?;
    Ok(ReadyFrame {
        pid,
        rss: fields.rss("rss_mb")?,
    })
}

fn decode_boot_cause(cause: &Fields<'_>) -> Result<ReportedBootCause, MalformedFrame> {
    match cause.kind()? {
        "app_load_failed" => {
            cause.only(&["kind"])?;
            Ok(ReportedBootCause::AppLoadFailed)
        }
        "another_app_served" => {
            cause.only(&["kind"])?;
            Ok(ReportedBootCause::AnotherAppServed)
        }
        "child_pool_setup_failed" => {
            cause.only(&["kind"])?;
            Ok(ReportedBootCause::ChildPoolSetupFailed)
        }
        "resource_shortage" => {
            cause.only(&["kind", "errno"])?;
            ShortageErrno::from_name(cause.text("errno")?)
                .map(ReportedBootCause::ResourceShortage)
                .ok_or_else(|| {
                    cause.broken_rule("errno", "is not one of EMFILE, ENFILE, ENOMEM, EAGAIN")
                })
        }
        "task_loop_create_failed" => {
            cause.only(&["kind"])?;
            Ok(ReportedBootCause::TaskLoopCreateFailed)
        }
        "thread_start_refused" => {
            cause.only(&["kind"])?;
            Ok(ReportedBootCause::ThreadStartRefused)
        }
        "start_hook_failed" => {
            cause.only(&["kind"])?;
            Ok(ReportedBootCause::StartHookFailed)
        }
        "spawn_failed" => Err(cause.broken_rule("kind", "a child cannot report a spawn failure")),
        other => Err(cause.unknown_kind(other)),
    }
}

fn decode_boot_failed(fields: &Fields<'_>, body: &[u8]) -> Result<BootFailedFrame, MalformedFrame> {
    fields.only(&["kind", "cause", "error_name", "detail"])?;
    no_body("boot_failed", body)?;
    Ok(BootFailedFrame {
        cause: decode_boot_cause(&fields.object("cause")?)?,
        error_name: fields.bounded_text("error_name")?,
        detail: fields.bounded_text("detail")?,
    })
}

/// The value whose plain stored form is `body`. Copies nothing.
///
/// The one check of the value in the parent: its text is a user value, by the
/// rule that the child host judges the output of a body with. The child runs
/// user code, so nothing that it says about the text replaces the check. A
/// refused text is not the text that the child judged: the frame is malformed.
fn decode_value(end: &Fields<'_>, body: Vec<u8>) -> Result<ReportedResult, MalformedFrame> {
    let value = PlainStoredValue::of_stored(body).map_err(|_no_plain_header| {
        end.broken_rule(
            "kind",
            "names a value, and the body is not the stored form of one",
        )
    })?;
    check_json_bytes_with(value.plain(), TextRule::UserValue)
        .map_err(MalformedFrame::ValueRefused)?;
    Ok(ReportedResult::Value(ReportedValue::Owned(value)))
}

/// The error whose result envelope is `body`.
fn decode_error(body: Vec<u8>) -> Result<ReportedResult, MalformedFrame> {
    ReportedError::read(text_body(body)?)
        .map(ReportedResult::Error)
        .map_err(|detail| MalformedFrame::ErrorNotReadable { detail })
}

/// A run end; the body is the bytes of a `value` or an `error` end and empty for
/// `worker_failure`. Protocol v11 rejects `stopped_before_running` as malformed
/// because attempts are begun in the parent before hand-off.
fn decode_run_end(end: &Fields<'_>, body: Vec<u8>) -> Result<RunEnd, MalformedFrame> {
    match end.kind()? {
        "value" => {
            end.only(&["kind"])?;
            Ok(RunEnd::Result(decode_value(end, body)?))
        }
        "error" => {
            end.only(&["kind"])?;
            Ok(RunEnd::Result(decode_error(body)?))
        }
        "worker_failure" => {
            end.only(&["kind", "detail"])?;
            no_body("worker_failure", &body)?;
            Ok(RunEnd::WorkerFailure(end.bounded_text("detail")?))
        }
        "stopped_at_drain" => {
            end.only(&["kind"])?;
            no_body("stopped_at_drain", &body)?;
            Ok(RunEnd::StoppedAtDrain)
        }
        other => Err(end.unknown_kind(other)),
    }
}

fn decode_body_end(end: &Fields<'_>, body: Vec<u8>) -> Result<BodyEnd, MalformedFrame> {
    match end.kind()? {
        "value" => {
            end.only(&["kind"])?;
            Ok(BodyEnd::Result(decode_value(end, body)?))
        }
        "error" => {
            end.only(&["kind"])?;
            Ok(BodyEnd::Result(decode_error(body)?))
        }
        "worker_failure" => {
            end.only(&["kind", "detail"])?;
            no_body("worker_failure", &body)?;
            Ok(BodyEnd::WorkerFailure(end.bounded_text("detail")?))
        }
        "stopped_at_drain" => {
            end.only(&["kind"])?;
            no_body("stopped_at_drain", &body)?;
            Ok(BodyEnd::StoppedAtDrain)
        }
        other => Err(end.unknown_kind(other)),
    }
}

fn decode_seat_end(end: &Fields<'_>, body: Vec<u8>) -> Result<SeatEnd, MalformedFrame> {
    match end.kind()? {
        "timed_out" => {
            end.only(&["kind"])?;
            no_body("timed_out", &body)?;
            Ok(SeatEnd::TimedOut)
        }
        "cancelled" => {
            end.only(&["kind", "body"])?;
            no_body("cancelled", &body)?;
            Ok(SeatEnd::Cancelled(decode_cancelled_body(end)?))
        }
        _ => decode_run_end(end, body).map(SeatEnd::Finished),
    }
}

fn decode_cancelled_body(fields: &Fields<'_>) -> Result<CancelledBody, MalformedFrame> {
    CancelledBody::parse(fields.text("body")?)
        .ok_or_else(|| fields.broken_rule("body", "is not one of ran, not_started"))
}

/// The task loop after a cancelled isolated run: `none`, `empty`, or `held`
/// with the count and the names of the work left.
fn decode_cancelled_loop(task_loop: &Fields<'_>) -> Result<CancelledLoop, MalformedFrame> {
    match task_loop.kind()? {
        "none" => {
            task_loop.only(&["kind"])?;
            Ok(CancelledLoop::NoLeftWork(NoLeftWork::NoTaskLoop))
        }
        "empty" => {
            task_loop.only(&["kind"])?;
            Ok(CancelledLoop::NoLeftWork(NoLeftWork::LoopHoldsNoTask))
        }
        "held" => {
            task_loop.only(&["kind", "count", "names"])?;
            let count = NonZeroU64::new(task_loop.whole("count")?)
                .ok_or_else(|| task_loop.out_of_bounds("count"))?;
            let names = task_loop.bounded_text_list("names")?;
            LoopHoldsTasks::new(count, names)
                .map(CancelledLoop::WorkLeft)
                .map_err(|_| task_loop.broken_rule("names", "must name min(count, 10) tasks"))
        }
        other => Err(task_loop.unknown_kind(other)),
    }
}

fn decode_run_cancelled(
    fields: &Fields<'_>,
    body: &[u8],
) -> Result<RunCancelledFrame, MalformedFrame> {
    fields.only(&[
        "kind",
        "task_id",
        "body",
        "started_at",
        "rss_mb",
        "task_loop",
        "child",
    ])?;
    no_body("run_cancelled", body)?;
    Ok(RunCancelledFrame {
        task_id: fields.task_id("task_id")?,
        body: decode_cancelled_body(fields)?,
        started_at: fields.time("started_at")?,
        rss: fields.rss("rss_mb")?,
        task_loop: decode_cancelled_loop(&fields.object("task_loop")?)?,
        child: decode_child_after(fields)?,
    })
}

fn decode_task_loop(task_loop: &Fields<'_>) -> Result<NoLeftWork, MalformedFrame> {
    let kind = task_loop.kind()?;
    task_loop.only(&["kind"])?;
    match kind {
        "none" => Ok(NoLeftWork::NoTaskLoop),
        "empty" => Ok(NoLeftWork::LoopHoldsNoTask),
        other => Err(task_loop.unknown_kind(other)),
    }
}

fn decode_held(held: &Fields<'_>) -> Result<LoopHoldsTasks, MalformedFrame> {
    held.only(&["count", "names"])?;
    let count = NonZeroU64::new(held.whole("count")?).ok_or_else(|| held.out_of_bounds("count"))?;
    let names = held.bounded_text_list("names")?;
    LoopHoldsTasks::new(count, names)
        .map_err(|_| held.broken_rule("names", "must name min(count, 10) tasks"))
}

/// What the child does after a frame that ends a run: its `child` field.
fn decode_child_after(fields: &Fields<'_>) -> Result<ChildAfterFrame, MalformedFrame> {
    ChildAfterFrame::parse(fields.text("child")?)
        .ok_or_else(|| fields.broken_rule("child", "is not one of serves_on, ends_itself"))
}

/// The start of an attempt: `reported` with its time, or `not_reported`.
fn decode_start(start: &Fields<'_>) -> Result<AttemptStart, MalformedFrame> {
    match start.kind()? {
        "reported" => {
            start.only(&["kind", "time"])?;
            Ok(AttemptStart::Reported {
                started_at: start.time("time")?,
            })
        }
        "not_reported" => {
            start.only(&["kind"])?;
            Ok(AttemptStart::NotReported)
        }
        other => Err(start.unknown_kind(other)),
    }
}

/// The start of an attempt that ended with `end`, read from the
/// `started_at` field. A stop before running has no start; a result
/// envelope comes after the start write; a worker failure may come before
/// or after it.
fn decode_start_of(fields: &Fields<'_>, end: &RunEnd) -> Result<AttemptStart, MalformedFrame> {
    let started_at = decode_start(&fields.object("started_at")?)?;
    match (end, started_at) {
        (RunEnd::Result(_), AttemptStart::NotReported) => Err(fields.broken_rule(
            "started_at",
            "a run that ended with a result envelope reports its start",
        )),
        (RunEnd::StoppedAtDrain, AttemptStart::NotReported) => Err(fields.broken_rule(
            "started_at",
            "a run that stopped at a drain ran its body, so it reports its start",
        )),
        (RunEnd::Result(_) | RunEnd::StoppedAtDrain, AttemptStart::Reported { .. })
        | (RunEnd::WorkerFailure(_), _) => Ok(started_at),
    }
}

fn decode_result(fields: &Fields<'_>, body: Vec<u8>) -> Result<ResultFrame, MalformedFrame> {
    fields.only(&[
        "kind",
        "task_id",
        "end",
        "started_at",
        "rss_mb",
        "task_loop",
        "child",
    ])?;
    let end = decode_run_end(&fields.object("end")?, body)?;
    Ok(ResultFrame {
        task_id: fields.task_id("task_id")?,
        started_at: decode_start_of(fields, &end)?,
        end,
        rss: fields.rss("rss_mb")?,
        task_loop: decode_task_loop(&fields.object("task_loop")?)?,
        child: decode_child_after(fields)?,
    })
}

fn decode_body_returned(
    fields: &Fields<'_>,
    body: Vec<u8>,
) -> Result<BodyReturnedFrame, MalformedFrame> {
    fields.only(&["kind", "task_id", "returned", "started_at", "left"])?;
    Ok(BodyReturnedFrame {
        task_id: fields.task_id("task_id")?,
        returned: decode_body_end(&fields.object("returned")?, body)?,
        started_at: fields.time("started_at")?,
        left: decode_held(&fields.object("left")?)?,
    })
}

fn decode_left_work_ended(
    fields: &Fields<'_>,
    body: &[u8],
) -> Result<LeftWorkEndedFrame, MalformedFrame> {
    fields.only(&["kind", "task_id", "end", "rss_mb"])?;
    no_body("left_work_ended", body)?;
    let end = LeftWorkEnd::parse(fields.text("end")?)
        .ok_or_else(|| fields.broken_rule("end", "is not one of in_grace, cancelled"))?;
    Ok(LeftWorkEndedFrame {
        task_id: fields.task_id("task_id")?,
        end,
        rss: fields.rss("rss_mb")?,
    })
}

fn decode_left_work_stuck(
    fields: &Fields<'_>,
    body: &[u8],
) -> Result<LeftWorkStuckFrame, MalformedFrame> {
    fields.only(&["kind", "task_id", "still"])?;
    no_body("left_work_stuck", body)?;
    Ok(LeftWorkStuckFrame {
        task_id: fields.task_id("task_id")?,
        still: decode_held(&fields.object("still")?)?,
    })
}

fn decode_run_ref(fields: &Fields<'_>) -> Result<RunRef, MalformedFrame> {
    Ok(RunRef {
        dispatch: fields.dispatch("dispatch")?,
        task_id: fields.task_id("task_id")?,
    })
}

fn decode_shared_result(
    fields: &Fields<'_>,
    body: Vec<u8>,
) -> Result<SharedResultFrame, MalformedFrame> {
    fields.only(&[
        "kind",
        "dispatch",
        "task_id",
        "end",
        "started_at",
        "rss_mb",
        "child",
    ])?;
    let end = decode_seat_end(&fields.object("end")?, body)?;
    let started_at = match &end {
        SeatEnd::Finished(run_end) => decode_start_of(fields, run_end)?,
        SeatEnd::TimedOut => decode_start(&fields.object("started_at")?)?,
        SeatEnd::Cancelled(_) => match decode_start(&fields.object("started_at")?)? {
            reported @ AttemptStart::Reported { .. } => reported,
            AttemptStart::NotReported => {
                return Err(fields.broken_rule(
                    "started_at",
                    "a cancelled run had its start write returned, so it reports its start",
                ))
            }
        },
    };
    Ok(SharedResultFrame {
        run: decode_run_ref(fields)?,
        end,
        started_at,
        rss: fields.rss("rss_mb")?,
        child: decode_child_after(fields)?,
    })
}

/// A report about one run with no other field: `deadline_fired`,
/// `second_cancel` or `cancel_fired`.
fn decode_run_report(fields: &Fields<'_>, body: &[u8]) -> Result<RunRef, MalformedFrame> {
    fields.only(&["kind", "dispatch", "task_id"])?;
    no_body("run report", body)?;
    decode_run_ref(fields)
}

fn decode_stuck_work(fields: &Fields<'_>) -> Result<StuckWork, MalformedFrame> {
    StuckWork::new(
        fields.whole("tasks")?,
        fields.whole("executor_items")?,
        fields.bounded_text_list("names")?,
    )
    .map_err(|_| {
        fields.broken_rule(
            "tasks",
            "a stuck report needs one live task or item and min(tasks, 10) names",
        )
    })
}

fn decode_run_stuck(fields: &Fields<'_>, body: &[u8]) -> Result<RunStuckFrame, MalformedFrame> {
    fields.only(&[
        "kind",
        "dispatch",
        "task_id",
        "tasks",
        "executor_items",
        "names",
    ])?;
    no_body("run_stuck", body)?;
    Ok(RunStuckFrame {
        run: decode_run_ref(fields)?,
        work: decode_stuck_work(fields)?,
    })
}

fn decode_leftover_cancel(
    fields: &Fields<'_>,
    body: Vec<u8>,
) -> Result<LeftoverCancelFrame, MalformedFrame> {
    fields.only(&["kind", "dispatch", "task_id", "returned", "started_at"])?;
    Ok(LeftoverCancelFrame {
        run: decode_run_ref(fields)?,
        returned: decode_body_end(&fields.object("returned")?, body)?,
        started_at: fields.time("started_at")?,
    })
}

fn decode_leftover_stuck(
    fields: &Fields<'_>,
    body: Vec<u8>,
) -> Result<LeftoverStuckFrame, MalformedFrame> {
    fields.only(&[
        "kind",
        "dispatch",
        "task_id",
        "tasks",
        "executor_items",
        "names",
        "returned",
        "started_at",
    ])?;
    Ok(LeftoverStuckFrame {
        run: decode_run_ref(fields)?,
        work: decode_stuck_work(fields)?,
        returned: decode_body_end(&fields.object("returned")?, body)?,
        started_at: fields.time("started_at")?,
    })
}

fn decode_end_progress(
    fields: &Fields<'_>,
    body: &[u8],
) -> Result<EndProgressFrame, MalformedFrame> {
    fields.only(&["kind", "dispatch", "task_id", "work"])?;
    no_body("end_progress", body)?;
    let work = EndWork::new(fields.whole("work")?).ok_or_else(|| fields.out_of_bounds("work"))?;
    Ok(EndProgressFrame {
        run: decode_run_ref(fields)?,
        work,
    })
}

fn decode_host_seat(fields: &Fields<'_>, body: &[u8]) -> Result<HostSeatFrame, MalformedFrame> {
    fields.only(&["kind", "dispatch", "task_id", "claim_generation", "report"])?;
    no_body("host_seat", body)?;
    let report = match fields.text("report")? {
        "starting" => HostSeatReport::Starting,
        "ready" => HostSeatReport::Ready,
        _other => return Err(fields.broken_rule("report", "it is `starting` or `ready`")),
    };
    Ok(HostSeatFrame {
        occupant: decode_occupant(fields)?,
        report,
    })
}

fn decode_isolated_end_path(
    fields: &Fields<'_>,
    body: &[u8],
) -> Result<IsolatedEndPathFrame, MalformedFrame> {
    fields.only(&["kind", "task_id", "work"])?;
    no_body("isolated_end_path", body)?;
    let work = EndWork::new(fields.whole("work")?).ok_or_else(|| fields.out_of_bounds("work"))?;
    Ok(IsolatedEndPathFrame {
        task_id: fields.task_id("task_id")?,
        work,
    })
}

fn decode_culprit(culprit: &Fields<'_>) -> Result<LoopCulprit, MalformedFrame> {
    match culprit.kind()? {
        "run" => {
            culprit.only(&["kind", "dispatch", "task_id"])?;
            Ok(LoopCulprit::Run(decode_run_ref(culprit)?))
        }
        "wake_up" => {
            culprit.only(&["kind", "dispatch", "workflow_run_id"])?;
            Ok(LoopCulprit::WakeUp {
                dispatch: culprit.dispatch("dispatch")?,
                workflow_run_id: culprit.task_id("workflow_run_id")?,
            })
        }
        "unknown" => {
            culprit.only(&["kind"])?;
            Ok(LoopCulprit::Unknown)
        }
        other => Err(culprit.unknown_kind(other)),
    }
}

fn decode_loop_blocked(
    fields: &Fields<'_>,
    body: &[u8],
) -> Result<LoopBlockedFrame, MalformedFrame> {
    fields.only(&["kind", "culprit", "blocked_micros", "where"])?;
    no_body("loop_blocked", body)?;
    Ok(LoopBlockedFrame {
        culprit: decode_culprit(&fields.object("culprit")?)?,
        blocked_micros: fields.whole("blocked_micros")?,
        location: fields.bounded_text("where")?,
    })
}

fn decode_handler_counts(counts: &Fields<'_>) -> Result<HandlerCounts, MalformedFrame> {
    counts.only(&["handler", "errors", "dropped"])?;
    Ok(HandlerCounts {
        handler: counts.bounded_text("handler")?,
        errors: counts.whole("errors")?,
        dropped: counts.whole("dropped")?,
    })
}

fn decode_handler_stats(
    fields: &Fields<'_>,
    body: &[u8],
) -> Result<HandlerStatsFrame, MalformedFrame> {
    fields.only(&["kind", "handlers", "rss_mb"])?;
    no_body("handler_stats", body)?;
    match fields.list_len("handlers")? <= MAX_EVENT_HANDLERS {
        true => {}
        false => return Err(fields.out_of_bounds("handlers")),
    }
    let handlers = fields
        .objects("handlers")?
        .iter()
        .map(decode_handler_counts)
        .collect::<Result<Vec<_>, _>>()?;
    let handlers = HandlerCountsList::new(handlers).map_err(|invalid| match invalid {
        HandlerCountsInvalid::TooMany { .. } => fields.out_of_bounds("handlers"),
        HandlerCountsInvalid::EmptyName => {
            fields.broken_rule("handlers", "a handler has an empty name")
        }
        HandlerCountsInvalid::RepeatedName { .. } => {
            fields.broken_rule("handlers", "names a handler twice")
        }
    })?;
    Ok(HandlerStatsFrame {
        handlers,
        rss: fields.rss("rss_mb")?,
    })
}

fn decode_notice_events(fields: &Fields<'_>, body: Vec<u8>) -> Result<NoticeBatch, MalformedFrame> {
    fields.only(&["kind", "count"])?;
    let count =
        usize::try_from(fields.whole("count")?).map_err(|_over| fields.out_of_bounds("count"))?;
    NoticeBatch::new(count, body).map_err(|_outside| fields.out_of_bounds("count"))
}

fn decode_wake_up_phase(fields: &Fields<'_>, key: &str) -> Result<WakeUpPhase, MalformedFrame> {
    let raw = fields.text(key)?;
    WakeUpPhase::parse(raw).ok_or_else(|| fields.broken_rule(key, "unknown wake-up phase"))
}

fn decode_wake_up_ended(
    fields: &Fields<'_>,
    body: &[u8],
) -> Result<WakeUpEndedFrame, MalformedFrame> {
    fields.only(&[
        "kind",
        "dispatch",
        "workflow_run_id",
        "claim_generation",
        "ended_how",
        "steps_recorded",
        "phase_at_end",
        "body_dropped_before_commit",
        "rss_mb",
        "child",
    ])?;
    no_body("wake_up_ended", body)?;
    let ended_how = fields.positive_i16("ended_how")?;
    let valid_code = crate::catalog::SeatEndCode::from_db_code(ended_how)
        .is_some_and(crate::catalog::SeatEndCode::is_wake_up_code);
    if !valid_code {
        return Err(fields.out_of_bounds("ended_how"));
    }
    Ok(WakeUpEndedFrame {
        dispatch: fields.optional_dispatch("dispatch")?,
        workflow_run_id: fields.task_id("workflow_run_id")?,
        claim_generation: fields.positive_i64("claim_generation")?,
        ended_how,
        steps_recorded: fields.non_negative_i32("steps_recorded")?,
        phase_at_end: decode_wake_up_phase(fields, "phase_at_end")?,
        body_dropped_before_commit: fields.flag("body_dropped_before_commit")?,
        rss: fields.rss("rss_mb")?,
        child: decode_child_after(fields)?,
    })
}

fn decode_wake_up_end_not_written(
    fields: &Fields<'_>,
    body: &[u8],
) -> Result<WakeUpEndNotWrittenFrame, MalformedFrame> {
    fields.only(&[
        "kind",
        "dispatch",
        "workflow_run_id",
        "claim_generation",
        "ended_how",
        "steps_recorded",
        "detail",
    ])?;
    no_body("wake_up_end_not_written", body)?;
    let ended_how = fields.positive_i16("ended_how")?;
    let valid_code = crate::catalog::SeatEndCode::from_db_code(ended_how)
        .is_some_and(crate::catalog::SeatEndCode::is_wake_up_code);
    if !valid_code {
        return Err(fields.out_of_bounds("ended_how"));
    }
    Ok(WakeUpEndNotWrittenFrame {
        dispatch: fields.optional_dispatch("dispatch")?,
        workflow_run_id: fields.task_id("workflow_run_id")?,
        claim_generation: fields.positive_i64("claim_generation")?,
        ended_how,
        steps_recorded: fields.non_negative_i32("steps_recorded")?,
        detail: fields.bounded_text("detail")?,
    })
}

fn decode_wake_up_code_missing(
    fields: &Fields<'_>,
    body: &[u8],
) -> Result<WakeUpCodeMissingFrame, MalformedFrame> {
    fields.only(&["kind", "dispatch", "workflow_run_id", "claim_generation"])?;
    no_body("wake_up_code_missing", body)?;
    Ok(WakeUpCodeMissingFrame {
        dispatch: fields.optional_dispatch("dispatch")?,
        workflow_run_id: fields.task_id("workflow_run_id")?,
        claim_generation: fields.positive_i64("claim_generation")?,
    })
}

fn decode_wake_up_stuck(
    fields: &Fields<'_>,
    body: &[u8],
) -> Result<WakeUpStuckFrame, MalformedFrame> {
    fields.only(&[
        "kind",
        "dispatch",
        "workflow_run_id",
        "claim_generation",
        "phase",
        "tasks",
        "executor_items",
        "names",
    ])?;
    no_body("wake_up_stuck", body)?;
    Ok(WakeUpStuckFrame {
        dispatch: fields.optional_dispatch("dispatch")?,
        workflow_run_id: fields.task_id("workflow_run_id")?,
        claim_generation: fields.positive_i64("claim_generation")?,
        phase: decode_wake_up_phase(fields, "phase")?,
        work: decode_stuck_work(fields)?,
    })
}
