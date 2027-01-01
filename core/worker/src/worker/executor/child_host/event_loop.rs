//! The watch of a host program's own event loop (Python
//! `core/worker/loop_watchdog.py`).
//!
//! A host program that runs task code on an event loop of its own (for
//! example a JavaScript event loop) gives the child a [`HostLoop`]. A timer
//! of that loop calls [`HostLoop::turned`] every [`HOST_LOOP_TURN_TICK`],
//! and the host marks the run, or the wake-up, whose code the loop runs now
//! ([`HostLoop::hold`], [`HostLoop::hold_wake_up`], [`HostLoop::release`]).
//! A host whose own code can write memory of this process writes the mark
//! with no call ([`HostLoop::holder_cell`]). The core knows no host language:
//! a host loop is a loop with turns and a holder mark.
//!
//! The watch thread of the child reads the loop at each pass. When the loop
//! has not turned for `LOOP_BLOCK_LIMIT`, the child sends one `loop_blocked`
//! frame, and the parent kills the child at once; the watch sends no later
//! frame for the loop. The culprit is the held run or wake-up only when every
//! sample of the block saw it: a sample counts once the loop has not turned
//! for [`CULPRIT_SAMPLE_AFTER`], and the read at the report is a sample too.
//! Samples that saw two holders, or none, or a mark that changed during the
//! read, give an unknown culprit.
//!
//! The encode of a returned value counts toward the block: it runs code of
//! the program (a getter, the serializer of a model), and it holds the loop
//! as the body does. The Python and the TypeScript clients encode on the loop
//! and open no span, so an encode above the limit is a blocked loop.
//!
//! A host whose end path runs work of the library only can leave that time
//! out of the block: it brackets the work with [`HostLoop::enter_end_path`]
//! and [`HostLoop::leave_end_path`]. A user callback inside the end path (a
//! conversion, a check, a default function) is task code: the host brackets
//! it with [`HostLoop::enter_user_code`] and [`HostLoop::leave_user_code`],
//! and its time stays charged. The brackets nest as a stack of modes. A
//! pass of the watch charges `now - last turn - excluded time`, and it takes
//! no sample while an end-path span is open. A turn that comes while a span
//! is open is a defect of the host ([`LoopSpanDefect`]): a span is
//! synchronous and closes inside one step of the loop.
//!
//! A host can bracket only the work that its own code runs. Work that the
//! host runtime does before it calls the code, such as the structured clone
//! that receives a message from another thread of the host, is outside every
//! span and counts toward the block.
//!
//! Time in which this process stood still is no block: its container or its
//! host was paused, or it got no processor. The loop could not turn then, and
//! the watch thread did not run either. A pass that comes
//! [`STOOD_STILL_AFTER`] or more after the pass before it starts the block
//! again ([`WatchPasses`]). The poll watch follows the same rule.
//!
//! The watch runs in a shared async child, next to the poll watch of its
//! Rust futures, and in a shared thread child, for its main thread. An
//! isolated child has no watch: the parent holds the deadline.
//!
//! Differences from Python's watchdog, both inside the 5.5 s rule of a
//! blocked loop:
//! - The watch reads the loop at each pass of the child's watch thread,
//!   every 250 ms; Python reads every 100 ms. A block of 5 s gives about 19
//!   samples (Python: about 48), and the report comes at most 5.45 s after
//!   the last turn: 5.25 s, and up to 0.2 s for the source line of the host
//!   program ([`HostLoopProgram::place`]).
//! - In a shared async child the poll watch of the Rust futures and this
//!   watch can each send a `loop_blocked` frame in the same pass. The parent
//!   kills the child at the first frame and takes no action at the second.

use std::fmt;
use std::num::NonZeroUsize;
#[cfg(any(test, feature = "test-support"))]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::holder_cell::{HolderCell, LoopHolder};
use super::run_work::millis_since;
use crate::worker::executor::protocol::{LOOP_BLOCK_LIMIT, STOOD_STILL_AFTER};

/// How often the host's timer records a turn of its loop (Python
/// `LOOP_TURN_TICK_S`). The timer also wakes an idle loop.
pub const HOST_LOOP_TURN_TICK: Duration = Duration::from_millis(100);

/// A sample of the run that a host loop runs counts only when the loop has
/// not turned for this long: two ticks (Python `CULPRIT_SAMPLE_AFTER_MS`).
/// An idle loop turns at each tick, so past two ticks the loop is busy in
/// one turn, and a sample sees code of the block.
const CULPRIT_SAMPLE_AFTER: Duration = Duration::from_millis(200);

const _: () = assert!(
    CULPRIT_SAMPLE_AFTER.as_millis() == 2 * HOST_LOOP_TURN_TICK.as_millis(),
    "a sample counts after two ticks",
);
const _: () = assert!(
    LOOP_BLOCK_LIMIT.as_millis() > CULPRIT_SAMPLE_AFTER.as_millis(),
    "the block limit must leave room for samples of the culprit",
);

/// The loops whose block a task child reports.
pub enum EventLoopWatch {
    /// The child's Rust runtime only: the poll watch times the polls of the
    /// Rust futures of each run (a Rust child).
    RuntimeOnly,
    /// Also the host program's own event loop.
    Host(Arc<HostLoop>),
}

/// The most spans that a host loop holds open at once. A user callback
/// inside the end path may call the codec, which brackets its own callbacks,
/// so the depth follows the nesting of the codec (at most 200 levels, each
/// with one callback) plus the end path itself.
const MAX_OPEN_SPANS: usize = 1_024;

/// What a span charges to the block while it is the innermost open span.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpanMode {
    /// End-path work of the library: its time is not charged.
    Excluded,
    /// Task code: its time is charged.
    Measured,
}

/// One open span, and the start of its current segment. A segment ends when
/// an inner span opens, and starts again when the inner span closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OpenSpan {
    mode: SpanMode,
    segment_start_ms: u64,
}

/// Why a span call of the host is refused. The host is wrong, not the task:
/// the spans of one run of the host are paired and synchronous.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpanDefectKind {
    /// A turn came while `open` spans were open.
    OpenAtTurn { open: usize },
    /// A leave with no span open.
    LeaveWithoutEnter { mode: SpanMode },
    /// A leave of `mode` while the innermost open span has the mode `open`.
    LeaveOfOtherMode { mode: SpanMode, open: SpanMode },
    /// An enter past [`MAX_OPEN_SPANS`].
    TooDeep,
}

/// A refused span call: the state of the host loop did not change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoopSpanDefect {
    kind: SpanDefectKind,
}

impl fmt::Display for LoopSpanDefect {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            SpanDefectKind::OpenAtTurn { open } => write!(
                formatter,
                "the loop turned while {open} end-path or user-code spans were open"
            ),
            SpanDefectKind::LeaveWithoutEnter { mode } => {
                write!(formatter, "a leave of a {mode:?} span with no span open")
            }
            SpanDefectKind::LeaveOfOtherMode { mode, open } => write!(
                formatter,
                "a leave of a {mode:?} span while the innermost open span is {open:?}"
            ),
            SpanDefectKind::TooDeep => {
                write!(formatter, "more than {MAX_OPEN_SPANS} spans open at once")
            }
        }
    }
}

impl std::error::Error for LoopSpanDefect {}

/// The spans of one turn of the loop: the time of closed excluded segments,
/// and the open spans, innermost last.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct SpanRecord {
    /// Milliseconds of closed excluded segments since the last turn.
    excluded_ms: u64,
    open: Vec<OpenSpan>,
}

impl SpanRecord {
    /// Open a span of `mode` at `now_ms`. The segment of the span that was
    /// innermost ends here.
    fn enter(&mut self, mode: SpanMode, now_ms: u64) -> Result<(), LoopSpanDefect> {
        if self.open.len() >= MAX_OPEN_SPANS {
            return Err(LoopSpanDefect {
                kind: SpanDefectKind::TooDeep,
            });
        }
        self.close_segment(now_ms);
        self.open.push(OpenSpan {
            mode,
            segment_start_ms: now_ms,
        });
        Ok(())
    }

    /// Close the innermost span, which must have `mode`, at `now_ms`. The
    /// segment of the span below it starts here.
    fn leave(&mut self, mode: SpanMode, now_ms: u64) -> Result<(), LoopSpanDefect> {
        match self.open.last() {
            None => {
                return Err(LoopSpanDefect {
                    kind: SpanDefectKind::LeaveWithoutEnter { mode },
                })
            }
            Some(innermost) if innermost.mode != mode => {
                return Err(LoopSpanDefect {
                    kind: SpanDefectKind::LeaveOfOtherMode {
                        mode,
                        open: innermost.mode,
                    },
                })
            }
            Some(_) => {}
        }
        self.close_segment(now_ms);
        self.open.pop();
        if let Some(below) = self.open.last_mut() {
            below.segment_start_ms = now_ms;
        }
        Ok(())
    }

    /// A turn at `now_ms`: the excluded time of the turn before restarts. An
    /// open span is a defect and leaves the record as it was.
    fn turned(&mut self) -> Result<(), LoopSpanDefect> {
        match self.open.len() {
            0 => {
                self.excluded_ms = 0;
                Ok(())
            }
            open => Err(LoopSpanDefect {
                kind: SpanDefectKind::OpenAtTurn { open },
            }),
        }
    }

    /// Add the segment of the innermost span, up to `now_ms`, to the excluded
    /// time when that span is excluded.
    fn close_segment(&mut self, now_ms: u64) {
        if let Some(innermost) = self.open.last() {
            match innermost.mode {
                SpanMode::Excluded => {
                    self.excluded_ms = self
                        .excluded_ms
                        .saturating_add(now_ms.saturating_sub(innermost.segment_start_ms));
                }
                SpanMode::Measured => {}
            }
        }
    }

    /// The excluded time since the last turn at `now_ms`, with the segment
    /// of an open excluded span included, and whether such a span is open.
    fn excluded_at(&self, now_ms: u64) -> (u64, ExcludedSpan) {
        match self.open.last() {
            Some(OpenSpan {
                mode: SpanMode::Excluded,
                segment_start_ms,
            }) => (
                self.excluded_ms
                    .saturating_add(now_ms.saturating_sub(*segment_start_ms)),
                ExcludedSpan::Open,
            ),
            Some(OpenSpan {
                mode: SpanMode::Measured,
                ..
            })
            | None => (self.excluded_ms, ExcludedSpan::NotOpen),
        }
    }
}

/// What a host loop holds under one lock: the last turn and the spans of the
/// turn. One lock gives the watch thread a read of both that the loop thread
/// cannot split.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LoopRecord {
    /// Milliseconds from the creation of the loop to the last turn. The
    /// creation of the loop counts as its first turn.
    last_turn_ms: u64,
    spans: SpanRecord,
}

/// The clock of a host loop, in milliseconds from its creation.
enum LoopClock {
    Wall(Instant),
    /// A clock that a test sets.
    #[cfg(any(test, feature = "test-support"))]
    Manual(Arc<AtomicU64>),
    /// A clock that a test sets, and a call that runs at every read of the
    /// clock, before the value is read. A read of the clock happens under the
    /// lock of the record, so the call marks a point inside a step of the
    /// loop.
    #[cfg(any(test, feature = "test-support"))]
    Probed {
        now_ms: Arc<AtomicU64>,
        at_read: Arc<dyn Fn() + Send + Sync>,
    },
}

impl LoopClock {
    fn now_ms(&self) -> u64 {
        match self {
            Self::Wall(epoch) => millis_since(*epoch),
            #[cfg(any(test, feature = "test-support"))]
            Self::Manual(now_ms) => now_ms.load(Ordering::Acquire),
            #[cfg(any(test, feature = "test-support"))]
            Self::Probed { now_ms, at_read } => {
                at_read();
                now_ms.load(Ordering::Acquire)
            }
        }
    }
}

/// What the core asks of the host program about its event loop.
pub trait HostLoopProgram: Send + Sync {
    /// Gives the loop its default executor of `threads` threads: the size
    /// that the worker computed from the seats of the child. A shared async
    /// child calls it once at its boot, before its first start hook.
    fn set_executor_threads(&self, threads: NonZeroUsize);

    /// Where the loop stands now, for the report of a block: a source line of
    /// the host language, or `None` when the host cannot tell. The core calls
    /// it on a thread of its own and does not wait longer than
    /// [`LOOP_PLACE_WAIT`]: a loop can block with a lock of the host runtime
    /// held.
    fn place(&self) -> Option<String>;
}

/// The longest wait for [`HostLoopProgram::place`] before the report of a
/// block goes out with no source line. It delays the kill of the blocked child
/// by at most this time, so the report still comes within 5.5 s of the last
/// turn. Engine tuning: a shorter wait loses the line on a busy host, and no
/// result depends on it.
pub(super) const LOOP_PLACE_WAIT: Duration = Duration::from_millis(200);

/// Name of the thread that asks the host program where its loop stands.
const LOOP_PLACE_THREAD_NAME: &str = "perennial-loop-place";

/// The program behind a host loop.
enum LoopProgram {
    /// The host answers no question about its loop.
    NotAsked,
    Asked(Arc<dyn HostLoopProgram>),
}

/// The event loop of a host program, as the host reports it: its last turn,
/// the run whose code it runs now, and the spans of end-path work that the
/// block measure leaves out. Every method is a short write or read, safe
/// from any thread.
pub struct HostLoop {
    clock: LoopClock,
    record: Mutex<LoopRecord>,
    holder: HolderCell,
    program: LoopProgram,
}

impl Default for HostLoop {
    fn default() -> Self {
        Self::new()
    }
}

impl HostLoop {
    /// A loop that turned now and runs code of no run.
    pub fn new() -> Self {
        Self::with_clock(LoopClock::Wall(Instant::now()))
    }

    /// A loop as [`Self::new`], of a program that the core can ask.
    pub fn of_program(program: Arc<dyn HostLoopProgram>) -> Self {
        Self {
            program: LoopProgram::Asked(program),
            ..Self::new()
        }
    }

    /// Hands the size of the default executor to the program of the loop.
    pub(super) fn set_executor_threads(&self, threads: NonZeroUsize) {
        match &self.program {
            LoopProgram::NotAsked => {}
            LoopProgram::Asked(program) => program.set_executor_threads(threads),
        }
    }

    /// Where the loop stands now, as its program says within
    /// [`LOOP_PLACE_WAIT`]. `None`: the program is not asked, cannot tell, or
    /// gave no answer in time; its thread is then left behind.
    fn place(&self) -> Option<String> {
        let program = match &self.program {
            LoopProgram::NotAsked => return None,
            LoopProgram::Asked(program) => Arc::clone(program),
        };
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let asked = std::thread::Builder::new()
            .name(LOOP_PLACE_THREAD_NAME.to_owned())
            .spawn(move || {
                // The receiver is gone only after the wait passed.
                let _late = sender.send(program.place());
            });
        match asked {
            Ok(_thread) => receiver.recv_timeout(LOOP_PLACE_WAIT).ok().flatten(),
            Err(_no_thread) => None,
        }
    }

    fn with_clock(clock: LoopClock) -> Self {
        Self {
            program: LoopProgram::NotAsked,
            clock,
            record: Mutex::new(LoopRecord {
                last_turn_ms: 0,
                spans: SpanRecord::default(),
            }),
            holder: HolderCell::default(),
        }
    }

    fn lock_record(&self) -> MutexGuard<'_, LoopRecord> {
        // A poisoned lock means a panic while it was held; every update of
        // the record is one step, so it is a valid value.
        self.record.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The loop turned now. The host's timer calls it every
    /// [`HOST_LOOP_TURN_TICK`]. The excluded time of the turn before
    /// restarts. Refused with [`LoopSpanDefect`] while a span is open (a
    /// span closes inside one step of the loop); the loop is then unchanged.
    pub fn turned(&self) -> Result<(), LoopSpanDefect> {
        let mut record = self.lock_record();
        record.spans.turned()?;
        record.last_turn_ms = self.clock.now_ms();
        Ok(())
    }

    /// The loop runs code of the run of task `task_id` now: for example the
    /// first synchronous part of its body, or of work that it started.
    pub fn hold(&self, task_id: Uuid) {
        let _one_writer = self.lock_record();
        self.holder.hold_run(task_id);
    }

    /// The loop runs code of the wake-up of the workflow run
    /// `workflow_run_id` now: its durable body, an inline step or a database
    /// step that runs inside the wake-up, or work that one of them started.
    /// A block then names the wake-up, while it is in flight on a seat.
    pub fn hold_wake_up(&self, workflow_run_id: Uuid) {
        let _one_writer = self.lock_record();
        self.holder.hold_wake_up(workflow_run_id);
    }

    /// The loop runs code of no run and of no wake-up now.
    pub fn release(&self) {
        let _one_writer = self.lock_record();
        self.holder.release();
    }

    /// The memory of the holder mark, for a host whose own code writes it: a
    /// mark then costs no call. Such a host is the one writer of the mark, so
    /// it does not call [`Self::hold`], [`Self::hold_wake_up`] or
    /// [`Self::release`].
    pub const fn holder_cell(&self) -> &HolderCell {
        &self.holder
    }

    /// The host starts the end path of a returned result: until the matching
    /// [`Self::leave_end_path`], its time is not charged to the block, except
    /// the time of the user-code spans inside it.
    pub fn enter_end_path(&self) -> Result<(), LoopSpanDefect> {
        self.enter(SpanMode::Excluded)
    }

    /// The end path that [`Self::enter_end_path`] started ends. Refused when
    /// the innermost open span is not an end-path span.
    pub fn leave_end_path(&self) -> Result<(), LoopSpanDefect> {
        self.leave(SpanMode::Excluded)
    }

    /// The host runs a user callback (task code). Its time is charged, also
    /// inside an end path, until the matching [`Self::leave_user_code`].
    pub fn enter_user_code(&self) -> Result<(), LoopSpanDefect> {
        self.enter(SpanMode::Measured)
    }

    /// The user callback that [`Self::enter_user_code`] started ends.
    /// Refused when the innermost open span is not a user-code span.
    pub fn leave_user_code(&self) -> Result<(), LoopSpanDefect> {
        self.leave(SpanMode::Measured)
    }

    fn enter(&self, mode: SpanMode) -> Result<(), LoopSpanDefect> {
        let mut record = self.lock_record();
        let now_ms = self.clock.now_ms();
        record.spans.enter(mode, now_ms)
    }

    fn leave(&self, mode: SpanMode) -> Result<(), LoopSpanDefect> {
        let mut record = self.lock_record();
        let now_ms = self.clock.now_ms();
        record.spans.leave(mode, now_ms)
    }

    /// Milliseconds from the loop's epoch to now. Pure read of the clock.
    fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    /// One read of the loop by the watch. Its last turn, the time of the read
    /// and the excluded time are read under one lock: a turn or a span call
    /// comes before the read or after it, never inside it. The holder mark is
    /// read around them: it was the same before them and after them, or it is
    /// [`LoopHolder::Changed`]. So a holder is never counted for a block that
    /// began after its code ended. Pure read.
    fn read(&self) -> LoopRead {
        let (holder, (last_turn_ms, now_ms, excluded)) = self.holder.read_around(|| {
            let record = self.lock_record();
            let now_ms = self.clock.now_ms();
            (
                record.last_turn_ms,
                now_ms,
                record.spans.excluded_at(now_ms),
            )
        });
        let (excluded_ms, excluded_span) = excluded;
        LoopRead {
            last_turn_ms,
            now_ms,
            excluded_ms,
            excluded_span,
            holder,
        }
    }
}

/// Whether an end-path span is the innermost open span of a read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExcludedSpan {
    Open,
    NotOpen,
}

/// One read of a host loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LoopRead {
    last_turn_ms: u64,
    now_ms: u64,
    /// Milliseconds of end-path time since the last turn, up to `now_ms`.
    excluded_ms: u64,
    excluded_span: ExcludedSpan,
    holder: LoopHolder,
}

impl LoopRead {
    /// Milliseconds since `turn_ms` that the block charges: the time since
    /// the turn without the end-path time. Pure.
    fn charged_ms(&self, turn_ms: u64) -> u64 {
        self.now_ms
            .saturating_sub(turn_ms)
            .saturating_sub(self.excluded_ms)
    }
}

/// What the samples of the current block saw.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockSamples {
    NoSample,
    /// Every sample saw the run of this task.
    OneRun(Uuid),
    /// Every sample saw the wake-up of this workflow run.
    OneWakeUp(Uuid),
    /// Two samples saw different holders, or one saw none, or the mark
    /// changed during one.
    NotOneHolder,
}

/// `samples` with one more sample, `holder`. Pure.
fn with_sample(samples: BlockSamples, holder: LoopHolder) -> BlockSamples {
    let alone = match holder {
        LoopHolder::NoRun | LoopHolder::Changed => BlockSamples::NotOneHolder,
        LoopHolder::Run(task_id) => BlockSamples::OneRun(task_id),
        LoopHolder::WakeUp(workflow_run_id) => BlockSamples::OneWakeUp(workflow_run_id),
    };
    match samples {
        BlockSamples::NoSample => alone,
        BlockSamples::OneRun(_) | BlockSamples::OneWakeUp(_) | BlockSamples::NotOneHolder => {
            match samples == alone {
                true => samples,
                false => BlockSamples::NotOneHolder,
            }
        }
    }
}

/// The run or the wake-up that held a blocked host loop, as its samples name
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostCulprit {
    /// Every sample saw the run of this task.
    Run(Uuid),
    /// Every sample saw the wake-up of this workflow run.
    WakeUp(Uuid),
    Unknown,
}

fn culprit_of(samples: BlockSamples) -> HostCulprit {
    match samples {
        BlockSamples::OneRun(task_id) => HostCulprit::Run(task_id),
        BlockSamples::OneWakeUp(workflow_run_id) => HostCulprit::WakeUp(workflow_run_id),
        BlockSamples::NoSample | BlockSamples::NotOneHolder => HostCulprit::Unknown,
    }
}

/// What one pass of the watch found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostPass {
    NoReport,
    /// The loop has not turned for `LOOP_BLOCK_LIMIT`, not counting its
    /// end-path time: the one report. `blocked_ms` is the time charged.
    Blocked {
        blocked_ms: u64,
        culprit: HostCulprit,
    },
}

/// Whether the watch sent its report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Report {
    NotSent,
    /// The parent kills the child at the report; the watch reports no more.
    Sent,
}

/// How long a loop has not turned, against the two bounds of the watch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockStage {
    /// Shorter than [`CULPRIT_SAMPLE_AFTER`]: the loop turns.
    Turning,
    /// From [`CULPRIT_SAMPLE_AFTER`] to the block limit: a sample counts.
    Sampling,
    PastLimit,
}

fn stage_of(blocked_ms: u64) -> BlockStage {
    let sample_after = u64::try_from(CULPRIT_SAMPLE_AFTER.as_millis()).unwrap_or(u64::MAX);
    let limit = u64::try_from(LOOP_BLOCK_LIMIT.as_millis()).unwrap_or(u64::MAX);
    match (blocked_ms >= limit, blocked_ms >= sample_after) {
        (true, _) => BlockStage::PastLimit,
        (false, true) => BlockStage::Sampling,
        (false, false) => BlockStage::Turning,
    }
}

/// The passes of the watch thread of a child, on one clock in milliseconds.
/// Pure: the thread gives the time of each pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatchPasses {
    last_ms: u64,
    /// No block counts from before this time: the start of the watch, or the
    /// last pass that found that this process had stood still.
    count_from_ms: u64,
}

impl WatchPasses {
    /// The passes of a watch that starts at `now_ms`.
    pub(super) const fn starting_at(now_ms: u64) -> Self {
        Self {
            last_ms: now_ms,
            count_from_ms: now_ms,
        }
    }

    /// Notes a pass at `now_ms`, and gives the time from which a block counts
    /// at this pass. The thread only sleeps between two passes, so a pass that
    /// comes [`STOOD_STILL_AFTER`] or more after the pass before it means that
    /// this process stood still: a block counts from this pass.
    pub(super) fn count_from(&mut self, now_ms: u64) -> u64 {
        let since_last_ms = now_ms.saturating_sub(self.last_ms);
        let stood_still_after_ms = u64::try_from(STOOD_STILL_AFTER.as_millis()).unwrap_or(u64::MAX);
        self.last_ms = now_ms;
        if since_last_ms >= stood_still_after_ms {
            self.count_from_ms = now_ms;
        }
        self.count_from_ms
    }
}

/// From when a block counts, when no later turn starts a new one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CountFrom {
    at_ms: u64,
    /// The last turn before `at_ms`, and the end-path time that was spent
    /// since that turn and before `at_ms`.
    turn_ms: u64,
    excluded_ms: u64,
}

impl CountFrom {
    /// Milliseconds that the block of `read` charges, counted from this time
    /// or from a later turn. Pure.
    fn charged_ms(&self, read: &LoopRead) -> u64 {
        let excluded_before_ms = match read.last_turn_ms == self.turn_ms {
            true => self.excluded_ms,
            false => 0,
        };
        let counted = LoopRead {
            excluded_ms: read.excluded_ms.saturating_sub(excluded_before_ms),
            ..*read
        };
        counted.charged_ms(self.turn_of(read))
    }

    /// The turn that the block of `read` follows: its last turn, or this time
    /// when it is later. Pure.
    fn turn_of(&self, read: &LoopRead) -> u64 {
        read.last_turn_ms.max(self.at_ms)
    }
}

/// The state of the watch of one host loop between its passes. Pure: each
/// pass takes one read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoopWatchState {
    /// The start of the watch: a turn before it counts as a turn then, so a
    /// loop that the boot held (a start hook) is not blocked at once. Later,
    /// the last pass after this process stood still.
    count_from: CountFrom,
    /// The turn that the current block follows.
    block_after_ms: u64,
    samples: BlockSamples,
    report: Report,
}

impl LoopWatchState {
    fn new(started_ms: u64) -> Self {
        Self {
            count_from: CountFrom {
                at_ms: started_ms,
                turn_ms: started_ms,
                excluded_ms: 0,
            },
            block_after_ms: started_ms,
            samples: BlockSamples::NoSample,
            report: Report::NotSent,
        }
    }

    /// Counts a block from `at_ms` at the earliest, when that is later than
    /// before; `read` is the read of the pass at that time.
    fn count_block_from(&mut self, at_ms: u64, read: &LoopRead) {
        if at_ms > self.count_from.at_ms {
            self.count_from = CountFrom {
                at_ms,
                turn_ms: read.last_turn_ms,
                excluded_ms: read.excluded_ms,
            };
        }
    }

    /// One pass with `read`. A turn since the last sample starts a new block.
    /// A pass takes a sample once the block has lasted [`CULPRIT_SAMPLE_AFTER`],
    /// unless an end-path span is open: then the holder mark is library work
    /// and the pass takes no sample. The time charged does not grow in an open
    /// end-path span, so a block that task code already took past the limit
    /// before the span opened is reported there, with the samples it had. Past
    /// the limit, the report names the culprit of the block's samples.
    fn pass(&mut self, read: LoopRead) -> HostPass {
        match self.report {
            Report::Sent => return HostPass::NoReport,
            Report::NotSent => {}
        }
        let turn = self.count_from.turn_of(&read);
        let blocked_ms = self.count_from.charged_ms(&read);
        let stage = stage_of(blocked_ms);
        match stage {
            BlockStage::Turning => return HostPass::NoReport,
            BlockStage::Sampling | BlockStage::PastLimit => {}
        }
        if turn != self.block_after_ms {
            self.block_after_ms = turn;
            self.samples = BlockSamples::NoSample;
        }
        match read.excluded_span {
            ExcludedSpan::Open => {}
            ExcludedSpan::NotOpen => self.samples = with_sample(self.samples, read.holder),
        }
        match stage {
            BlockStage::Turning | BlockStage::Sampling => HostPass::NoReport,
            BlockStage::PastLimit => {
                self.report = Report::Sent;
                HostPass::Blocked {
                    blocked_ms,
                    culprit: culprit_of(self.samples),
                }
            }
        }
    }
}

/// Whether the watch thread of a child reads a host loop.
pub enum HostLoopWatched {
    NotWatched,
    Watched(Arc<HostLoop>),
}

impl HostLoopWatched {
    /// The watch of the loop, started now.
    pub fn start(self) -> HostWatch {
        match self {
            Self::NotWatched => HostWatch::NotWatched,
            Self::Watched(host) => {
                let started_ms = host.now_ms();
                HostWatch::Watching {
                    host,
                    passes: WatchPasses::starting_at(started_ms),
                    state: LoopWatchState::new(started_ms),
                }
            }
        }
    }
}

/// The watch of a host loop on the watch thread.
pub enum HostWatch {
    NotWatched,
    Watching {
        host: Arc<HostLoop>,
        passes: WatchPasses,
        state: LoopWatchState,
    },
}

impl HostWatch {
    /// Read the loop once and give what this pass found.
    pub fn pass(&mut self) -> HostPass {
        match self {
            Self::NotWatched => HostPass::NoReport,
            Self::Watching {
                host,
                passes,
                state,
            } => {
                let read = host.read();
                state.count_block_from(passes.count_from(read.now_ms), &read);
                state.pass(read)
            }
        }
    }

    /// Where the watched loop stands now ([`HostLoop::place`]).
    pub fn place(&self) -> Option<String> {
        match self {
            Self::NotWatched => None,
            Self::Watching { host, .. } => host.place(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    /// A program whose answer takes `answer_after`.
    struct Program {
        answer_after: Duration,
        threads: Mutex<Vec<usize>>,
    }

    impl Program {
        fn answering_after(answer_after: Duration) -> Arc<Self> {
            Arc::new(Self {
                answer_after,
                threads: Mutex::new(Vec::new()),
            })
        }
    }

    impl HostLoopProgram for Program {
        fn set_executor_threads(&self, threads: NonZeroUsize) {
            self.threads
                .lock()
                .expect("no panic holds the lock")
                .push(threads.get());
        }

        fn place(&self) -> Option<String> {
            std::thread::sleep(self.answer_after);
            Some("app/tasks.py:12 in fetch".to_owned())
        }
    }

    #[test]
    fn the_place_of_a_loop_is_what_its_program_says_in_time() {
        let quick = HostLoop::of_program(Program::answering_after(Duration::ZERO));
        assert_eq!(quick.place().as_deref(), Some("app/tasks.py:12 in fetch"));
        assert_eq!(HostLoop::new().place(), None);
    }

    /// A loop can block with the lock of the host runtime held: the report
    /// does not wait for the answer.
    #[test]
    fn a_program_that_does_not_answer_in_time_gives_no_place() {
        let stuck = HostLoop::of_program(Program::answering_after(4 * LOOP_PLACE_WAIT));
        let asked = Instant::now();
        assert_eq!(stuck.place(), None);
        assert!(
            asked.elapsed() < 3 * LOOP_PLACE_WAIT,
            "{:?}",
            asked.elapsed()
        );
    }

    #[test]
    fn the_program_of_a_loop_gets_the_size_of_its_executor() {
        let program = Program::answering_after(Duration::ZERO);
        let host = HostLoop::of_program(Arc::clone(&program) as Arc<dyn HostLoopProgram>);
        host.set_executor_threads(NonZeroUsize::new(3).expect("3 is not zero"));
        assert_eq!(
            *program.threads.lock().expect("no panic holds the lock"),
            [3]
        );
    }

    /// The time between two passes of the child's watch thread.
    const PASS_MS: u64 = 250;
    const LIMIT_MS: u64 = 5_000;

    fn run(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }

    fn read(last_turn_ms: u64, now_ms: u64, holder: LoopHolder) -> LoopRead {
        LoopRead {
            last_turn_ms,
            now_ms,
            excluded_ms: 0,
            excluded_span: ExcludedSpan::NotOpen,
            holder,
        }
    }

    /// The passes of a watch that started at 0 over a loop that last turned
    /// at `last_turn_ms`, every [`PASS_MS`] up to `until_ms`, with the
    /// holder that `holder_at` gives for each pass time. The reports, with
    /// the time of each.
    fn passes(
        last_turn_ms: u64,
        until_ms: u64,
        holder_at: impl Fn(u64) -> LoopHolder,
    ) -> Vec<(u64, HostPass)> {
        let mut state = LoopWatchState::new(0);
        (1..=until_ms / PASS_MS)
            .map(|pass| pass * PASS_MS)
            .map(|now_ms| {
                let found = state.pass(read(last_turn_ms, now_ms, holder_at(now_ms)));
                (now_ms, found)
            })
            .filter(|(_, found)| *found != HostPass::NoReport)
            .collect()
    }

    /// A loop that turns every 100 ms gives no report: a thread turns a
    /// real loop while the watch reads it at its own pace.
    #[test]
    fn a_loop_that_turns_every_tick_gives_no_report() {
        let host = Arc::new(HostLoop::new());
        let turning = Arc::clone(&host);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_turning = Arc::clone(&stop);
        let timer = std::thread::spawn(move || {
            while !stop_turning.load(Ordering::Acquire) {
                std::thread::sleep(HOST_LOOP_TURN_TICK);
                turning.turned().expect("no span is open");
            }
        });
        let mut watch = HostLoopWatched::Watched(Arc::clone(&host)).start();
        let reports: Vec<HostPass> = (0..8)
            .map(|_| {
                std::thread::sleep(Duration::from_millis(PASS_MS));
                watch.pass()
            })
            .filter(|found| *found != HostPass::NoReport)
            .collect();
        stop.store(true, Ordering::Release);
        timer.join().expect("the timer thread ends");
        assert!(reports.is_empty(), "{reports:?}");
    }

    /// No turn for 5 s with one held run in every sample: one report, at
    /// the limit, that names the run.
    #[test]
    fn a_block_held_by_one_run_names_it() {
        let reports = passes(0, LIMIT_MS, |_| LoopHolder::Run(run(1)));
        assert_eq!(
            reports,
            vec![(
                LIMIT_MS,
                HostPass::Blocked {
                    blocked_ms: LIMIT_MS,
                    culprit: HostCulprit::Run(run(1)),
                }
            )]
        );
    }

    /// Samples that saw two different runs give an unknown culprit.
    #[test]
    fn a_block_seen_with_two_runs_has_no_named_culprit() {
        let reports = passes(0, LIMIT_MS, |now_ms| match now_ms < 2_500 {
            true => LoopHolder::Run(run(1)),
            false => LoopHolder::Run(run(2)),
        });
        assert_eq!(
            reports,
            vec![(
                LIMIT_MS,
                HostPass::Blocked {
                    blocked_ms: LIMIT_MS,
                    culprit: HostCulprit::Unknown,
                }
            )]
        );
    }

    /// No turn for 5 s with one held wake-up in every sample: the report names
    /// the wake-up. A run and a wake-up in one block, also with the same id,
    /// give an unknown culprit.
    #[test]
    fn a_block_held_by_one_wake_up_names_it() {
        let held_by_wake_up = passes(0, LIMIT_MS, |_| LoopHolder::WakeUp(run(1)));
        let held_by_both = passes(0, LIMIT_MS, |now_ms| match now_ms < 2_500 {
            true => LoopHolder::WakeUp(run(1)),
            false => LoopHolder::Run(run(1)),
        });
        for (reports, culprit) in [
            (held_by_wake_up, HostCulprit::WakeUp(run(1))),
            (held_by_both, HostCulprit::Unknown),
        ] {
            assert_eq!(
                reports,
                vec![(
                    LIMIT_MS,
                    HostPass::Blocked {
                        blocked_ms: LIMIT_MS,
                        culprit,
                    }
                )]
            );
        }
    }

    /// Samples with no held run (code that belongs to no run, such as the
    /// main thread of a shared thread child) give an unknown culprit.
    #[test]
    fn a_block_with_no_held_run_has_no_named_culprit() {
        let reports = passes(0, LIMIT_MS, |_| LoopHolder::NoRun);
        assert_eq!(
            reports,
            vec![(
                LIMIT_MS,
                HostPass::Blocked {
                    blocked_ms: LIMIT_MS,
                    culprit: HostCulprit::Unknown,
                }
            )]
        );
    }

    /// A sample before two ticks without a turn does not count: a run that
    /// the loop held only in the first 200 ms of the block is not seen.
    #[test]
    fn a_read_before_two_ticks_is_not_a_sample() {
        let mut state = LoopWatchState::new(0);
        assert_eq!(
            state.pass(read(0, 150, LoopHolder::Run(run(9)))),
            HostPass::NoReport
        );
        let reports: Vec<HostPass> = (1..=20)
            .map(|pass| state.pass(read(0, pass * PASS_MS, LoopHolder::Run(run(1)))))
            .filter(|found| *found != HostPass::NoReport)
            .collect();
        assert_eq!(
            reports,
            vec![HostPass::Blocked {
                blocked_ms: LIMIT_MS,
                culprit: HostCulprit::Run(run(1)),
            }]
        );
    }

    /// A block of 20 s gives one report.
    #[test]
    fn a_block_of_twenty_seconds_gives_one_report() {
        let reports = passes(0, 20_000, |_| LoopHolder::Run(run(1)));
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].0, LIMIT_MS);
    }

    /// A turn starts a new block: the samples of the block before it do not
    /// count against the run that holds the next block.
    #[test]
    fn a_turn_starts_a_new_block_with_new_samples() {
        let mut state = LoopWatchState::new(0);
        for now_ms in [250, 500, 750] {
            assert_eq!(
                state.pass(read(0, now_ms, LoopHolder::Run(run(1)))),
                HostPass::NoReport
            );
        }
        let reports: Vec<HostPass> = (4..=24)
            .map(|pass| state.pass(read(800, pass * PASS_MS, LoopHolder::Run(run(2)))))
            .filter(|found| *found != HostPass::NoReport)
            .collect();
        assert_eq!(
            reports,
            vec![HostPass::Blocked {
                blocked_ms: 5_200,
                culprit: HostCulprit::Run(run(2)),
            }]
        );
    }

    /// A loop that the boot held before the watch started is not blocked at
    /// the start: the start of the watch counts as a turn.
    #[test]
    fn a_turn_before_the_watch_started_counts_as_the_start() {
        let mut state = LoopWatchState::new(30_000);
        assert_eq!(
            state.pass(read(0, 30_250, LoopHolder::NoRun)),
            HostPass::NoReport
        );
        assert_eq!(state.report, Report::NotSent);
    }

    /// A sample that holds no run among samples that hold one: the block has
    /// no named culprit.
    #[test]
    fn a_sample_with_no_run_among_samples_with_a_run_names_no_culprit() {
        let reports = passes(0, LIMIT_MS, |now_ms| match now_ms == 2_500 {
            true => LoopHolder::NoRun,
            false => LoopHolder::Run(run(1)),
        });
        assert_eq!(
            reports,
            vec![(
                LIMIT_MS,
                HostPass::Blocked {
                    blocked_ms: LIMIT_MS,
                    culprit: HostCulprit::Unknown,
                }
            )]
        );
    }

    /// A block past the limit in an end-path span that was open at every
    /// pass took no sample: the report names no culprit.
    #[test]
    fn a_block_that_took_no_sample_names_no_culprit() {
        let mut state = LoopWatchState::new(0);
        let in_span = LoopRead {
            excluded_span: ExcludedSpan::Open,
            ..read(0, LIMIT_MS, LoopHolder::Run(run(1)))
        };
        assert_eq!(
            state.pass(in_span),
            HostPass::Blocked {
                blocked_ms: LIMIT_MS,
                culprit: HostCulprit::Unknown,
            }
        );
    }

    /// A turn clears the samples: task code past the limit after a turn, seen
    /// by no sample because a span is open, does not name the run that the
    /// samples before the turn saw.
    #[test]
    fn a_block_in_an_open_span_does_not_name_the_run_of_an_earlier_turn() {
        let mut state = LoopWatchState::new(0);
        for now_ms in [250, 500, 750] {
            assert_eq!(
                state.pass(read(0, now_ms, LoopHolder::Run(run(1)))),
                HostPass::NoReport
            );
        }
        let turn_ms = 800;
        let in_span = LoopRead {
            excluded_span: ExcludedSpan::Open,
            ..read(turn_ms, turn_ms + LIMIT_MS, LoopHolder::Run(run(2)))
        };
        assert_eq!(
            state.pass(in_span),
            HostPass::Blocked {
                blocked_ms: LIMIT_MS,
                culprit: HostCulprit::Unknown,
            }
        );
    }

    /// A turn starts the charged time again: just under the limit before a
    /// turn and just under it after are not a block.
    #[test]
    fn a_turn_starts_the_count_again() {
        let just_under = LIMIT_MS - PASS_MS;
        let mut state = LoopWatchState::new(0);
        let mut reports: Vec<HostPass> = Vec::new();
        for pass in 1..=just_under / PASS_MS {
            reports.push(state.pass(read(0, pass * PASS_MS, LoopHolder::Run(run(1)))));
        }
        for pass in 1..=just_under / PASS_MS {
            reports.push(state.pass(read(
                just_under,
                just_under + pass * PASS_MS,
                LoopHolder::Run(run(1)),
            )));
        }
        let found: Vec<HostPass> = reports
            .into_iter()
            .filter(|found| *found != HostPass::NoReport)
            .collect();
        assert!(found.is_empty(), "{found:?}");
    }

    /// A loop that is not watched reports nothing.
    #[test]
    fn a_loop_that_is_not_watched_gives_no_report() {
        let mut watch = HostLoopWatched::NotWatched.start();
        assert_eq!(watch.pass(), HostPass::NoReport);
    }

    /// The holder mark of a real loop: a held run, a held wake-up, then no run.
    #[test]
    fn the_holder_mark_names_the_held_run_or_wake_up_until_its_release() {
        let host = HostLoop::new();
        assert_eq!(host.read().holder, LoopHolder::NoRun);
        host.hold(run(3));
        assert_eq!(host.read().holder, LoopHolder::Run(run(3)));
        host.hold_wake_up(run(4));
        assert_eq!(host.read().holder, LoopHolder::WakeUp(run(4)));
        host.release();
        assert_eq!(host.read().holder, LoopHolder::NoRun);
    }

    /// The code of a host writes its mark with no lock. Here it holds run 2 while
    /// the watch reads the last turn: the first read saw run 1 before and run 2
    /// after, so it names nobody. Then the mark stays, and the next read names it.
    #[test]
    fn a_mark_that_changes_beside_the_read_of_the_last_turn_names_nobody() {
        let marked: Arc<std::sync::OnceLock<Arc<HostLoop>>> = Arc::default();
        let of_the_clock = Arc::clone(&marked);
        let host = Arc::new(HostLoop::with_clock(LoopClock::Probed {
            now_ms: Arc::default(),
            at_read: Arc::new(move || {
                if let Some(host) = of_the_clock.get() {
                    host.holder_cell().hold_run(run(2));
                }
            }),
        }));
        host.hold(run(1));
        assert_eq!(host.read().holder, LoopHolder::Run(run(1)));
        assert!(marked.set(Arc::clone(&host)).is_ok());
        assert_eq!(host.read().holder, LoopHolder::Changed);
        assert_eq!(host.read().holder, LoopHolder::Run(run(2)));
    }

    /// A host loop on a clock that the test sets, and that clock.
    fn manual_loop() -> (HostLoop, Arc<AtomicU64>) {
        let now_ms = Arc::new(AtomicU64::new(0));
        let host = HostLoop::with_clock(LoopClock::Manual(Arc::clone(&now_ms)));
        (host, now_ms)
    }

    fn advance(now_ms: &AtomicU64, by_ms: u64) {
        now_ms.fetch_add(by_ms, Ordering::AcqRel);
    }

    /// One pass of `state` over the loop `host`.
    fn pass_over(state: &mut LoopWatchState, host: &HostLoop) -> HostPass {
        state.pass(host.read())
    }

    fn blocked(blocked_ms: u64, task: u128) -> HostPass {
        HostPass::Blocked {
            blocked_ms,
            culprit: HostCulprit::Run(run(task)),
        }
    }

    /// An end-path span of 6 s, with a pass every 250 ms inside it and one
    /// after it: no report.
    #[test]
    fn an_end_path_span_longer_than_the_limit_gives_no_report() {
        let (host, now_ms) = manual_loop();
        let mut state = LoopWatchState::new(0);
        host.hold(run(1));
        host.enter_end_path().expect("enter");
        for _ in 0..24 {
            advance(&now_ms, PASS_MS);
            assert_eq!(pass_over(&mut state, &host), HostPass::NoReport);
        }
        host.leave_end_path().expect("leave");
        assert_eq!(pass_over(&mut state, &host), HostPass::NoReport);
        assert_eq!(host.read().charged_ms(0), 0);
    }

    /// A pass inside an open end-path span takes no sample, even when the
    /// time charged so far is past the sample bound: the holder of that
    /// moment does not count toward the culprit of the block.
    #[test]
    fn a_pass_during_an_open_end_path_span_takes_no_sample() {
        let (host, now_ms) = manual_loop();
        let mut state = LoopWatchState::new(0);
        host.hold(run(1));
        advance(&now_ms, 300);
        host.enter_end_path().expect("enter");
        advance(&now_ms, 100);
        assert_eq!(host.read().charged_ms(0), 300);
        assert_eq!(pass_over(&mut state, &host), HostPass::NoReport);
        assert_eq!(state.samples, BlockSamples::NoSample);
    }

    /// 3 s of task code and 4 s of end path in one turn: 3 s are charged.
    #[test]
    fn task_code_and_end_path_time_in_one_turn_are_charged_apart() {
        let (host, now_ms) = manual_loop();
        let mut state = LoopWatchState::new(0);
        host.hold(run(1));
        advance(&now_ms, 3_000);
        host.enter_end_path().expect("enter");
        advance(&now_ms, 4_000);
        host.leave_end_path().expect("leave");
        assert_eq!(host.read().charged_ms(0), 3_000);
        assert_eq!(pass_over(&mut state, &host), HostPass::NoReport);
    }

    /// 5.1 s of task code and 0.5 s of end path: a report that names the run
    /// and charges 5,100 ms.
    #[test]
    fn task_code_past_the_limit_is_reported_with_its_charged_time() {
        let (host, now_ms) = manual_loop();
        let mut state = LoopWatchState::new(0);
        host.hold(run(1));
        advance(&now_ms, 5_100);
        host.enter_end_path().expect("enter");
        advance(&now_ms, 500);
        host.leave_end_path().expect("leave");
        assert_eq!(pass_over(&mut state, &host), blocked(5_100, 1));
    }

    /// Eight ends in one turn, each 0.1 s of task code and 0.8 s of end
    /// path: 0.8 s charged, no report.
    #[test]
    fn eight_ends_in_one_turn_give_no_report() {
        let (host, now_ms) = manual_loop();
        let mut state = LoopWatchState::new(0);
        host.hold(run(1));
        for _ in 0..8 {
            advance(&now_ms, 100);
            host.enter_end_path().expect("enter");
            advance(&now_ms, 800);
            host.leave_end_path().expect("leave");
            assert_eq!(pass_over(&mut state, &host), HostPass::NoReport);
        }
        assert_eq!(host.read().charged_ms(0), 800);
    }

    /// The rounds of a split probe, and the longest wait of the loop thread
    /// for the reader in one step (the reader waits for the lock when the step
    /// holds it, so a step that holds the lock always uses this wait).
    const SPLIT_ROUNDS: usize = 4;
    const SPLIT_WAIT: Duration = Duration::from_millis(200);
    const SPLIT_LIMIT: Duration = Duration::from_secs(10);

    /// The signals between the loop thread of a split probe and its reader.
    #[derive(Default)]
    struct SplitSignals {
        /// The loop thread is inside the step under probe.
        round_open: AtomicBool,
        /// The reader is released for this round.
        go: AtomicBool,
        /// The release was sent once in this round.
        go_sent: AtomicBool,
        /// The reader finished its read of this round.
        done: AtomicBool,
        stop: AtomicBool,
        /// The reads of the clock that the loop thread made inside a round.
        probe_reads: AtomicU64,
    }

    /// A host loop whose clock, read inside every step under the lock,
    /// releases a reader thread and waits for its read. If the step holds the
    /// lock, the reader waits for it, and the loop thread gives up after
    /// [`SPLIT_WAIT`]. If the step let go of the lock (a step in two lock
    /// sections), the reader reads in the gap and the loop thread sees it
    /// finish. Either way the read lands in or after the step, never by luck
    /// of the scheduler: the release is sent from the point under test.
    struct SplitProbe {
        host: Arc<HostLoop>,
        now_ms: Arc<AtomicU64>,
        signals: Arc<SplitSignals>,
        charged_ms: Arc<Mutex<Vec<u64>>>,
        reader: std::thread::JoinHandle<()>,
    }

    impl SplitProbe {
        fn start() -> Self {
            let now_ms = Arc::new(AtomicU64::new(0));
            let signals = Arc::new(SplitSignals::default());
            let loop_thread = std::thread::current().id();
            let at_read = {
                let signals = Arc::clone(&signals);
                Arc::new(move || {
                    let on_loop_thread = std::thread::current().id() == loop_thread;
                    if !on_loop_thread || !signals.round_open.load(Ordering::Acquire) {
                        return;
                    }
                    signals.probe_reads.fetch_add(1, Ordering::AcqRel);
                    if !signals.go_sent.swap(true, Ordering::AcqRel) {
                        signals.go.store(true, Ordering::Release);
                    }
                    let give_up = Instant::now() + SPLIT_WAIT;
                    while !signals.done.load(Ordering::Acquire) && Instant::now() < give_up {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                })
            };
            let host = Arc::new(HostLoop::with_clock(LoopClock::Probed {
                now_ms: Arc::clone(&now_ms),
                at_read,
            }));
            let charged_ms = Arc::new(Mutex::new(Vec::new()));
            let reader = {
                let (host, signals, charged_ms) = (
                    Arc::clone(&host),
                    Arc::clone(&signals),
                    Arc::clone(&charged_ms),
                );
                std::thread::spawn(move || {
                    while !signals.stop.load(Ordering::Acquire) {
                        if !signals.go.swap(false, Ordering::AcqRel) {
                            std::thread::sleep(Duration::from_millis(1));
                            continue;
                        }
                        let read = host.read();
                        charged_ms
                            .lock()
                            .expect("the result list is not poisoned")
                            .push(read.charged_ms(read.last_turn_ms));
                        signals.done.store(true, Ordering::Release);
                    }
                })
            };
            Self {
                host,
                now_ms,
                signals,
                charged_ms,
                reader,
            }
        }

        /// Run `step` as one round: the reader is released at the clock read
        /// of the step, and the round ends when its read is done.
        fn round(&self, step: impl FnOnce(&HostLoop)) {
            self.signals.done.store(false, Ordering::Release);
            self.signals.go_sent.store(false, Ordering::Release);
            self.signals.round_open.store(true, Ordering::Release);
            step(&self.host);
            self.signals.round_open.store(false, Ordering::Release);
            let give_up = Instant::now() + SPLIT_LIMIT;
            while !self.signals.done.load(Ordering::Acquire) {
                assert!(Instant::now() < give_up, "the reader did not read");
                std::thread::sleep(Duration::from_millis(1));
            }
        }

        /// Stop the reader. The charged time of each read, and the number of
        /// clock reads that the loop thread made inside the rounds.
        fn finish(self) -> (Vec<u64>, u64) {
            self.signals.stop.store(true, Ordering::Release);
            self.reader.join().expect("the reader thread ends");
            let charged = self
                .charged_ms
                .lock()
                .expect("the result list is not poisoned")
                .clone();
            (charged, self.signals.probe_reads.load(Ordering::Acquire))
        }
    }

    /// A read lands inside the close of an end-path span of 6 s (the clock
    /// moves only inside the span), at the clock read of the close, in every
    /// round. The record is one value under one lock: the read is after the
    /// close and charges 0. A close in two lock sections (the pop, then the
    /// add of the segment) shows a charge of 6 s to the read in the gap.
    #[test]
    fn a_read_during_the_close_of_a_span_never_sees_half_a_close() {
        let probe = SplitProbe::start();
        for _ in 0..SPLIT_ROUNDS {
            probe.host.enter_end_path().expect("enter");
            advance(&probe.now_ms, 6_000);
            probe.round(|host| host.leave_end_path().expect("leave"));
        }
        let (charged_ms, probe_reads) = probe.finish();
        assert_eq!(charged_ms, vec![0; SPLIT_ROUNDS]);
        assert!(probe_reads >= SPLIT_ROUNDS as u64, "{probe_reads}");
    }

    /// A read lands inside a turn, after a span of 6 s, at the clock read of
    /// the turn, in every round. The last turn and the excluded time change
    /// together: the read charges 0. A turn that restarts the excluded time
    /// and stores the turn in two lock sections shows 6 s to the read in the
    /// gap.
    #[test]
    fn a_read_during_a_turn_sees_the_turn_and_its_restart_together() {
        let probe = SplitProbe::start();
        for _ in 0..SPLIT_ROUNDS {
            probe.host.enter_end_path().expect("enter");
            advance(&probe.now_ms, 6_000);
            probe.host.leave_end_path().expect("leave");
            probe.round(|host| host.turned().expect("no span is open"));
        }
        let (charged_ms, probe_reads) = probe.finish();
        assert_eq!(charged_ms, vec![0; SPLIT_ROUNDS]);
        assert!(probe_reads >= SPLIT_ROUNDS as u64, "{probe_reads}");
    }

    /// Task code of 4,999 ms, then an end-path span of 1 s: a pass in the
    /// span gives no report. The time charged is below the limit.
    #[test]
    fn a_pass_in_an_open_span_before_the_limit_gives_no_report() {
        let (host, now_ms) = manual_loop();
        let mut state = LoopWatchState::new(0);
        host.hold(run(1));
        for _ in 0..19 {
            advance(&now_ms, PASS_MS);
            assert_eq!(pass_over(&mut state, &host), HostPass::NoReport);
        }
        advance(&now_ms, 249);
        host.enter_end_path().expect("enter");
        advance(&now_ms, 1_000);
        assert_eq!(host.read().charged_ms(0), 4_999);
        assert_eq!(pass_over(&mut state, &host), HostPass::NoReport);
        assert_eq!(state.report, Report::NotSent);
    }

    /// Task code of exactly 5,000 ms, then an end-path span of 1 s: a pass in
    /// the span reports the block, with the culprit of the samples that task
    /// code gave before the span opened. The pass takes no sample itself.
    #[test]
    fn a_pass_in_an_open_span_at_the_limit_reports_the_block() {
        let (host, now_ms) = manual_loop();
        let mut state = LoopWatchState::new(0);
        host.hold(run(1));
        for _ in 0..19 {
            advance(&now_ms, PASS_MS);
            assert_eq!(pass_over(&mut state, &host), HostPass::NoReport);
        }
        advance(&now_ms, PASS_MS);
        host.enter_end_path().expect("enter");
        advance(&now_ms, 1_000);
        assert_eq!(host.read().charged_ms(0), 5_000);
        assert_eq!(pass_over(&mut state, &host), blocked(5_000, 1));
    }

    /// A turn while a span is open is a defect of the host, and the loop is
    /// unchanged.
    #[test]
    fn a_turn_with_an_open_span_is_a_defect() {
        let (host, now_ms) = manual_loop();
        host.enter_end_path().expect("enter");
        advance(&now_ms, 100);
        let refused = host.turned().expect_err("a span is open");
        assert_eq!(refused.kind, SpanDefectKind::OpenAtTurn { open: 1 });
        assert_eq!(host.read().last_turn_ms, 0);
    }

    /// A callback inside the end path is charged; the end-path time around
    /// it is not.
    #[test]
    fn a_user_callback_inside_the_end_path_is_charged() {
        let (host, now_ms) = manual_loop();
        let mut state = LoopWatchState::new(0);
        host.hold(run(1));
        host.enter_end_path().expect("enter");
        advance(&now_ms, 4_000);
        host.enter_user_code().expect("callback");
        advance(&now_ms, 5_100);
        host.leave_user_code().expect("callback ends");
        advance(&now_ms, 4_000);
        host.leave_end_path().expect("leave");
        assert_eq!(pass_over(&mut state, &host), blocked(5_100, 1));
    }

    /// A callback that calls the codec: the codec brackets its own callbacks
    /// and does not open another end path, so the time stays charged at
    /// every depth, and the end-path time after it is excluded again.
    #[test]
    fn a_callback_that_calls_the_codec_stays_charged() {
        let (host, now_ms) = manual_loop();
        host.enter_end_path().expect("enter");
        host.enter_user_code().expect("outer callback");
        advance(&now_ms, 1_000);
        host.enter_user_code().expect("inner callback");
        advance(&now_ms, 2_000);
        host.leave_user_code().expect("inner callback ends");
        advance(&now_ms, 3_000);
        host.leave_user_code().expect("outer callback ends");
        advance(&now_ms, 4_000);
        host.leave_end_path().expect("leave");
        assert_eq!(host.read().charged_ms(0), 6_000);
    }

    /// A user-code span outside an end path is charged like any code.
    #[test]
    fn a_user_callback_outside_an_end_path_is_charged() {
        let (host, now_ms) = manual_loop();
        let mut state = LoopWatchState::new(0);
        host.hold(run(1));
        host.enter_user_code().expect("callback");
        advance(&now_ms, 5_000);
        host.leave_user_code().expect("callback ends");
        assert_eq!(pass_over(&mut state, &host), blocked(5_000, 1));
    }

    /// A turn restarts the excluded time: end-path time before the turn
    /// does not reduce the charge of the block after it.
    #[test]
    fn a_turn_restarts_the_excluded_time() {
        let (host, now_ms) = manual_loop();
        let mut state = LoopWatchState::new(0);
        host.hold(run(1));
        host.enter_end_path().expect("enter");
        advance(&now_ms, 6_000);
        host.leave_end_path().expect("leave");
        host.turned().expect("no span is open");
        advance(&now_ms, 5_000);
        assert_eq!(pass_over(&mut state, &host), blocked(5_000, 1));
    }

    /// The watch of a loop on a clock that the test sets, at the time 0.
    fn manual_watch() -> (Arc<HostLoop>, Arc<AtomicU64>, HostWatch) {
        let (host, now_ms) = manual_loop();
        let host = Arc::new(host);
        let watch = HostLoopWatched::Watched(Arc::clone(&host)).start();
        (host, now_ms, watch)
    }

    /// The reports of `count` passes, each `every_ms` after the one before it.
    fn reports_of(
        watch: &mut HostWatch,
        now_ms: &AtomicU64,
        every_ms: u64,
        count: usize,
    ) -> Vec<HostPass> {
        (0..count)
            .map(|_| {
                advance(now_ms, every_ms);
                watch.pass()
            })
            .filter(|found| *found != HostPass::NoReport)
            .collect()
    }

    /// The container of the worker is paused for 20 s, and the watch passes
    /// before the loop has turned: the loop did not block in the pause. A loop
    /// that stays blocked is reported one limit after that pass, with the run
    /// that holds it.
    #[test]
    fn a_pause_of_the_process_is_no_block() {
        let (host, now_ms, mut watch) = manual_watch();
        host.hold(run(1));
        advance(&now_ms, PASS_MS);
        assert_eq!(watch.pass(), HostPass::NoReport);

        advance(&now_ms, 20_000);
        assert_eq!(watch.pass(), HostPass::NoReport, "no code ran for 20 s");

        assert_eq!(
            reports_of(&mut watch, &now_ms, PASS_MS, 20),
            vec![blocked(LIMIT_MS, 1)]
        );
    }

    /// The pause comes in an end-path span of the loop. The end-path time
    /// before the pass that starts the block again does not shorten the block
    /// that follows.
    #[test]
    fn a_pause_in_an_end_path_span_does_not_hide_the_block_after_it() {
        let (host, now_ms, mut watch) = manual_watch();
        host.hold(run(1));
        host.enter_end_path().expect("enter");
        advance(&now_ms, 20_000);
        assert_eq!(watch.pass(), HostPass::NoReport);
        host.leave_end_path().expect("leave");

        assert_eq!(
            reports_of(&mut watch, &now_ms, PASS_MS, 20),
            vec![blocked(LIMIT_MS, 1)]
        );
    }

    /// A busy machine wakes the watch thread 1 s late at each pass: a blocked
    /// loop is still reported at the limit.
    #[test]
    fn a_watch_that_wakes_late_at_each_pass_still_reports_a_block() {
        let (host, now_ms, mut watch) = manual_watch();
        host.hold(run(1));

        assert_eq!(
            reports_of(&mut watch, &now_ms, PASS_MS + 1_000, 4),
            vec![blocked(LIMIT_MS, 1)]
        );
    }

    /// A leave with no open span is refused.
    #[test]
    fn a_leave_with_no_open_span_is_a_defect() {
        let (host, _now_ms) = manual_loop();
        let refused = host.leave_end_path().expect_err("no span is open");
        assert_eq!(
            refused.kind,
            SpanDefectKind::LeaveWithoutEnter {
                mode: SpanMode::Excluded
            }
        );
    }

    /// A leave of the other mode is refused, and the spans stay open.
    #[test]
    fn a_leave_of_another_mode_is_a_defect() {
        let (host, _now_ms) = manual_loop();
        host.enter_end_path().expect("enter");
        host.enter_user_code().expect("callback");
        let refused = host
            .leave_end_path()
            .expect_err("the callback is innermost");
        assert_eq!(
            refused.kind,
            SpanDefectKind::LeaveOfOtherMode {
                mode: SpanMode::Excluded,
                open: SpanMode::Measured
            }
        );
        host.leave_user_code().expect("the callback is still open");
        host.leave_end_path().expect("the end path is still open");
    }

    /// The stack is bounded: the span past the bound is refused.
    #[test]
    fn spans_past_the_bound_are_refused() {
        let (host, _now_ms) = manual_loop();
        for _ in 0..MAX_OPEN_SPANS {
            host.enter_user_code().expect("within the bound");
        }
        let refused = host.enter_user_code().expect_err("past the bound");
        assert_eq!(refused.kind, SpanDefectKind::TooDeep);
    }
}
