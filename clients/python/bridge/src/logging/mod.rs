//! The log bridge: core `tracing` events to Python `logging`, or to JSON
//! lines on stderr.
//!
//! - The subscriber checks each event against the level snapshot, reads its
//!   fields, and pushes one record into a bounded channel. A core thread
//!   never waits for the GIL to log.
//! - The record's message is the event's `message` field alone. Every other
//!   field goes on the Python `LogRecord` as an attribute, as the keys of
//!   `extra` do; the forwarder states the rule for a field whose name the
//!   `LogRecord` already uses. An id field holds the text form of the API of
//!   its id ([`field_in_api_form`]).
//! - One forwarder thread hands the records to the output of the process
//!   ([`RecordOutput`], `Telemetry.logs`): Python `logging`, with the core's
//!   time and thread name, or one JSON line per record on stderr. Records
//!   arrive after the event, from the forwarder thread.
//! - When the channel is full, a DEBUG or INFO record is dropped and counted.
//!   A WARNING or ERROR record is never dropped: it waits up to
//!   [`HIGH_RECORD_WAIT`], then goes to stderr with the drop counts. The
//!   forwarder logs one warning with the counts when space returns.
//! - Python `logging` sets the level of every record, with either output:
//!   the forwarder reads `getEffectiveLevel()` of each logger at start, every
//!   [`forwarder::LEVEL_REFRESH_INTERVAL`], and on `refresh_log_levels()`.
//! - Before a process ends, it waits up to a bound until the forwarder has
//!   handled every record in the channel ([`LogBridge::wait_for_drain`]): at
//!   an abort, at the self-stop of a worker, at the end of a worker child and
//!   at the exit of the interpreter ([`drain_before_exit`]).
//!
//! One log bridge serves the process ([`started_log`]). Its subscriber is the
//! default dispatcher of the runtime threads and of every bridged operation.
//! In a worker child that writes JSON lines it is also the process-global
//! default of this extension, so the records of every thread of the child
//! host reach it; the `tracing` statics of this extension serve only the
//! Perennial core, so it takes no other library's subscriber's place.

mod forwarder;
mod levels;
mod names;
mod output;
mod subscriber;

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock};
use std::time::{Duration, SystemTime};

use perennial_core::process_exit::EXIT_DRAIN_BOUND;
use perennial_core::telemetry::logs::write_line;
use perennial_core::telemetry::logs::{FieldForm, IdField};
use pyo3::prelude::*;

pub use forwarder::start_forwarder;
pub use levels::RecordLevel;
pub use names::LoggerName;
pub use output::{json_line, record_output, set_record_output, RecordOutput};

use levels::LevelSnapshot;

/// Records the channel holds. A push into a full channel follows the drop
/// rule of the module.
pub const LOG_CHANNEL_CAPACITY: usize = 8_192;

/// How long a WARNING or ERROR record waits for space in a full channel
/// before it goes to stderr.
pub const HIGH_RECORD_WAIT: Duration = Duration::from_millis(100);

/// The pause between two push attempts of a waiting record.
const HIGH_RECORD_RETRY_PAUSE: Duration = Duration::from_millis(1);

/// Push attempts of a waiting record: [`HIGH_RECORD_WAIT`] in steps of
/// [`HIGH_RECORD_RETRY_PAUSE`].
const HIGH_RECORD_ATTEMPTS: u128 =
    HIGH_RECORD_WAIT.as_millis() / HIGH_RECORD_RETRY_PAUSE.as_millis();

/// The pause between two reads of the channel count while a drain wait runs.
const DRAIN_POLL_PAUSE: Duration = Duration::from_millis(5);

/// Largest text of one record, in bytes: its message and its text field
/// values together. A text that reaches the bound is cut at a character
/// boundary and marked.
pub const MAX_RECORD_TEXT_BYTES: usize = 16 * 1024;

/// Most fields of one record besides its message.
pub const MAX_RECORD_FIELDS: usize = 32;

/// The mark at the end of a cut message.
pub const CUT_MARK: &str = " [message cut]";

/// The mark at the end of a cut text field value.
pub const VALUE_CUT_MARK: &str = " [value cut]";

/// Where in the source an event was written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordSource {
    Known { file: &'static str, line: u32 },
    Unknown,
}

/// The value of one field of a core event, as the event records it.
#[derive(Clone, Debug, PartialEq)]
pub enum FieldValue {
    Bool(bool),
    /// A signed integer (`i64` or `i128` in the event).
    Signed(i128),
    /// An unsigned integer (`u64` or `u128` in the event).
    Unsigned(u128),
    Float(f64),
    /// Any other value: its `Display` text (a `&str`, an error, a `%value`)
    /// or its `Debug` text (a `?value`).
    Text(String),
}

impl fmt::Display for FieldValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bool(value) => write!(formatter, "{value}"),
            Self::Signed(value) => write!(formatter, "{value}"),
            Self::Unsigned(value) => write!(formatter, "{value}"),
            Self::Float(value) => write!(formatter, "{value}"),
            Self::Text(value) => formatter.write_str(value),
        }
    }
}

impl FieldValue {
    /// The value in the form in which the core reads a log field: an integer
    /// in the range of `i64` or `u64` as that integer, any other value as its
    /// text. Pure.
    pub fn form(&self) -> FieldForm {
        match self {
            Self::Signed(value) => match i64::try_from(*value) {
                Ok(number) => FieldForm::Signed(number),
                Err(_) => FieldForm::Text(value.to_string()),
            },
            Self::Unsigned(value) => match u64::try_from(*value) {
                Ok(number) => FieldForm::Unsigned(number),
                Err(_) => FieldForm::Text(value.to_string()),
            },
            Self::Bool(_) | Self::Float(_) | Self::Text(_) => FieldForm::Text(self.to_string()),
        }
    }
}

/// One field of a core event other than `message`.
#[derive(Clone, Debug, PartialEq)]
pub struct RecordField {
    /// The name that the event's callsite gives the field.
    pub name: &'static str,
    pub value: FieldValue,
}

/// `field` with the text form of the API (`wr_...`, `tr_...`, `wk_...`) as
/// the value of an id field ([`IdField`]) whose value names its id; any
/// other field as it is. The Python `LogRecord` and the JSON line of a record
/// then name a run as `to_text()` of its id does. Pure.
pub fn field_in_api_form(field: RecordField) -> RecordField {
    let api_text = IdField::of_name(field.name).and_then(|id| id.api_text(&field.value.form()));
    match api_text {
        Some(text) => RecordField {
            name: field.name,
            value: FieldValue::Text(text),
        },
        None => field,
    }
}

/// One core log record on its way to Python.
#[derive(Clone, Debug, PartialEq)]
pub struct CoreLogRecord {
    pub logger: LoggerName,
    pub level: RecordLevel,
    /// The event's `message` field.
    pub message: String,
    /// The other fields of the event, in the order that the event records
    /// them.
    pub fields: Vec<RecordField>,
    pub source: RecordSource,
    pub created: SystemTime,
    pub thread_name: String,
}

impl CoreLogRecord {
    /// A record of the bridge itself, created now on this thread. It has no
    /// fields.
    pub fn bridge(level: RecordLevel, message: String) -> Self {
        Self {
            logger: LoggerName::Bridge,
            level,
            message,
            fields: Vec::new(),
            source: RecordSource::Unknown,
            created: SystemTime::now(),
            thread_name: current_thread_name(),
        }
    }

    /// The fields as ` name=value` text, for a line on stderr: a record that
    /// goes to stderr has no `LogRecord` to hold them.
    fn fields_text(&self) -> FieldsText<'_> {
        FieldsText(&self.fields)
    }
}

/// The fields of a record as ` name=value` text, one after the other.
struct FieldsText<'a>(&'a [RecordField]);

impl fmt::Display for FieldsText<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for field in self.0 {
            write!(formatter, " {}={}", field.name, field.value)?;
        }
        Ok(())
    }
}

/// The name of the current thread, or its id when it has no name.
pub fn current_thread_name() -> String {
    let thread = std::thread::current();
    match thread.name() {
        Some(name) => name.to_owned(),
        None => format!("{:?}", thread.id()),
    }
}

/// Records lost to a full channel since the last report.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DropCounts {
    /// DEBUG and INFO records dropped.
    pub dropped_low: u64,
    /// WARNING and ERROR records written to stderr instead.
    pub spilled_high: u64,
}

/// How a wait for the forwarder to empty the channel ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrainOutcome {
    /// The forwarder handled every record that was in the channel: each one
    /// reached Python `logging` or stderr.
    Drained,
    /// The forwarder thread is not running, so `left` records stay in the
    /// channel.
    ForwarderStopped { left: u64 },
    /// The bound passed with `left` records still in the channel.
    BoundReached { left: u64 },
}

/// Lifecycle state of the forwarder thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum ForwarderState {
    /// The sink exists, and the forwarder thread has not started yet.
    NotStarted = 0,
    /// The forwarder thread entered its service loop.
    Running = 1,
    /// The forwarder thread exited or failed to start.
    Stopped = 2,
}

impl ForwarderState {
    fn from_raw(raw: u8) -> Self {
        match raw {
            0 => Self::NotStarted,
            1 => Self::Running,
            2 => Self::Stopped,
            other => panic!("LogSink::forwarder_state holds unknown state {other}"),
        }
    }
}

/// The sending side of the channel, the level snapshot and the counters.
pub struct LogSink {
    /// Sending side of the channel; `None` once the forwarder closes the
    /// channel on exit so no record can enter after the final spill.
    sender: RwLock<Option<SyncSender<CoreLogRecord>>>,
    levels: LevelSnapshot,
    dropped_low: AtomicU64,
    spilled_high: AtomicU64,
    /// Records in the channel that the forwarder has not handled yet. A push
    /// counts a record before it sends it and uncounts it when the send
    /// fails, so the forwarder never uncounts a record that was not counted.
    in_channel: AtomicU64,
    /// The process of the forwarder thread. A fork of it has a copy of the
    /// counters and no forwarder.
    forwarder_pid: u32,
    /// Lifecycle state of the forwarder thread ([`ForwarderState`]).
    forwarder_state: AtomicU8,
}

impl LogSink {
    /// Whether Python would handle a record of `level` on `logger`.
    pub fn enabled(&self, logger: LoggerName, level: RecordLevel) -> bool {
        self.levels.enabled(logger, level)
    }

    /// Push one record. Never waits for the GIL; a WARNING or ERROR record
    /// in a full channel waits up to [`HIGH_RECORD_WAIT`].
    pub fn push(&self, record: CoreLogRecord) {
        match self.try_enqueue(record) {
            Ok(()) => {}
            Err(refused) => match *refused {
                TrySendError::Full(record) => match record.level.waits_when_full() {
                    false => {
                        let _previous = self.dropped_low.fetch_add(1, Ordering::Relaxed);
                    }
                    true => self.push_waiting(record),
                },
                TrySendError::Disconnected(record) => self.spill(&record),
            },
        }
    }

    fn push_waiting(&self, record: CoreLogRecord) {
        let mut waiting = record;
        for _attempt in 0..HIGH_RECORD_ATTEMPTS {
            std::thread::sleep(HIGH_RECORD_RETRY_PAUSE);
            match self.try_enqueue(waiting) {
                Ok(()) => return,
                Err(refused) => match *refused {
                    TrySendError::Full(record) => waiting = record,
                    TrySendError::Disconnected(record) => {
                        self.spill(&record);
                        return;
                    }
                },
            }
        }
        let _previous = self.spilled_high.fetch_add(1, Ordering::Relaxed);
        self.spill(&waiting);
    }

    /// Send one record into the channel, counted while it is there. A
    /// refused send gives the record back in a box: the record is large, and
    /// only a full or closed channel pays for the box.
    fn try_enqueue(&self, record: CoreLogRecord) -> Result<(), Box<TrySendError<CoreLogRecord>>> {
        let guard = self.sender.read().unwrap_or_else(PoisonError::into_inner);
        let Some(sender) = guard.as_ref() else {
            return Err(Box::new(TrySendError::Disconnected(record)));
        };
        let _previous = self.in_channel.fetch_add(1, Ordering::SeqCst);
        let sent = sender.try_send(record);
        if sent.is_err() {
            let _previous = self.in_channel.fetch_sub(1, Ordering::SeqCst);
        }
        sent.map_err(Box::new)
    }

    /// Close the sending side of the channel so no later push can enter it.
    /// Every in-flight send finishes before this returns, and any later push
    /// spills directly to stderr without changing `in_channel`.
    pub fn close_channel(&self) {
        let mut guard = self.sender.write().unwrap_or_else(PoisonError::into_inner);
        let _closed = guard.take();
    }

    /// The forwarder handled `count` records: they reached Python `logging`
    /// or stderr.
    pub fn records_handled(&self, count: usize) {
        let _previous = self.in_channel.fetch_sub(count as u64, Ordering::SeqCst);
    }

    fn forwarder_state(&self) -> ForwarderState {
        ForwarderState::from_raw(self.forwarder_state.load(Ordering::SeqCst))
    }

    /// The forwarder thread entered its service loop.
    pub fn mark_forwarder_running(&self) {
        self.forwarder_state
            .store(ForwarderState::Running as u8, Ordering::SeqCst);
    }

    /// The forwarder thread left its service loop, or failed to start.
    pub fn mark_forwarder_stopped(&self) {
        self.forwarder_state
            .store(ForwarderState::Stopped as u8, Ordering::SeqCst);
    }

    /// Wait until the forwarder has handled every record in the channel, the
    /// forwarder stops, or `bound` passes. Reads only counters; the caller
    /// must not be attached to Python, or the forwarder cannot take the GIL.
    pub fn wait_for_drain(&self, bound: Duration) -> DrainOutcome {
        let forwarder_is_here = self.forwarder_pid == std::process::id();
        let polls = bound.as_millis() / DRAIN_POLL_PAUSE.as_millis();
        for _poll in 0..=polls {
            let left = self.in_channel.load(Ordering::SeqCst);
            if left == 0 {
                return DrainOutcome::Drained;
            }
            if !forwarder_is_here {
                return DrainOutcome::ForwarderStopped { left };
            }
            match self.forwarder_state() {
                ForwarderState::Stopped => return DrainOutcome::ForwarderStopped { left },
                ForwarderState::NotStarted | ForwarderState::Running => {
                    std::thread::sleep(DRAIN_POLL_PAUSE);
                }
            }
        }
        match self.in_channel.load(Ordering::SeqCst) {
            0 => DrainOutcome::Drained,
            left => DrainOutcome::BoundReached { left },
        }
    }

    /// Write a record that cannot enter the channel to stderr, with the
    /// counts, in the form of the output of the process.
    fn spill(&self, record: &CoreLogRecord) {
        let counts = format!(
            "Perennial log channel full or closed; dropped DEBUG/INFO records: {}, WARNING/ERROR \
             records written to stderr: {}",
            self.dropped_low.load(Ordering::Relaxed),
            self.spilled_high.load(Ordering::Relaxed),
        );
        let _write_failure_ignored = write_line(
            &mut std::io::stderr(),
            output::spill_text(record_output(), record, counts),
        );
    }

    /// Take the counts since the last report, and reset them.
    pub fn take_drop_counts(&self) -> DropCounts {
        DropCounts {
            dropped_low: self.dropped_low.swap(0, Ordering::Relaxed),
            spilled_high: self.spilled_high.swap(0, Ordering::Relaxed),
        }
    }

    /// Copy Python's effective level of every logger into the snapshot.
    /// The caller is attached.
    pub fn refresh_levels(&self, py: Python<'_>) -> PyResult<()> {
        let logging = py.import("logging")?;
        for logger in LoggerName::ALL {
            let python_logger = logging.call_method1("getLogger", (logger.python_name(),))?;
            let level: i64 = python_logger.call_method0("getEffectiveLevel")?.extract()?;
            self.levels.store(logger, level);
        }
        Ok(())
    }
}

/// The log bridge of one process: the sink and the dispatcher built on it.
pub struct LogBridge {
    sink: Arc<LogSink>,
    dispatch: tracing::Dispatch,
}

impl LogBridge {
    /// A bridge and the receiving side of its channel. Starts no thread.
    pub fn new() -> (Self, Receiver<CoreLogRecord>) {
        let (sender, receiver) = std::sync::mpsc::sync_channel(LOG_CHANNEL_CAPACITY);
        let sink = Arc::new(LogSink {
            sender: RwLock::new(Some(sender)),
            levels: LevelSnapshot::new(),
            dropped_low: AtomicU64::new(0),
            spilled_high: AtomicU64::new(0),
            in_channel: AtomicU64::new(0),
            forwarder_pid: std::process::id(),
            forwarder_state: AtomicU8::new(ForwarderState::NotStarted as u8),
        });
        let dispatch = tracing::Dispatch::new(subscriber::CoreSubscriber::new(Arc::clone(&sink)));
        (Self { sink, dispatch }, receiver)
    }

    /// The dispatcher of the core subscriber.
    pub fn dispatch(&self) -> &tracing::Dispatch {
        &self.dispatch
    }

    /// The sink, shared with the forwarder thread.
    pub fn sink(&self) -> Arc<LogSink> {
        Arc::clone(&self.sink)
    }

    /// Push a record of the bridge itself, if Python would handle it.
    pub fn push_bridge_record(&self, level: RecordLevel, message: std::fmt::Arguments<'_>) {
        if self.sink.enabled(LoggerName::Bridge, level) {
            self.sink
                .push(CoreLogRecord::bridge(level, message.to_string()));
        }
    }

    /// Copy Python's effective levels into the snapshot. The caller is
    /// attached.
    pub fn refresh_levels(&self, py: Python<'_>) -> PyResult<()> {
        self.sink.refresh_levels(py)
    }

    /// Wait up to `bound` until the forwarder has handled every record in
    /// the channel. The caller is not attached to Python.
    pub fn wait_for_drain(&self, bound: Duration) -> DrainOutcome {
        self.sink.wait_for_drain(bound)
    }
}

/// The log bridge of this process, once it started.
static LOG: OnceLock<LogBridge> = OnceLock::new();

/// Serializes the starts of the log bridge of this process.
static LOG_START: Mutex<()> = Mutex::new(());

/// The forwarder thread of the log bridge did not start: the cause that the
/// OS gave.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogStartFailure {
    pub cause: String,
}

/// The log bridge of this process: it starts at the first call, with its
/// forwarder thread, and every later call gives the same bridge. When the
/// forwarder cannot start, nothing is kept, and the next call starts again.
/// Sets no dispatcher.
pub fn started_log() -> Result<&'static LogBridge, LogStartFailure> {
    if let Some(log) = LOG.get() {
        return Ok(log);
    }
    // The lock guards no data: a start that panicked leaves nothing to repair.
    let _start = LOG_START.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(log) = LOG.get() {
        return Ok(log);
    }
    let (bridge, records) = LogBridge::new();
    start_forwarder(records, &bridge.sink()).map_err(|error| LogStartFailure {
        cause: error.to_string(),
    })?;
    // The start lock is held and the cell is empty, so this stores `bridge`.
    Ok(LOG.get_or_init(|| bridge))
}

/// The log bridge of this process when it started. Starts nothing.
pub fn running_log() -> Option<&'static LogBridge> {
    LOG.get()
}

/// Wait, at most [`EXIT_DRAIN_BOUND`], until every record in the log channel
/// reached its output: the last step of a process that ends. Does nothing in
/// a process with no log bridge, or whose forwarder is gone (a fork). The
/// caller is not attached to Python, or the forwarder cannot take the GIL.
pub fn drain_before_exit() {
    if let Some(log) = running_log() {
        // The process ends whatever the wait gave.
        let _outcome = log.wait_for_drain(EXIT_DRAIN_BOUND);
    }
}

/// The `atexit` callback of [`drain_before_exit`].
#[pyfunction]
fn drain_log_at_exit(py: Python<'_>) {
    py.detach(drain_before_exit);
}

/// Whether the `atexit` callback of the process is registered.
static DRAINS_AT_EXIT: AtomicBool = AtomicBool::new(false);

/// Hand the last records to Python `logging` when the interpreter exits. The
/// start of the core calls it; a second call does nothing. `atexit` runs its
/// callbacks in the reverse order, so this one runs before the one of
/// `logging`, which flushes and closes the handlers. The caller is attached.
pub fn drain_at_interpreter_exit(py: Python<'_>) -> PyResult<()> {
    if DRAINS_AT_EXIT.swap(true, Ordering::SeqCst) {
        return Ok(());
    }
    let callback = wrap_pyfunction!(drain_log_at_exit, py)?;
    let _registered = py.import("atexit")?.call_method1("register", (callback,))?;
    Ok(())
}

/// Make `dispatch` the default dispatcher of the current thread for the
/// life of the thread. Runtime threads call it when they start.
pub fn make_thread_default(dispatch: &tracing::Dispatch) {
    // The guard would restore the earlier default when dropped; the runtime
    // thread keeps this default until it ends, so the guard is not dropped.
    std::mem::forget(tracing::dispatcher::set_default(dispatch));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(level: RecordLevel) -> CoreLogRecord {
        CoreLogRecord::bridge(level, "message".to_owned())
    }

    fn sink_with_capacity(capacity: usize) -> (LogSink, Receiver<CoreLogRecord>) {
        let (sender, receiver) = std::sync::mpsc::sync_channel(capacity);
        let sink = LogSink {
            sender: RwLock::new(Some(sender)),
            levels: LevelSnapshot::new(),
            dropped_low: AtomicU64::new(0),
            spilled_high: AtomicU64::new(0),
            in_channel: AtomicU64::new(0),
            forwarder_pid: std::process::id(),
            forwarder_state: AtomicU8::new(ForwarderState::NotStarted as u8),
        };
        (sink, receiver)
    }

    #[test]
    fn only_a_record_that_entered_the_channel_is_counted() {
        let (sink, _receiver) = sink_with_capacity(1);
        sink.push(record(RecordLevel::Info));
        sink.push(record(RecordLevel::Debug));
        assert_eq!(sink.in_channel.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_drain_wait_ends_when_the_forwarder_handled_every_record() {
        let (sink, receiver) = sink_with_capacity(4);
        let sink = Arc::new(sink);
        sink.mark_forwarder_running();
        sink.push(record(RecordLevel::Info));
        sink.push(record(RecordLevel::Error));
        let forwarder_sink = Arc::clone(&sink);
        let forwarder = std::thread::spawn(move || {
            let taken = receiver.iter().take(2).count();
            forwarder_sink.records_handled(taken);
        });
        assert_eq!(
            sink.wait_for_drain(Duration::from_secs(5)),
            DrainOutcome::Drained
        );
        forwarder.join().expect("the forwarder stand-in ends");
    }

    #[test]
    fn a_drain_wait_with_a_stopped_forwarder_names_the_records_left() {
        let (sink, _receiver) = sink_with_capacity(4);
        sink.push(record(RecordLevel::Error));
        sink.mark_forwarder_stopped();
        assert_eq!(
            sink.wait_for_drain(Duration::from_secs(5)),
            DrainOutcome::ForwarderStopped { left: 1 }
        );
    }

    #[test]
    fn a_drain_wait_ends_at_its_bound() {
        let (sink, _receiver) = sink_with_capacity(4);
        sink.mark_forwarder_running();
        sink.push(record(RecordLevel::Error));
        assert_eq!(
            sink.wait_for_drain(Duration::from_millis(20)),
            DrainOutcome::BoundReached { left: 1 }
        );
    }

    #[test]
    fn a_drain_wait_before_the_forwarder_starts_waits_for_it_to_drain() {
        let (sink, receiver) = sink_with_capacity(4);
        let sink = Arc::new(sink);
        sink.push(record(RecordLevel::Error));
        let forwarder_sink = Arc::clone(&sink);
        let forwarder = std::thread::spawn(move || {
            std::thread::sleep(DRAIN_POLL_PAUSE * 2);
            forwarder_sink.mark_forwarder_running();
            let taken = receiver.iter().take(1).count();
            forwarder_sink.records_handled(taken);
        });
        assert_eq!(
            sink.wait_for_drain(Duration::from_secs(5)),
            DrainOutcome::Drained
        );
        forwarder.join().expect("the forwarder stand-in ends");
    }

    #[test]
    fn a_drain_wait_before_the_forwarder_starts_ends_at_its_bound() {
        let (sink, _receiver) = sink_with_capacity(4);
        sink.push(record(RecordLevel::Error));
        assert_eq!(
            sink.wait_for_drain(Duration::from_millis(20)),
            DrainOutcome::BoundReached { left: 1 }
        );
    }

    #[test]
    fn a_record_with_space_reaches_the_channel() {
        let (sink, receiver) = sink_with_capacity(1);
        sink.push(record(RecordLevel::Info));
        assert_eq!(
            receiver.try_recv().map(|kept| kept.level),
            Ok(RecordLevel::Info)
        );
        assert_eq!(
            sink.take_drop_counts(),
            DropCounts {
                dropped_low: 0,
                spilled_high: 0
            }
        );
    }

    #[test]
    fn a_low_record_in_a_full_channel_is_dropped_and_counted() {
        let (sink, _receiver) = sink_with_capacity(1);
        sink.push(record(RecordLevel::Info));
        sink.push(record(RecordLevel::Debug));
        assert_eq!(
            sink.take_drop_counts(),
            DropCounts {
                dropped_low: 1,
                spilled_high: 0
            }
        );
        assert_eq!(
            sink.take_drop_counts(),
            DropCounts {
                dropped_low: 0,
                spilled_high: 0
            }
        );
    }

    #[test]
    fn a_high_record_in_a_full_channel_waits_then_goes_to_stderr() {
        let (sink, receiver) = sink_with_capacity(1);
        sink.push(record(RecordLevel::Info));
        let started = std::time::Instant::now();
        sink.push(record(RecordLevel::Warning));
        assert!(started.elapsed() >= HIGH_RECORD_WAIT);
        assert_eq!(
            sink.take_drop_counts(),
            DropCounts {
                dropped_low: 0,
                spilled_high: 1
            }
        );
        assert_eq!(
            receiver.try_recv().map(|kept| kept.level),
            Ok(RecordLevel::Info)
        );
    }

    #[test]
    fn a_high_record_takes_space_that_returns_while_it_waits() {
        let (sink, receiver) = sink_with_capacity(1);
        sink.push(record(RecordLevel::Info));
        let reader = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(10));
            let first = receiver.recv().map(|kept| kept.level);
            let second = receiver.recv().map(|kept| kept.level);
            (first, second)
        });
        sink.push(record(RecordLevel::Error));
        let (first, second) = reader.join().expect("the reader thread ends");
        assert_eq!(first, Ok(RecordLevel::Info));
        assert_eq!(second, Ok(RecordLevel::Error));
        assert_eq!(
            sink.take_drop_counts(),
            DropCounts {
                dropped_low: 0,
                spilled_high: 0
            }
        );
    }

    #[test]
    fn the_stderr_text_of_the_fields_is_each_name_and_value_after_a_space() {
        let mut logged = record(RecordLevel::Error);
        assert_eq!(logged.fields_text().to_string(), "");
        logged.fields = vec![
            RecordField {
                name: "read",
                value: FieldValue::Text("workflow names".to_owned()),
            },
            RecordField {
                name: "bound",
                value: FieldValue::Unsigned(10_000),
            },
            RecordField {
                name: "retry",
                value: FieldValue::Bool(false),
            },
        ];
        assert_eq!(
            logged.fields_text().to_string(),
            " read=workflow names bound=10000 retry=false"
        );
    }
}
