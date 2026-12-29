//! The log lines of the core: the two formats (`TEXT` and `JSON`), the
//! correlation fields of a line, and the subscriber that writes the lines.
//!
//! A line carries the fields that find its records again:
//! - `workflow_run_id`, `step_seq`, `wake_up_generation`: the workflow run, the
//!   step and the wake-up that the line is about;
//! - `task_run_id`, `attempt`: the task run and its attempt;
//! - `worker_id`: the worker that the line is about;
//! - `trace_id`, `span_id`: the trace that the row of the run stores.
//!
//! A log call of the core sets a field with the name of the field above
//! (`tracing::warn!(task_run_id = %id, attempt = 2, "...")`). A line with no
//! such field leaves it absent: absent in the text line, `null` in the JSON
//! line. A field that has the name but a value of another form is
//! unreadable, and its text stays visible in both formats.
//!
//! An id field ([`IdField`]: `workflow_run_id`, `task_run_id`, `worker_id`)
//! shows its id in the text form of the API (`wr_...`, `tr_...`, `wk_...`),
//! the text that `to_text()` of the id gives in each client. A log query by
//! the id of a call result finds the lines of the run. A log call gives a run
//! id as its UUID and a worker id as its number; the text form of the API is
//! read too.
//!
//! - The JSON line has the same keys in every line, in the order of
//!   [`JSON_KEYS`].
//! - The text line is the time, the level, the logger, the message and each
//!   present field as ` name=value`.
//! - The subscriber ([`LogSubscriber`]) renders events only. A span field is
//!   not a field of the lines inside the span, so a log call names its own
//!   correlation fields.
//! - No line holds a payload of a task: a log call names ids, counts and
//!   codes, and the message is the text of the call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt::Write as _;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use chrono::{DateTime, SecondsFormat, Utc};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};
use uuid::Uuid;

use crate::text_forms::{TaskRunIdText, WorkerIdText, WorkflowRunIdText};

/// The logger names of the records: the names of the Python and TypeScript
/// clients, `perennial.<component>`. Pure and total: a target that is one of
/// the names goes to it; a module path or named target of the core goes
/// through the routes; another target is no record of this process.
const LOGGER_NAMES: [&str; 19] = [
    "perennial.app",
    "perennial.bridge",
    "perennial.broker",
    "perennial.cli",
    "perennial.codec",
    "perennial.core",
    "perennial.db",
    "perennial.lifecycle",
    "perennial.listener",
    "perennial.monitoring",
    "perennial.scheduler",
    "perennial.scheduler.state",
    "perennial.sql",
    "perennial.telemetry",
    "perennial.web",
    "perennial.worker",
    "perennial.workflow.engine",
    "perennial.workflow.handle",
    "perennial.workflow.recovery",
];

/// Target prefixes and their logger names. A prefix matches a target that
/// equals it or continues with `::`. The first match wins.
const TARGET_ROUTES: [(&str, &str); 20] = [
    (
        "perennial_core::broker::process_listener",
        "perennial.listener",
    ),
    ("perennial_core::broker::listener", "perennial.listener"),
    ("perennial_core::broker", "perennial.broker"),
    ("perennial_core::core::lifecycle", "perennial.lifecycle"),
    ("perennial_core::core::codec", "perennial.codec"),
    ("perennial_core::core::config", "perennial.app"),
    ("perennial_core::monitoring", "perennial.monitoring"),
    ("perennial_core::web", "perennial.web"),
    (
        "perennial_core::worker::scheduler::state",
        "perennial.scheduler.state",
    ),
    ("perennial_core::worker::scheduler", "perennial.scheduler"),
    ("perennial_core::worker::cli", "perennial.cli"),
    ("perennial_core::worker", "perennial.worker"),
    (
        "perennial_core::workflow_engine::recovery",
        "perennial.workflow.recovery",
    ),
    (
        "perennial_core::workflow_engine::recovery_limit",
        "perennial.workflow.recovery",
    ),
    (
        "perennial_core::workflow_engine::phase2_recovery",
        "perennial.workflow.recovery",
    ),
    (
        "perennial_core::workflow_engine::query",
        "perennial.workflow.handle",
    ),
    (
        "perennial_core::workflow_engine",
        "perennial.workflow.engine",
    ),
    ("perennial::claim", "perennial.worker"),
    ("perennial.listener", "perennial.listener"),
    ("perennial_core", "perennial.core"),
];

/// The logger name of an event target: a `perennial.*` name, or `None` for a
/// target of another crate. Pure.
pub fn logger_name(target: &str) -> Option<&'static str> {
    if let Some(name) = LOGGER_NAMES.into_iter().find(|name| *name == target) {
        return Some(name);
    }
    TARGET_ROUTES
        .iter()
        .find(|(prefix, _)| prefix_matches(prefix, target))
        .map(|(_, name)| *name)
}

fn prefix_matches(prefix: &str, target: &str) -> bool {
    match target.strip_prefix(prefix) {
        Some(rest) => rest.is_empty() || rest.starts_with("::"),
        None => false,
    }
}

/// The format of the log lines of a process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    /// One line of text per record.
    Text,
    /// One JSON object per line.
    Json,
}

/// The keys of a JSON line, in order.
pub const JSON_KEYS: [&str; 14] = [
    "ts",
    "level",
    "logger",
    "message",
    "process",
    "workflow_run_id",
    "step_seq",
    "wake_up_generation",
    "task_run_id",
    "attempt",
    "worker_id",
    "trace_id",
    "span_id",
    "exc",
];

/// The field names that carry the correlation of a line, in the order of
/// the lines.
pub const CORRELATION_FIELDS: [&str; 8] = [
    "workflow_run_id",
    "step_seq",
    "wake_up_generation",
    "task_run_id",
    "attempt",
    "worker_id",
    "trace_id",
    "span_id",
];

/// One correlation field of a line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Correlated<T> {
    /// The log call set no field of this name.
    Absent,
    /// The field, read as `T`.
    Present(T),
    /// The field has the name but not the form of `T`: its text.
    Unreadable(String),
}

/// The correlation fields of one line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Correlation {
    pub workflow_run_id: Correlated<WorkflowRunIdText>,
    pub step_seq: Correlated<i64>,
    pub wake_up_generation: Correlated<i64>,
    pub task_run_id: Correlated<TaskRunIdText>,
    pub attempt: Correlated<i64>,
    pub worker_id: Correlated<WorkerIdText>,
    /// The trace id as the log field text (32 hex digits).
    pub trace_id: Correlated<String>,
    pub span_id: Correlated<String>,
}

impl Correlation {
    /// A line with no correlation field.
    pub const fn none() -> Self {
        Self {
            workflow_run_id: Correlated::Absent,
            step_seq: Correlated::Absent,
            wake_up_generation: Correlated::Absent,
            task_run_id: Correlated::Absent,
            attempt: Correlated::Absent,
            worker_id: Correlated::Absent,
            trace_id: Correlated::Absent,
            span_id: Correlated::Absent,
        }
    }

    /// The correlation of a log call whose fields are `fields`, each a name
    /// and the value that the call gave. A field whose name is no
    /// correlation field is left out; of two fields with one name, the first
    /// counts. Pure.
    pub fn of_fields<'a>(fields: impl IntoIterator<Item = (&'a str, &'a FieldForm)>) -> Self {
        let mut found: [Option<&FieldForm>; CORRELATION_FIELDS.len()] =
            [None; CORRELATION_FIELDS.len()];
        for (name, form) in fields {
            let index = CORRELATION_FIELDS.iter().position(|known| *known == name);
            match index.and_then(|index| found.get_mut(index)) {
                Some(slot) if slot.is_none() => *slot = Some(form),
                Some(_) | None => {}
            }
        }
        let [workflow_run_id, step_seq, wake_up_generation, task_run_id, attempt, worker_id, trace_id, span_id] =
            found;
        Self {
            workflow_run_id: correlated(workflow_run_id, workflow_run_id_of),
            step_seq: correlated(step_seq, number_of),
            wake_up_generation: correlated(wake_up_generation, number_of),
            task_run_id: correlated(task_run_id, task_run_id_of),
            attempt: correlated(attempt, number_of),
            worker_id: correlated(worker_id, worker_id_of),
            trace_id: correlated(trace_id, |form| Some(form.text())),
            span_id: correlated(span_id, |form| Some(form.text())),
        }
    }
}

/// A field value of a log call, in the form in which the reader took it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldForm {
    /// A text: a `&str`, or the `Display` or `Debug` text of a value.
    Text(String),
    /// A signed integer.
    Signed(i64),
    /// An unsigned integer.
    Unsigned(u64),
}

impl FieldForm {
    /// The text of the value: a line shows it for a value that it cannot
    /// read. Pure.
    pub fn text(&self) -> String {
        match self {
            Self::Text(text) => text.clone(),
            Self::Signed(value) => value.to_string(),
            Self::Unsigned(value) => value.to_string(),
        }
    }
}

/// A correlation field that holds an id. A line shows the id in the text
/// form of the API: the text that `to_text()` of the id gives in each
/// client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdField {
    /// `workflow_run_id`: a workflow run id, shown as `wr_...`.
    WorkflowRun,
    /// `task_run_id`: a task run id, shown as `tr_...`.
    TaskRun,
    /// `worker_id`: a worker id, shown as `wk_...`.
    Worker,
}

impl IdField {
    /// The id fields.
    pub const ALL: [Self; 3] = [Self::WorkflowRun, Self::TaskRun, Self::Worker];

    /// The name of the field in a log call and in a line. Pure.
    pub const fn name(self) -> &'static str {
        match self {
            Self::WorkflowRun => "workflow_run_id",
            Self::TaskRun => "task_run_id",
            Self::Worker => "worker_id",
        }
    }

    /// The id field named `name`; `None` when `name` names another field.
    /// Pure.
    pub fn of_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|field| field.name() == name)
    }

    /// The text form of the API of the id that `value` gives; `None` when
    /// `value` gives no id of this field. A run id reads from its UUID text
    /// or its API text; a worker id from its number, its decimal text or its
    /// API text. Pure.
    pub fn api_text(self, value: &FieldForm) -> Option<String> {
        match self {
            Self::WorkflowRun => workflow_run_id_of(value).map(ApiText::api_text),
            Self::TaskRun => task_run_id_of(value).map(ApiText::api_text),
            Self::Worker => worker_id_of(value).map(ApiText::api_text),
        }
    }
}

/// An id with a text form of the API.
trait ApiText: Copy {
    /// The text form of the API of the id. Pure.
    fn api_text(self) -> String;
}

impl ApiText for WorkflowRunIdText {
    fn api_text(self) -> String {
        self.to_text()
            .expect("a 16-byte workflow run id always encodes inside its text bound")
    }
}

impl ApiText for TaskRunIdText {
    fn api_text(self) -> String {
        self.to_text()
            .expect("a 16-byte task run id always encodes inside its text bound")
    }
}

impl ApiText for WorkerIdText {
    fn api_text(self) -> String {
        self.to_text()
            .expect("a 4-byte worker id always encodes inside its text bound")
    }
}

/// The correlation field of `form`: absent with no form, present when
/// `read` reads the form, else unreadable with its text. Pure.
fn correlated<T>(
    form: Option<&FieldForm>,
    read: impl Fn(&FieldForm) -> Option<T>,
) -> Correlated<T> {
    match form {
        None => Correlated::Absent,
        Some(form) => match read(form) {
            Some(value) => Correlated::Present(value),
            None => Correlated::Unreadable(form.text()),
        },
    }
}

/// The number of a counting field: an integer in the range of `i64`, or
/// its decimal text. Pure.
fn number_of(form: &FieldForm) -> Option<i64> {
    match form {
        FieldForm::Signed(value) => Some(*value),
        FieldForm::Unsigned(value) => i64::try_from(*value).ok(),
        FieldForm::Text(text) => text.parse::<i64>().ok(),
    }
}

/// The workflow run id of a `workflow_run_id` field: its UUID text or its
/// API text. Pure.
fn workflow_run_id_of(form: &FieldForm) -> Option<WorkflowRunIdText> {
    match form {
        FieldForm::Text(text) => match Uuid::parse_str(text) {
            Ok(id) => Some(WorkflowRunIdText(id)),
            Err(_) => WorkflowRunIdText::parse(text).ok(),
        },
        FieldForm::Signed(_) | FieldForm::Unsigned(_) => None,
    }
}

/// The task run id of a `task_run_id` field: its UUID text or its API text.
/// Pure.
fn task_run_id_of(form: &FieldForm) -> Option<TaskRunIdText> {
    match form {
        FieldForm::Text(text) => match Uuid::parse_str(text) {
            Ok(id) => Some(TaskRunIdText(id)),
            Err(_) => TaskRunIdText::parse(text).ok(),
        },
        FieldForm::Signed(_) | FieldForm::Unsigned(_) => None,
    }
}

/// The worker id of a `worker_id` field: an integer in the range of a
/// worker id (`i32`), its decimal text or its API text. Pure.
fn worker_id_of(form: &FieldForm) -> Option<WorkerIdText> {
    match form {
        FieldForm::Signed(value) => i32::try_from(*value).ok().map(WorkerIdText),
        FieldForm::Unsigned(value) => i32::try_from(*value).ok().map(WorkerIdText),
        FieldForm::Text(text) => match text.parse::<i32>() {
            Ok(value) => Some(WorkerIdText(value)),
            Err(_) => WorkerIdText::parse(text).ok(),
        },
    }
}

/// One log record, ready to be rendered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRecord {
    pub at: DateTime<Utc>,
    pub level: LogLevel,
    /// The module path of the call, or its named target.
    pub logger: String,
    pub message: String,
    pub correlation: Correlation,
}

/// The level of a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevel {
    Trace,
    Debug,
    Info,
    Warning,
    Error,
}

impl LogLevel {
    /// The level of a `tracing` level. Pure.
    pub fn of(level: &Level) -> Self {
        match *level {
            Level::TRACE => Self::Trace,
            Level::DEBUG => Self::Debug,
            Level::INFO => Self::Info,
            Level::WARN => Self::Warning,
            Level::ERROR => Self::Error,
        }
    }

    /// The text of the level in a line.
    pub const fn text(self) -> &'static str {
        match self {
            Self::Trace => "TRACE",
            Self::Debug => "DEBUG",
            Self::Info => "INFO",
            Self::Warning => "WARNING",
            Self::Error => "ERROR",
        }
    }
}

fn time_text(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Micros, false)
}

fn json_text(text: &str) -> String {
    // A `str` always writes as a JSON string.
    serde_json::Value::String(text.to_owned()).to_string()
}

/// The JSON value of a correlation field: `null` when absent, the number or
/// the string when present, the text as a string when unreadable.
fn json_value<T>(field: &Correlated<T>, present: impl Fn(&T) -> String) -> String {
    match field {
        Correlated::Absent => "null".to_owned(),
        Correlated::Present(value) => present(value),
        Correlated::Unreadable(text) => json_text(text),
    }
}

/// The JSON line of `record` written by the process `process`, with no
/// newline. An id field holds the text form of the API of its id. Pure.
pub fn render_json(record: &LogRecord, process: u32) -> String {
    let correlation = &record.correlation;
    fn id_text(id: &impl ApiText) -> String {
        json_text(&id.api_text())
    }
    let number = |value: &i64| value.to_string();
    let text = |value: &String| json_text(value);
    let values = [
        json_text(&time_text(record.at)),
        json_text(record.level.text()),
        json_text(&record.logger),
        json_text(&record.message),
        process.to_string(),
        json_value(&correlation.workflow_run_id, id_text),
        json_value(&correlation.step_seq, number),
        json_value(&correlation.wake_up_generation, number),
        json_value(&correlation.task_run_id, id_text),
        json_value(&correlation.attempt, number),
        json_value(&correlation.worker_id, id_text),
        json_value(&correlation.trace_id, text),
        json_value(&correlation.span_id, text),
        "null".to_owned(),
    ];
    let mut line = String::with_capacity(256);
    line.push('{');
    for (index, (key, value)) in JSON_KEYS.iter().zip(values).enumerate() {
        if index > 0 {
            line.push(',');
        }
        line.push_str(&json_text(key));
        line.push(':');
        line.push_str(&value);
    }
    line.push('}');
    line
}

/// The text of a present field in a text line, or `None` when absent. An
/// unreadable field shows its text.
fn text_field<T>(
    name: &str,
    field: &Correlated<T>,
    present: impl Fn(&T) -> String,
) -> Option<String> {
    match field {
        Correlated::Absent => None,
        Correlated::Present(value) => Some(format!(" {name}={}", present(value))),
        Correlated::Unreadable(text) => Some(format!(" {name}={text}")),
    }
}

/// The text line of `record`, with no newline. An id field holds the text
/// form of the API of its id. Pure.
pub fn render_text(record: &LogRecord) -> String {
    let correlation = &record.correlation;
    fn id_text(id: &impl ApiText) -> String {
        id.api_text()
    }
    let number = |value: &i64| value.to_string();
    let text = |value: &String| value.clone();
    let mut line = format!(
        "{} {} {} {}",
        time_text(record.at),
        record.level.text(),
        record.logger,
        record.message
    );
    let fields = [
        text_field("workflow_run_id", &correlation.workflow_run_id, id_text),
        text_field("step_seq", &correlation.step_seq, number),
        text_field(
            "wake_up_generation",
            &correlation.wake_up_generation,
            number,
        ),
        text_field("task_run_id", &correlation.task_run_id, id_text),
        text_field("attempt", &correlation.attempt, number),
        text_field("worker_id", &correlation.worker_id, id_text),
        text_field("trace_id", &correlation.trace_id, text),
        text_field("span_id", &correlation.span_id, text),
    ];
    for field in fields.into_iter().flatten() {
        line.push_str(&field);
    }
    line
}

/// The line of `record` in `format`, with no newline. Pure but for the
/// read of the process id.
pub fn render(format: LogFormat, record: &LogRecord) -> String {
    match format {
        LogFormat::Text => render_text(record),
        LogFormat::Json => render_json(record, std::process::id()),
    }
}

/// What a field of an event holds, before it is read as a correlation field.
#[derive(Default)]
struct EventFields {
    message: String,
    correlation_texts: Vec<(&'static str, FieldForm)>,
}

impl Visit for EventFields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let mut text = String::new();
        // A write to a String never fails.
        let _written = write!(text, "{value:?}");
        self.take(field, FieldForm::Text(text));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.take(field, FieldForm::Text(value.to_owned()));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.take(field, FieldForm::Signed(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.take(field, FieldForm::Unsigned(value));
    }
}

impl EventFields {
    fn take(&mut self, field: &Field, form: FieldForm) {
        let name = field.name();
        match (name, form) {
            ("message", form) => self.message = form.text(),
            (_, form) => {
                if let Some(known) = CORRELATION_FIELDS.iter().find(|known| **known == name) {
                    self.correlation_texts.push((known, form));
                }
            }
        }
    }

    fn correlation(&self) -> Correlation {
        Correlation::of_fields(
            self.correlation_texts
                .iter()
                .map(|(name, form)| (*name, form)),
        )
    }
}

/// The record of a `tracing` event. Reads the clock.
pub fn record_of_event(event: &Event<'_>) -> LogRecord {
    let mut fields = EventFields::default();
    event.record(&mut fields);
    let metadata = event.metadata();
    LogRecord {
        at: Utc::now(),
        level: LogLevel::of(metadata.level()),
        logger: logger_name(metadata.target())
            .map(str::to_owned)
            .unwrap_or_else(|| metadata.target().to_owned()),
        message: fields.message.clone(),
        correlation: fields.correlation(),
    }
}

/// A `tracing` subscriber that writes one line per event, in one format, to
/// one writer. It renders events only, at every level that `max_level`
/// admits. A line that cannot be written is counted
/// ([`LogSubscriber::lines_not_written`]) and never stops the caller.
pub struct LogSubscriber<W: Write + Send + 'static> {
    format: LogFormat,
    max_level: Level,
    writer: Mutex<W>,
    next_span: AtomicU64,
    not_written: AtomicU64,
}

impl<W: Write + Send + 'static> LogSubscriber<W> {
    /// A subscriber that writes `format` lines of `max_level` and more
    /// severe to `writer`.
    pub fn new(format: LogFormat, max_level: Level, writer: W) -> Self {
        Self {
            format,
            max_level,
            writer: Mutex::new(writer),
            next_span: AtomicU64::new(1),
            not_written: AtomicU64::new(0),
        }
    }

    /// The lines that the writer refused.
    pub fn lines_not_written(&self) -> u64 {
        self.not_written.load(Ordering::Relaxed)
    }
}

/// Installs a [`LogSubscriber`] that writes `format` lines of `INFO` and more
/// severe to standard error as the process-global `tracing` subscriber: the log
/// output of a worker.
///
/// Returns `true` when this call installed it. Returns `false` when the
/// process already has a global subscriber: the existing subscriber stays.
pub fn install_global_stderr(format: LogFormat) -> bool {
    install_global_stderr_from(Level::INFO, format)
}

/// As [`install_global_stderr`], with the lines of `WARN` and more severe: the
/// log output of a command that is no worker. The commands of the Python and of
/// the TypeScript client write the same lines by default.
pub fn install_global_stderr_of_command(format: LogFormat) -> bool {
    install_global_stderr_from(Level::WARN, format)
}

fn install_global_stderr_from(lowest: Level, format: LogFormat) -> bool {
    let subscriber = LogSubscriber::new(format, lowest, std::io::stderr());
    tracing::subscriber::set_global_default(subscriber).is_ok()
}

impl<W: Write + Send + 'static> Subscriber for LogSubscriber<W> {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= self.max_level && logger_name(metadata.target()).is_some()
    }

    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(self.max_level.into())
    }

    fn new_span(&self, _attributes: &Attributes<'_>) -> Id {
        Id::from_u64(self.next_span.fetch_add(1, Ordering::Relaxed))
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let line = render(self.format, &record_of_event(event));
        let mut writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        if writeln!(writer, "{line}").is_err() {
            let _before = self.not_written.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}
