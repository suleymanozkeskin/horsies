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
    pub workflow_run_id: Correlated<Uuid>,
    pub step_seq: Correlated<i64>,
    pub wake_up_generation: Correlated<i64>,
    pub task_run_id: Correlated<Uuid>,
    pub attempt: Correlated<i64>,
    pub worker_id: Correlated<i64>,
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
/// newline. Pure.
pub fn render_json(record: &LogRecord, process: u32) -> String {
    let correlation = &record.correlation;
    let id_text = |id: &Uuid| json_text(&id.to_string());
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
        json_value(&correlation.worker_id, number),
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

/// The text line of `record`, with no newline. Pure.
pub fn render_text(record: &LogRecord) -> String {
    let correlation = &record.correlation;
    let id_text = |id: &Uuid| id.to_string();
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
        text_field("worker_id", &correlation.worker_id, number),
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

/// The form in which a field arrived.
enum FieldForm {
    Text(String),
    Signed(i64),
    Unsigned(u64),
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
            ("message", FieldForm::Text(text)) => self.message = text,
            ("message", FieldForm::Signed(value)) => self.message = value.to_string(),
            ("message", FieldForm::Unsigned(value)) => self.message = value.to_string(),
            (_, form) => {
                if let Some(known) = CORRELATION_FIELDS.iter().find(|known| **known == name) {
                    self.correlation_texts.push((known, form));
                }
            }
        }
    }

    fn form_of(&self, name: &str) -> Option<&FieldForm> {
        self.correlation_texts
            .iter()
            .find(|(known, _)| *known == name)
            .map(|(_, form)| form)
    }

    fn text_of(form: &FieldForm) -> String {
        match form {
            FieldForm::Text(text) => text.clone(),
            FieldForm::Signed(value) => value.to_string(),
            FieldForm::Unsigned(value) => value.to_string(),
        }
    }

    fn uuid(&self, name: &str) -> Correlated<Uuid> {
        match self.form_of(name) {
            None => Correlated::Absent,
            Some(form @ FieldForm::Text(text)) => match Uuid::parse_str(text) {
                Ok(id) => Correlated::Present(id),
                Err(_) => Correlated::Unreadable(Self::text_of(form)),
            },
            Some(form @ (FieldForm::Signed(_) | FieldForm::Unsigned(_))) => {
                Correlated::Unreadable(Self::text_of(form))
            }
        }
    }

    fn number(&self, name: &str) -> Correlated<i64> {
        match self.form_of(name) {
            None => Correlated::Absent,
            Some(FieldForm::Signed(value)) => Correlated::Present(*value),
            Some(form @ FieldForm::Unsigned(value)) => match i64::try_from(*value) {
                Ok(value) => Correlated::Present(value),
                Err(_) => Correlated::Unreadable(Self::text_of(form)),
            },
            Some(form @ FieldForm::Text(text)) => match text.parse::<i64>() {
                Ok(value) => Correlated::Present(value),
                Err(_) => Correlated::Unreadable(Self::text_of(form)),
            },
        }
    }

    fn text(&self, name: &str) -> Correlated<String> {
        match self.form_of(name) {
            None => Correlated::Absent,
            Some(form) => Correlated::Present(Self::text_of(form)),
        }
    }

    fn correlation(&self) -> Correlation {
        Correlation {
            workflow_run_id: self.uuid("workflow_run_id"),
            step_seq: self.number("step_seq"),
            wake_up_generation: self.number("wake_up_generation"),
            task_run_id: self.uuid("task_run_id"),
            attempt: self.number("attempt"),
            worker_id: self.number("worker_id"),
            trace_id: self.text("trace_id"),
            span_id: self.text("span_id"),
        }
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
        logger: metadata.target().to_owned(),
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
/// severe to standard error as the process-global `tracing` subscriber.
///
/// Returns `true` when this call installed it. Returns `false` when the
/// process already has a global subscriber: the existing subscriber stays.
pub fn install_global_stderr(format: LogFormat) -> bool {
    let subscriber = LogSubscriber::new(format, Level::INFO, std::io::stderr());
    tracing::subscriber::set_global_default(subscriber).is_ok()
}

impl<W: Write + Send + 'static> Subscriber for LogSubscriber<W> {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= self.max_level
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
