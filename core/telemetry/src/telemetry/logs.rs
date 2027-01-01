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

use chrono::{DateTime, Datelike, Timelike, Utc};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};
use uuid::Uuid;

use perennial_core_model::core::id_texts::{TaskRunIdText, WorkerIdText, WorkflowRunIdText};
/// The write of one line, for the log outputs of the clients.
pub use perennial_core_model::line_output::write_line;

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

/// The crates below `perennial_core` that hold its layers, by the end of their names. An event
/// with no target of its own has its module path as target, which begins with the name of its
/// crate. A crate that is missing here loses all its log lines, with no error.
const LAYER_CRATES: [&str; 7] = [
    "model",
    "telemetry",
    "db",
    "store",
    "operations",
    "durable",
    "worker",
];

/// Modules of the core and their logger names. A module is named without its crate, so it keeps
/// its logger in another crate. An entry matches its module and the modules below it. The first
/// match wins, so a module comes before the one above it. A module with no entry has the logger
/// `perennial.core`.
const MODULE_ROUTES: [(&str, &str); 24] = [
    ("broker::process_listener", "perennial.listener"),
    ("broker::listener", "perennial.listener"),
    ("broker::caller_transaction", "perennial.core"),
    ("broker::connected::schema_watch", "perennial.core"),
    ("broker", "perennial.broker"),
    ("live_check::findings", "perennial.broker"),
    ("core::lifecycle", "perennial.lifecycle"),
    ("core::codec", "perennial.codec"),
    ("core::config", "perennial.app"),
    ("monitoring", "perennial.monitoring"),
    ("web", "perennial.web"),
    ("worker::scheduler::state", "perennial.scheduler.state"),
    ("worker::scheduler", "perennial.scheduler"),
    ("worker::cli", "perennial.cli"),
    ("worker::telemetry", "perennial.core"),
    ("worker::otlp", "perennial.core"),
    ("worker::start_refusals", "perennial.core"),
    ("worker", "perennial.worker"),
    ("workflow_engine::recovery", "perennial.workflow.recovery"),
    (
        "workflow_engine::recovery_limit",
        "perennial.workflow.recovery",
    ),
    (
        "workflow_engine::phase2_recovery",
        "perennial.workflow.recovery",
    ),
    ("workflow_engine::query", "perennial.workflow.handle"),
    ("workflow_engine", "perennial.workflow.engine"),
    ("durable", "perennial.workflow.engine"),
];

/// The logger name of an event target: a `perennial.*` name, or `None` for a
/// target of another crate. The Python and the TypeScript client choose their
/// loggers with it too. Pure.
pub fn logger_name(target: &str) -> Option<&'static str> {
    if let Some(name) = LOGGER_NAMES.into_iter().find(|name| *name == target) {
        return Some(name);
    }
    // The explicit target of the claim pass of the worker.
    if below("perennial::claim", target).is_some() {
        return Some("perennial.worker");
    }
    let module = module_of_the_core(target)?;
    let route = MODULE_ROUTES
        .iter()
        .find(|(prefix, _)| below(prefix, module).is_some());
    Some(route.map_or("perennial.core", |(_, name)| *name))
}

/// The module path of `target` inside its crate, when that is a crate of the core: empty for the
/// crate itself. `None`: a target of another crate. Pure.
fn module_of_the_core(target: &str) -> Option<&str> {
    below("perennial_core", target).or_else(|| {
        let layered = target.strip_prefix("perennial_core_")?;
        LAYER_CRATES.iter().find_map(|name| below(name, layered))
    })
}

/// The part of `path` below `prefix`: empty when they are the same. `None`: `path` does not
/// stand below `prefix`. Pure.
fn below<'p>(prefix: &str, path: &'p str) -> Option<&'p str> {
    match path.strip_prefix(prefix)? {
        "" => Some(""),
        rest => rest.strip_prefix("::"),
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

impl LogRecord {
    /// The record as the JSON line reads it. Pure.
    pub fn line(&self) -> LineRecord<'_> {
        LineRecord {
            at: self.at,
            level: self.level,
            logger: &self.logger,
            message: &self.message,
            correlation: &self.correlation,
        }
    }
}

/// The parts of one record that its JSON line holds, all borrowed: a writer
/// with its own record type (a client bridge, the lease end of a child)
/// gives them with no copy.
#[derive(Debug, Clone, Copy)]
pub struct LineRecord<'a> {
    pub at: DateTime<Utc>,
    pub level: LogLevel,
    /// The module path of the call, its named target, or the name of the
    /// logger of a client.
    pub logger: &'a str,
    pub message: &'a str,
    pub correlation: &'a Correlation,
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

fn push_rfc3339_micros(out: &mut String, at: DateTime<Utc>) {
    let _written = write!(
        out,
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}+00:00",
        at.year(),
        at.month(),
        at.day(),
        at.hour(),
        at.minute(),
        at.second(),
        at.nanosecond() / 1_000,
    );
}

fn push_json_str(out: &mut String, text: &str) {
    out.push('"');
    let bytes = text.as_bytes();
    let mut start = 0usize;
    for (idx, &byte) in bytes.iter().enumerate() {
        let escape = match byte {
            b'"' => Some("\\\""),
            b'\\' => Some("\\\\"),
            0x08 => Some("\\b"),
            0x0c => Some("\\f"),
            b'\n' => Some("\\n"),
            b'\r' => Some("\\r"),
            b'\t' => Some("\\t"),
            0x00..=0x1f => None,
            _ => continue,
        };
        out.push_str(&text[start..idx]);
        match escape {
            Some(seq) => out.push_str(seq),
            None => {
                let _written = write!(out, "\\u{byte:04x}");
            }
        }
        start = idx + 1;
    }
    out.push_str(&text[start..]);
    out.push('"');
}

fn push_json_correlated<T>(
    out: &mut String,
    key_prefix: &str,
    field: &Correlated<T>,
    write_present: impl FnOnce(&mut String, &T),
) {
    out.push_str(key_prefix);
    match field {
        Correlated::Absent => out.push_str("null"),
        Correlated::Present(value) => write_present(out, value),
        Correlated::Unreadable(text) => push_json_str(out, text),
    }
}

fn push_json_id(out: &mut String, id: &impl ApiText) {
    push_json_str(out, &id.api_text());
}

fn push_json_i64(out: &mut String, value: &i64) {
    let _written = write!(out, "{value}");
}

/// The JSON line of `record` written by the process `process`, with no
/// newline. An id field holds the text form of the API of its id. It is the
/// one writer of the line: the core, the worker and the client bridges call
/// it. Pure.
pub fn render_json(record: LineRecord<'_>, process: u32) -> String {
    let correlation = record.correlation;
    let mut line = String::with_capacity(256);
    line.push_str("{\"ts\":\"");
    push_rfc3339_micros(&mut line, record.at);
    line.push_str("\",\"level\":\"");
    line.push_str(record.level.text());
    line.push_str("\",\"logger\":");
    push_json_str(&mut line, record.logger);
    line.push_str(",\"message\":");
    push_json_str(&mut line, record.message);
    let _written = write!(line, ",\"process\":{process}");
    push_json_correlated(
        &mut line,
        ",\"workflow_run_id\":",
        &correlation.workflow_run_id,
        push_json_id,
    );
    push_json_correlated(
        &mut line,
        ",\"step_seq\":",
        &correlation.step_seq,
        push_json_i64,
    );
    push_json_correlated(
        &mut line,
        ",\"wake_up_generation\":",
        &correlation.wake_up_generation,
        push_json_i64,
    );
    push_json_correlated(
        &mut line,
        ",\"task_run_id\":",
        &correlation.task_run_id,
        push_json_id,
    );
    push_json_correlated(
        &mut line,
        ",\"attempt\":",
        &correlation.attempt,
        push_json_i64,
    );
    push_json_correlated(
        &mut line,
        ",\"worker_id\":",
        &correlation.worker_id,
        push_json_id,
    );
    push_json_correlated(
        &mut line,
        ",\"trace_id\":",
        &correlation.trace_id,
        |out, value| push_json_str(out, value),
    );
    push_json_correlated(
        &mut line,
        ",\"span_id\":",
        &correlation.span_id,
        |out, value| push_json_str(out, value),
    );
    line.push_str(",\"exc\":null}");
    line
}

fn push_text_correlated<T>(
    out: &mut String,
    name: &str,
    field: &Correlated<T>,
    write_present: impl FnOnce(&mut String, &T),
) {
    match field {
        Correlated::Absent => {}
        Correlated::Present(value) => {
            out.push(' ');
            out.push_str(name);
            out.push('=');
            write_present(out, value);
        }
        Correlated::Unreadable(text) => {
            out.push(' ');
            out.push_str(name);
            out.push('=');
            out.push_str(text);
        }
    }
}

fn push_text_id(out: &mut String, id: &impl ApiText) {
    out.push_str(&id.api_text());
}

/// The text line of `record`, with no newline. An id field holds the text
/// form of the API of its id. Pure.
pub fn render_text(record: &LogRecord) -> String {
    let correlation = &record.correlation;
    let mut line = String::with_capacity(160);
    push_rfc3339_micros(&mut line, record.at);
    line.push(' ');
    line.push_str(record.level.text());
    line.push(' ');
    line.push_str(&record.logger);
    line.push(' ');
    line.push_str(&record.message);
    push_text_correlated(
        &mut line,
        "workflow_run_id",
        &correlation.workflow_run_id,
        push_text_id,
    );
    push_text_correlated(&mut line, "step_seq", &correlation.step_seq, push_json_i64);
    push_text_correlated(
        &mut line,
        "wake_up_generation",
        &correlation.wake_up_generation,
        push_json_i64,
    );
    push_text_correlated(
        &mut line,
        "task_run_id",
        &correlation.task_run_id,
        push_text_id,
    );
    push_text_correlated(&mut line, "attempt", &correlation.attempt, push_json_i64);
    push_text_correlated(&mut line, "worker_id", &correlation.worker_id, push_text_id);
    push_text_correlated(
        &mut line,
        "trace_id",
        &correlation.trace_id,
        |out, value| out.push_str(value),
    );
    push_text_correlated(&mut line, "span_id", &correlation.span_id, |out, value| {
        out.push_str(value);
    });
    line
}

/// The line of `record` in `format`, with no newline. Pure but for the
/// read of the process id.
pub fn render(format: LogFormat, record: &LogRecord) -> String {
    match format {
        LogFormat::Text => render_text(record),
        LogFormat::Json => render_json(record.line(), std::process::id()),
    }
}

fn known_correlation_field(name: &str) -> Option<&'static str> {
    CORRELATION_FIELDS
        .iter()
        .copied()
        .find(|known| *known == name)
}

/// What a field of an event holds, before it is read as a correlation field.
#[derive(Default)]
struct EventFields {
    message: String,
    correlation_texts: Vec<(&'static str, FieldForm)>,
}

impl Visit for EventFields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let name = field.name();
        if name == "message" {
            self.message.clear();
            // A write to a String never fails.
            let _written = write!(self.message, "{value:?}");
            return;
        }
        if let Some(known) = known_correlation_field(name) {
            let mut text = String::new();
            let _written = write!(text, "{value:?}");
            self.correlation_texts.push((known, FieldForm::Text(text)));
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        let name = field.name();
        if name == "message" {
            self.message.clear();
            self.message.push_str(value);
            return;
        }
        if let Some(known) = known_correlation_field(name) {
            self.correlation_texts
                .push((known, FieldForm::Text(value.to_owned())));
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        let name = field.name();
        if name == "message" {
            self.message.clear();
            let _written = write!(self.message, "{value}");
            return;
        }
        if let Some(known) = known_correlation_field(name) {
            self.correlation_texts
                .push((known, FieldForm::Signed(value)));
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        let name = field.name();
        if name == "message" {
            self.message.clear();
            let _written = write!(self.message, "{value}");
            return;
        }
        if let Some(known) = known_correlation_field(name) {
            self.correlation_texts
                .push((known, FieldForm::Unsigned(value)));
        }
    }
}

impl EventFields {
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
    let correlation = fields.correlation();
    LogRecord {
        at: Utc::now(),
        level: LogLevel::of(metadata.level()),
        logger: logger_name(metadata.target())
            .map(str::to_owned)
            .unwrap_or_else(|| metadata.target().to_owned()),
        message: fields.message,
        correlation,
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
        if write_line(&mut *writer, line).is_err() {
            let _before = self.not_written.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

#[cfg(test)]
mod allocation_tests {
    use chrono::SecondsFormat;
    use tracing::subscriber::with_default;

    use super::*;

    #[test]
    fn render_json_and_text_allocate_single_buffer() {
        let at = DateTime::parse_from_rfc3339("2026-11-17T13:59:14.500123+00:00")
            .expect("valid rfc3339")
            .with_timezone(&Utc);
        let mut ts = String::new();
        push_rfc3339_micros(&mut ts, at);
        assert_eq!(ts, at.to_rfc3339_opts(SecondsFormat::Micros, false));

        let record = LogRecord {
            at,
            level: LogLevel::Info,
            logger: "perennial.worker".to_owned(),
            message: "claimed \"batch\"\nline2".to_owned(),
            correlation: Correlation {
                attempt: Correlated::Present(2),
                step_seq: Correlated::Present(7),
                ..Correlation::none()
            },
        };

        let before =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        let line = render_json(record.line(), 12345);
        let after =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        assert!(
            after - before <= 2,
            "render_json allocated {} blocks (expected <= 2)",
            after - before
        );
        let parsed: serde_json::Value = serde_json::from_str(&line).expect("valid json");
        assert_eq!(parsed["ts"], ts);
        assert_eq!(parsed["message"], "claimed \"batch\"\nline2");
        assert_eq!(parsed["process"], 12345);
        assert_eq!(parsed["attempt"], 2);
        assert_eq!(parsed["step_seq"], 7);
        assert!(parsed["exc"].is_null());

        let before_txt =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        let text_line = render_text(&record);
        let after_txt =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        assert!(
            after_txt - before_txt <= 2,
            "render_text allocated {} blocks (expected <= 2)",
            after_txt - before_txt
        );
        assert!(text_line.contains("attempt=2"));
    }

    struct CountEventFields(std::sync::Arc<std::sync::atomic::AtomicUsize>);

    impl Subscriber for CountEventFields {
        fn enabled(&self, _m: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _a: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _s: &Id, _v: &Record<'_>) {}
        fn record_follows_from(&self, _s: &Id, _f: &Id) {}
        fn event(&self, event: &Event<'_>) {
            let mut fields = EventFields::default();
            let before =
                perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
            event.record(&mut fields);
            let after =
                perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
            self.0.store(after - before, Ordering::Relaxed);
        }
        fn enter(&self, _s: &Id) {}
        fn exit(&self, _s: &Id) {}
    }

    #[test]
    fn ignored_event_fields_do_not_format_or_allocate() {
        let allocs = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(usize::MAX));
        with_default(CountEventFields(std::sync::Arc::clone(&allocs)), || {
            tracing::info!(
                target: "perennial.worker",
                ignored_a = ?"expensive debug",
                ignored_b = "not a correlation field",
                ignored_c = 42_i64,
                ""
            );
        });
        assert_eq!(allocs.load(Ordering::Relaxed), 0);
    }
}
