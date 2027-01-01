//! Where the core records of this process go: Python `logging`, or JSON
//! lines on stderr.
//!
//! - The app chooses with `Telemetry.logs`. A worker sets the output when it
//!   serves, and a worker child when it starts. Every other process keeps
//!   the default, Python `logging`.
//! - [`RecordOutput::PythonLogging`] (`TEXT`): each record goes to Python
//!   `logging`; its handlers format and write the record.
//! - [`RecordOutput::JsonLines`] (`JSON`): each record is one JSON line on
//!   stderr ([`json_line`]), with the keys and the value forms of the lines
//!   of the Rust client, and the name of the Python logger as `logger`.
//!   Python `logging` gets no core record, so its handlers, formatters and
//!   filters do not apply to them. The effective level of each `perennial.*`
//!   logger still decides which records are written.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};

use chrono::{DateTime, Datelike as _, Timelike as _, Utc};
use perennial_core::client::LogFormat;
use perennial_core::telemetry::logs::{Correlated, Correlation, FieldForm};

use super::{CoreLogRecord, RecordLevel, MAX_RECORD_FIELDS};

/// Where the forwarder hands the core records of this process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordOutput {
    /// Each record goes to Python `logging` (`Telemetry.logs` `TEXT`).
    PythonLogging,
    /// Each record is one JSON line on stderr (`Telemetry.logs` `JSON`).
    JsonLines,
}

impl RecordOutput {
    /// The output of the log format that an app chose. Pure.
    pub const fn of_format(format: LogFormat) -> Self {
        match format {
            LogFormat::Text => Self::PythonLogging,
            LogFormat::Json => Self::JsonLines,
        }
    }

    /// Whether the output is JSON lines: the stored form of the output.
    const fn is_json_lines(self) -> bool {
        match self {
            Self::PythonLogging => false,
            Self::JsonLines => true,
        }
    }
}

/// The output of this process, stored as [`RecordOutput::is_json_lines`].
/// Python `logging` until a serve sets another output.
static JSON_LINES: AtomicBool = AtomicBool::new(false);

/// Send the core records of this process to `output`, from the next batch
/// of the forwarder on.
pub fn set_record_output(output: RecordOutput) {
    JSON_LINES.store(output.is_json_lines(), Ordering::SeqCst);
}

/// Where the core records of this process go now.
pub fn record_output() -> RecordOutput {
    match JSON_LINES.load(Ordering::SeqCst) {
        false => RecordOutput::PythonLogging,
        true => RecordOutput::JsonLines,
    }
}

fn is_correlation_field(name: &str) -> bool {
    matches!(
        name,
        "workflow_run_id"
            | "step_seq"
            | "wake_up_generation"
            | "task_run_id"
            | "attempt"
            | "worker_id"
            | "trace_id"
            | "span_id"
    )
}

fn push_json_string(out: &mut String, text: &str) {
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn push_correlated_i64(out: &mut String, field: &Correlated<i64>) {
    match field {
        Correlated::Absent => out.push_str("null"),
        Correlated::Present(value) => {
            let _ = write!(out, "{value}");
        }
        Correlated::Unreadable(text) => push_json_string(out, text),
    }
}

fn push_correlated_str(out: &mut String, field: &Correlated<String>) {
    match field {
        Correlated::Absent => out.push_str("null"),
        Correlated::Present(value) => push_json_string(out, value),
        Correlated::Unreadable(text) => push_json_string(out, text),
    }
}

/// The JSON line of `record`, written by the process `process`, with no
/// newline: the line of the core ([`render_json`]), with the name of the
/// Python logger of the record as `logger`. An id field holds the text form
/// of the API of its id. It writes the line itself, with no core
/// `LogRecord` to build; the tests compare its bytes with those of
/// `render_json`. Pure.
pub fn json_line(record: &CoreLogRecord, process: u32) -> String {
    let mut forms: [Option<(&'static str, FieldForm)>; MAX_RECORD_FIELDS] =
        [const { None }; MAX_RECORD_FIELDS];
    let mut form_count = 0usize;
    for field in &record.fields {
        if is_correlation_field(field.name) && form_count < MAX_RECORD_FIELDS {
            forms[form_count] = Some((field.name, field.value.form()));
            form_count += 1;
        }
    }
    let correlation = Correlation::of_fields(
        forms[..form_count]
            .iter()
            .filter_map(|slot| slot.as_ref().map(|(name, form)| (*name, form))),
    );
    let mut line = String::with_capacity(512);
    line.push_str("{\"ts\":\"");
    let at = DateTime::<Utc>::from(record.created);
    let _ = write!(
        line,
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}+00:00",
        at.year(),
        at.month(),
        at.day(),
        at.hour(),
        at.minute(),
        at.second(),
        at.timestamp_subsec_micros(),
    );
    line.push_str("\",\"level\":");
    push_json_string(&mut line, record.level.line_level().text());
    line.push_str(",\"logger\":");
    push_json_string(&mut line, record.logger.python_name());
    line.push_str(",\"message\":");
    push_json_string(&mut line, &record.message);
    line.push_str(",\"process\":");
    let _ = write!(line, "{process}");
    line.push_str(",\"workflow_run_id\":");
    match &correlation.workflow_run_id {
        Correlated::Absent => line.push_str("null"),
        Correlated::Present(id) => match id.to_text() {
            Ok(text) => push_json_string(&mut line, &text),
            Err(_) => push_json_string(&mut line, &id.0.to_string()),
        },
        Correlated::Unreadable(text) => push_json_string(&mut line, text),
    }
    line.push_str(",\"step_seq\":");
    push_correlated_i64(&mut line, &correlation.step_seq);
    line.push_str(",\"wake_up_generation\":");
    push_correlated_i64(&mut line, &correlation.wake_up_generation);
    line.push_str(",\"task_run_id\":");
    match &correlation.task_run_id {
        Correlated::Absent => line.push_str("null"),
        Correlated::Present(id) => match id.to_text() {
            Ok(text) => push_json_string(&mut line, &text),
            Err(_) => push_json_string(&mut line, &id.0.to_string()),
        },
        Correlated::Unreadable(text) => push_json_string(&mut line, text),
    }
    line.push_str(",\"attempt\":");
    push_correlated_i64(&mut line, &correlation.attempt);
    line.push_str(",\"worker_id\":");
    match &correlation.worker_id {
        Correlated::Absent => line.push_str("null"),
        Correlated::Present(id) => match id.to_text() {
            Ok(text) => push_json_string(&mut line, &text),
            Err(_) => {
                let _ = write!(line, "\"{}\"", id.0);
            }
        },
        Correlated::Unreadable(text) => push_json_string(&mut line, text),
    }
    line.push_str(",\"trace_id\":");
    push_correlated_str(&mut line, &correlation.trace_id);
    line.push_str(",\"span_id\":");
    push_correlated_str(&mut line, &correlation.span_id);
    line.push_str(",\"exc\":null}");
    line
}

/// The stderr line of a record that does not reach its output in the
/// forwarder, with no newline: for Python `logging`, the logger, the level,
/// the message and each field as ` name=value`; for JSON lines, its JSON
/// line. Pure but for the read of the process id.
pub fn stderr_line(output: RecordOutput, record: &CoreLogRecord) -> String {
    match output {
        RecordOutput::PythonLogging => format!(
            "{} {:?} {}{}",
            record.logger.python_name(),
            record.level,
            record.message,
            record.fields_text()
        ),
        RecordOutput::JsonLines => json_line(record, std::process::id()),
    }
}

/// The stderr text of a record that cannot enter the channel, with the text
/// `counts` of the lost records, with no newline: for Python `logging`, one
/// line with the counts after the record; for JSON lines, the line of the
/// record and the line of a WARNING record of `perennial.bridge` with the
/// counts. Pure but for the clock, the thread name and the process id.
pub fn spill_text(output: RecordOutput, record: &CoreLogRecord, counts: String) -> String {
    match output {
        RecordOutput::PythonLogging => format!("{} ({counts})", stderr_line(output, record)),
        RecordOutput::JsonLines => format!(
            "{}\n{}",
            stderr_line(output, record),
            stderr_line(output, &CoreLogRecord::bridge(RecordLevel::Warning, counts))
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use perennial_core::telemetry::logs::{render_json, LogRecord, JSON_KEYS};
    use perennial_core::text_forms::{TaskRunIdText, WorkerIdText};
    use uuid::Uuid;

    use super::*;
    use crate::logging::names::LoggerName;
    use crate::logging::{FieldValue, RecordField};

    fn task_run() -> Uuid {
        Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0002)
    }

    /// An INFO record of `perennial.worker` with `fields`, at a fixed time.
    fn record_with(fields: Vec<RecordField>) -> CoreLogRecord {
        let mut record = CoreLogRecord::bridge(RecordLevel::Info, "attempt ended".to_owned());
        record.logger = LoggerName::Worker;
        record.created = UNIX_EPOCH + Duration::from_micros(1_795_608_000_123_456);
        record.fields = fields;
        record
    }

    fn json_of(line: &str) -> serde_json::Value {
        serde_json::from_str(line).expect("the line is JSON")
    }

    /// The JSON line of a Python process has the keys of the line of the
    /// core, in their order, with the value forms of the core: the time in
    /// UTC with microseconds, the level name, the Python logger, the process
    /// id, the id fields in the text form of the API, `null` for an absent
    /// field and for `exc`.
    #[test]
    fn a_json_line_has_the_keys_and_the_value_forms_of_the_line_of_the_core() {
        let record = record_with(vec![
            RecordField {
                name: "task_run_id",
                value: FieldValue::Text(task_run().to_string()),
            },
            RecordField {
                name: "attempt",
                value: FieldValue::Unsigned(2),
            },
            RecordField {
                name: "worker_id",
                value: FieldValue::Signed(3),
            },
            RecordField {
                name: "settlement",
                value: FieldValue::Text("held".to_owned()),
            },
        ]);
        let line = json_line(&record, 4242);
        let value = json_of(&line);
        let keys: Vec<&str> = value
            .as_object()
            .expect("one object")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(keys, JSON_KEYS);
        assert_eq!(value["ts"], "2026-11-25T12:00:00.123456+00:00");
        assert_eq!(value["level"], "INFO");
        assert_eq!(value["logger"], "perennial.worker");
        assert_eq!(value["message"], "attempt ended");
        assert_eq!(value["process"], 4242);
        assert_eq!(
            value["task_run_id"],
            TaskRunIdText(task_run())
                .to_text()
                .expect("a task run id has a text form")
        );
        assert_eq!(value["attempt"], 2);
        assert_eq!(
            value["worker_id"],
            WorkerIdText(3)
                .to_text()
                .expect("a worker id has a text form")
        );
        assert_eq!(value["workflow_run_id"], serde_json::Value::Null);
        assert_eq!(value["exc"], serde_json::Value::Null);
        assert!(!line.contains("held"), "{line}");
    }

    #[test]
    fn the_output_follows_the_log_format_of_the_app() {
        assert_eq!(
            RecordOutput::of_format(LogFormat::Text),
            RecordOutput::PythonLogging
        );
        assert_eq!(
            RecordOutput::of_format(LogFormat::Json),
            RecordOutput::JsonLines
        );
    }

    #[test]
    fn a_stderr_line_is_the_text_form_or_the_json_line_of_the_output() {
        let record = record_with(vec![RecordField {
            name: "bound",
            value: FieldValue::Unsigned(10),
        }]);
        assert_eq!(
            stderr_line(RecordOutput::PythonLogging, &record),
            "perennial.worker Info attempt ended bound=10"
        );
        let value = json_of(&stderr_line(RecordOutput::JsonLines, &record));
        assert_eq!(value["message"], "attempt ended");
    }

    #[test]
    fn a_json_spill_is_the_line_of_the_record_then_the_line_of_the_counts() {
        let record = record_with(Vec::new());
        let counts = "Perennial log channel full or closed; dropped DEBUG/INFO records: 2, \
                      WARNING/ERROR records written to stderr: 1"
            .to_owned();
        let text = spill_text(RecordOutput::JsonLines, &record, counts.clone());
        let lines: Vec<serde_json::Value> = text.lines().map(json_of).collect();
        assert_eq!(lines.len(), 2, "{text}");
        assert_eq!(lines[0]["message"], "attempt ended");
        assert_eq!(lines[1]["level"], "WARNING");
        assert_eq!(lines[1]["logger"], "perennial.bridge");
        assert_eq!(lines[1]["message"], counts.as_str());
        assert_eq!(
            spill_text(RecordOutput::PythonLogging, &record, counts.clone()),
            format!("perennial.worker Info attempt ended ({counts})")
        );
    }

    #[test]
    fn json_line_avoids_intermediate_forms_vec_and_clones() {
        let record = record_with(vec![
            RecordField {
                name: "attempt",
                value: FieldValue::Unsigned(2),
            },
            RecordField {
                name: "queue",
                value: FieldValue::Text("default".to_owned()),
            },
        ]);
        let (line, stats) = crate::efficiency_counts::measure_allocs(|| json_line(&record, 1234));
        assert!(line.contains("attempt ended"));
        // At most 2: the line, and one growth of it past its first capacity.
        assert!(
            stats.allocs <= 2,
            "json_line made {} Rust heap allocations ({} bytes) for 1 log line",
            stats.allocs,
            stats.bytes
        );
    }

    /// The keys of the line of the core that come from the record itself, not
    /// from a field of it.
    const KEYS_OF_THE_RECORD: [&str; 6] = ["ts", "level", "logger", "message", "process", "exc"];

    /// The line of the core for `record`: `render_json` of the core
    /// `LogRecord` with every field of the record, as `json_line` wrote it
    /// before it wrote the line itself. `json_line` writes the same bytes.
    fn line_of_the_core(record: &CoreLogRecord, process: u32) -> String {
        let forms: Vec<(&'static str, FieldForm)> = record
            .fields
            .iter()
            .map(|field| (field.name, field.value.form()))
            .collect();
        let core_record = LogRecord {
            at: DateTime::<Utc>::from(record.created),
            level: record.level.line_level(),
            logger: record.logger.python_name().to_owned(),
            message: record.message.clone(),
            correlation: Correlation::of_fields(forms.iter().map(|(name, form)| (*name, form))),
        };
        render_json(&core_record, process)
    }

    /// A value of the field `name` that the line of the core reads: an id for
    /// an id field, a number for a number field, and a text for any other key
    /// (a key that the core adds to its line later).
    fn readable_value(name: &str) -> FieldValue {
        match name {
            "workflow_run_id" => FieldValue::Text(
                Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0001).to_string(),
            ),
            "task_run_id" => FieldValue::Text(task_run().to_string()),
            "worker_id" => FieldValue::Signed(3),
            "step_seq" => FieldValue::Signed(12),
            "wake_up_generation" => FieldValue::Unsigned(2),
            "attempt" => FieldValue::Unsigned(1),
            other => FieldValue::Text(format!("{other} of the core")),
        }
    }

    /// With a field for every key of the line of the core, `json_line` writes
    /// the bytes of the line of the core, for every level and every logger. A
    /// key that the core adds to its line gets a field here too.
    #[test]
    fn a_json_line_is_the_line_of_the_core_with_every_field() {
        let fields: Vec<RecordField> = JSON_KEYS
            .iter()
            .filter(|key| !KEYS_OF_THE_RECORD.contains(key))
            .map(|&name| RecordField {
                name,
                value: readable_value(name),
            })
            .chain([RecordField {
                name: "queue",
                value: FieldValue::Text("default".to_owned()),
            }])
            .collect();
        let levels = [
            RecordLevel::Trace,
            RecordLevel::Debug,
            RecordLevel::Info,
            RecordLevel::Warning,
            RecordLevel::Error,
        ];
        for level in levels {
            for logger in LoggerName::ALL {
                let mut record = record_with(fields.clone());
                record.level = level;
                record.logger = logger;
                assert_eq!(
                    json_line(&record, 4242),
                    line_of_the_core(&record, 4242),
                    "{level:?} {logger:?}"
                );
            }
        }
    }

    /// A text with quotes, backslashes, every control character, DEL and
    /// characters past ASCII is escaped as the line of the core escapes it, in
    /// the message and in the text fields of the line.
    #[test]
    fn a_json_line_escapes_a_text_as_the_line_of_the_core() {
        let mut text: String = (0u8..0x20).map(char::from).collect();
        text.push_str("\"quoted\" back\\slash /slash \u{7f} \u{e9} \u{1d11e} \u{2028}");
        let mut record = record_with(vec![
            RecordField {
                name: "trace_id",
                value: FieldValue::Text(text.clone()),
            },
            RecordField {
                name: "span_id",
                value: FieldValue::Text(text.clone()),
            },
        ]);
        record.message = text;
        assert_eq!(json_line(&record, 1), line_of_the_core(&record, 1));
    }

    /// A field with the `Debug` text of a nested value, a number past the
    /// range of its form, a value of the wrong kind and a second field of one
    /// name are written as the line of the core writes them.
    #[test]
    fn a_json_line_writes_a_nested_or_unreadable_field_as_the_line_of_the_core() {
        let nested = "Some(Step { seq: 3, names: [\"a\\\"b\", \"c\\\\d\"], at: None })";
        let text = |value: &str| FieldValue::Text(value.to_owned());
        let record = record_with(vec![
            RecordField {
                name: "step_seq",
                value: text(nested),
            },
            RecordField {
                name: "task_run_id",
                value: text(nested),
            },
            RecordField {
                name: "worker_id",
                value: text(nested),
            },
            RecordField {
                name: "attempt",
                value: FieldValue::Unsigned(u128::MAX),
            },
            RecordField {
                name: "wake_up_generation",
                value: FieldValue::Signed(i128::MIN),
            },
            RecordField {
                name: "workflow_run_id",
                value: FieldValue::Bool(true),
            },
            RecordField {
                name: "attempt",
                value: FieldValue::Unsigned(5),
            },
            RecordField {
                name: "detail",
                value: text(nested),
            },
        ]);
        assert_eq!(json_line(&record, 7), line_of_the_core(&record, 7));
    }

    /// The time of the line has the form of the line of the core: before the
    /// epoch, at it, with no microseconds, with all six digits of them, and in
    /// the last second of the year 9999.
    #[test]
    fn a_json_line_writes_the_time_as_the_line_of_the_core() {
        let times = [
            UNIX_EPOCH - Duration::from_micros(1),
            UNIX_EPOCH,
            UNIX_EPOCH + Duration::from_micros(1_795_608_000_000_000),
            UNIX_EPOCH + Duration::from_micros(1_795_608_000_999_999),
            UNIX_EPOCH + Duration::from_micros(253_402_300_799_999_999),
        ];
        for created in times {
            let mut record = record_with(Vec::new());
            record.created = created;
            assert_eq!(
                json_line(&record, 1),
                line_of_the_core(&record, 1),
                "{created:?}"
            );
        }
    }
}
