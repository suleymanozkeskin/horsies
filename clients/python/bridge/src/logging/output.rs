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
//!   filters do not apply to them. The effective level of each `horsies.*`
//!   logger still decides which records are written.

use std::sync::atomic::{AtomicBool, Ordering};

use chrono::{DateTime, Utc};
use horsies_core::client::LogFormat;
use horsies_core::telemetry::logs::{render_json, Correlation, FieldForm, LogRecord};

use super::{CoreLogRecord, RecordLevel};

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

/// The JSON line of `record`, written by the process `process`, with no
/// newline: the line of the core ([`render_json`]), with the name of the
/// Python logger of the record as `logger`. An id field holds the text form
/// of the API of its id. Pure.
pub fn json_line(record: &CoreLogRecord, process: u32) -> String {
    let forms: Vec<(&'static str, FieldForm)> = record
        .fields
        .iter()
        .map(|field| (field.name, field.value.form()))
        .collect();
    let line = LogRecord {
        at: DateTime::<Utc>::from(record.created),
        level: record.level.line_level(),
        logger: record.logger.python_name().to_owned(),
        message: record.message.clone(),
        correlation: Correlation::of_fields(forms.iter().map(|(name, form)| (*name, form))),
    };
    render_json(&line, process)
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
/// record and the line of a WARNING record of `horsies.bridge` with the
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

    use horsies_core::telemetry::logs::JSON_KEYS;
    use horsies_core::text_forms::{TaskRunIdText, WorkerIdText};
    use uuid::Uuid;

    use super::*;
    use crate::logging::names::LoggerName;
    use crate::logging::{FieldValue, RecordField};

    fn task_run() -> Uuid {
        Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0002)
    }

    /// An INFO record of `horsies.worker` with `fields`, at a fixed time.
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
        assert_eq!(value["logger"], "horsies.worker");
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
            "horsies.worker Info attempt ended bound=10"
        );
        let value = json_of(&stderr_line(RecordOutput::JsonLines, &record));
        assert_eq!(value["message"], "attempt ended");
    }

    #[test]
    fn a_json_spill_is_the_line_of_the_record_then_the_line_of_the_counts() {
        let record = record_with(Vec::new());
        let counts = "horsies log channel full or closed; dropped DEBUG/INFO records: 2, \
                      WARNING/ERROR records written to stderr: 1"
            .to_owned();
        let text = spill_text(RecordOutput::JsonLines, &record, counts.clone());
        let lines: Vec<serde_json::Value> = text.lines().map(json_of).collect();
        assert_eq!(lines.len(), 2, "{text}");
        assert_eq!(lines[0]["message"], "attempt ended");
        assert_eq!(lines[1]["level"], "WARNING");
        assert_eq!(lines[1]["logger"], "horsies.bridge");
        assert_eq!(lines[1]["message"], counts.as_str());
        assert_eq!(
            spill_text(RecordOutput::PythonLogging, &record, counts.clone()),
            format!("horsies.worker Info attempt ended ({counts})")
        );
    }

    #[test]
    fn f_c10_json_line_avoids_intermediate_forms_vec_and_clones() {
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
        // Expected at most 2 allocs (final JSON String); currently allocates forms Vec + logger.to_owned() + message.clone() + render_json.
        assert!(
            stats.allocs <= 2,
            "F-C10: json_line made {} Rust heap allocations ({} bytes) for 1 log line",
            stats.allocs,
            stats.bytes
        );
    }
}
