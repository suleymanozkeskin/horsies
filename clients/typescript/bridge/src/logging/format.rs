//! The format of the stderr lines of the core log records of this process:
//! one line of text per record (the default), or one JSON object per line.
//!
//! - The package sets the format of the app (`PerennialConfig.logFormat`) in
//!   the worker, the scheduler, `check` and each worker child
//!   (`setLogFormat`). A change applies to the lines of later writes.
//! - The format applies to every line that the bridge writes to stderr for a
//!   record: the default stderr sink, a batch that the JavaScript sink did
//!   not take, and a record that cannot enter the channel. A JavaScript sink
//!   gets the records, not the lines, so the format does not apply to it.
//! - A JSON line is the core line of the core renderer ([`json_line`]): the
//!   keys of the core in their order, the API text form of each id, and the
//!   same keys in every record.

use std::sync::atomic::{AtomicU8, Ordering};

use chrono::{DateTime, Utc};
use napi_derive::napi;
use perennial_core::client::LogFormat;
use perennial_core::telemetry::logs::{render_json, Correlation, FieldForm, LineRecord};

use super::bridge::CoreLogRecord;
use super::levels::RecordLevel;
use crate::call::guard::sync_call;
use crate::call::thrown::Envelope;

/// The format of the stderr lines of the core log records.
#[napi(string_enum = "camelCase")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogFormatKind {
    /// One line of text per record: the time, the level, the logger, the
    /// message and each field as ` name=value` (`CoreLogRecord::stderr_line`).
    TextLogs,
    /// One JSON object per line, with the keys of [`json_line`].
    JsonLogs,
}

/// The stored code of [`LogFormatKind::TextLogs`].
const TEXT_LOGS_CODE: u8 = 0;

/// The stored code of [`LogFormatKind::JsonLogs`].
const JSON_LOGS_CODE: u8 = 1;

impl LogFormatKind {
    const fn code(self) -> u8 {
        match self {
            Self::TextLogs => TEXT_LOGS_CODE,
            Self::JsonLogs => JSON_LOGS_CODE,
        }
    }

    /// The same format in the words of the core. Pure.
    pub const fn log_format(self) -> LogFormat {
        match self {
            Self::TextLogs => LogFormat::Text,
            Self::JsonLogs => LogFormat::Json,
        }
    }

    /// The format of a stored code. Only [`Self::code`] stores a code, so
    /// another value is a defect of this module.
    fn of_code(code: u8) -> Self {
        match code {
            TEXT_LOGS_CODE => Self::TextLogs,
            JSON_LOGS_CODE => Self::JsonLogs,
            other => panic!("the stored log format code {other} is not a code of LogFormatKind"),
        }
    }
}

/// The format of this process. Text until the package sets another.
static FORMAT: AtomicU8 = AtomicU8::new(TEXT_LOGS_CODE);

/// Set the format of the stderr lines of later core log records. Starts
/// nothing.
#[napi(ts_return_type = "NativeEnvelope<undefined>")]
pub fn set_log_format(format: LogFormatKind) -> Envelope<()> {
    sync_call("set_log_format", move || {
        store_format(format);
        Envelope::Value(())
    })
}

fn store_format(format: LogFormatKind) {
    FORMAT.store(format.code(), Ordering::SeqCst);
}

/// The format of this process now.
pub fn current_format() -> LogFormatKind {
    LogFormatKind::of_code(FORMAT.load(Ordering::SeqCst))
}

/// The stderr line of `record` in the format of this process, with no
/// newline.
pub fn record_line(record: &CoreLogRecord) -> String {
    line_in(current_format(), record)
}

/// The stderr line of `record` in `format`, with no newline. Pure but for
/// the read of the process id.
pub fn line_in(format: LogFormatKind, record: &CoreLogRecord) -> String {
    match format {
        LogFormatKind::TextLogs => record.stderr_line(),
        LogFormatKind::JsonLogs => json_line(record, std::process::id()),
    }
}

/// The stderr text of a notice of the bridge that is no core record (for
/// example, why a batch goes to stderr) in `format`, with no newline:
/// the text as it is, or in the JSON format the line of a WARNING record of
/// the bridge logger with the text as its message. Pure but for the clock,
/// the thread name and the process id.
pub fn notice_line_in(format: LogFormatKind, text: String) -> String {
    match format {
        LogFormatKind::TextLogs => text,
        LogFormatKind::JsonLogs => json_line(
            &CoreLogRecord::bridge(RecordLevel::Warning, text),
            std::process::id(),
        ),
    }
}

/// The stderr text of a record that cannot enter the channel, with the drop
/// counts `counts`, in `format`, with no newline: in the text format one line
/// with the counts after the record, in the JSON format the line of the
/// record and then the notice line of the counts. Pure but for the clock,
/// the thread name and the process id.
pub fn spill_text(format: LogFormatKind, record: &CoreLogRecord, counts: String) -> String {
    match format {
        LogFormatKind::TextLogs => format!("{} ({counts})", record.stderr_line()),
        LogFormatKind::JsonLogs => format!(
            "{}\n{}",
            line_in(LogFormatKind::JsonLogs, record),
            notice_line_in(LogFormatKind::JsonLogs, counts)
        ),
    }
}

/// The JSON line of `record`, written by the process `process`, with no
/// newline: the line of the core ([`render_json`]) with the logger name of
/// the record and the API text form of each id field. Pure.
pub fn json_line(record: &CoreLogRecord, process: u32) -> String {
    let forms: Vec<(&'static str, FieldForm)> = record
        .fields
        .iter()
        .map(|field| (field.name, field.value.form()))
        .collect();
    let correlation = Correlation::of_fields(forms.iter().map(|(name, form)| (*name, form)));
    render_json(
        LineRecord {
            at: DateTime::<Utc>::from(record.created),
            level: record.level.line_level(),
            logger: record.logger.dotted_name(),
            message: &record.message,
            correlation: &correlation,
        },
        process,
    )
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use perennial_core::telemetry::logs::JSON_KEYS;
    use perennial_core::text_forms::{TaskRunIdText, WorkerIdText};
    use uuid::Uuid;

    use super::*;
    use crate::logging::bridge::{FieldValue, RecordField};
    use crate::logging::names::LoggerName;

    fn task_run() -> Uuid {
        Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0002)
    }

    fn record(message: &str, fields: Vec<RecordField>) -> CoreLogRecord {
        let mut record = CoreLogRecord::bridge(RecordLevel::Info, message.to_owned());
        record.logger = LoggerName::Worker;
        record.created = UNIX_EPOCH + Duration::from_micros(1_795_608_000_123_456);
        record.fields = fields;
        record
    }

    fn keys_of(line: &str) -> Vec<String> {
        let value: serde_json::Value = serde_json::from_str(line).expect("the line is JSON");
        value
            .as_object()
            .expect("the line is one object")
            .keys()
            .cloned()
            .collect()
    }

    /// A JSON line has the keys of the core, in their order, the Python
    /// logger name, the process id, the API text form of each id and null
    /// for an absent field and for `exc`.
    #[test]
    fn a_json_line_has_the_keys_and_the_value_forms_of_the_line_of_the_core() {
        let fields = vec![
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
        ];
        let line = json_line(&record("attempt ended", fields), 4242);
        let value: serde_json::Value = serde_json::from_str(&line).expect("the line is JSON");
        assert_eq!(keys_of(&line), JSON_KEYS.map(str::to_owned).to_vec());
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
    fn a_record_with_no_context_field_has_every_key_with_null_context_values() {
        let line = json_line(&record("worker ready", Vec::new()), 4242);
        assert_eq!(
            line,
            r#"{"ts":"2026-11-25T12:00:00.123456+00:00","level":"INFO","logger":"perennial.worker","message":"worker ready","process":4242,"workflow_run_id":null,"step_seq":null,"wake_up_generation":null,"task_run_id":null,"attempt":null,"worker_id":null,"trace_id":null,"span_id":null,"exc":null}"#
        );
    }

    #[test]
    fn a_flag_and_a_float_are_text_and_another_field_has_no_key() {
        let fields = vec![
            RecordField {
                name: "trace_id",
                value: FieldValue::Bool(false),
            },
            RecordField {
                name: "span_id",
                value: FieldValue::Float(1.5),
            },
            RecordField {
                name: "settlement",
                value: FieldValue::Text("held".to_owned()),
            },
        ];
        let value: serde_json::Value =
            serde_json::from_str(&json_line(&record("m", fields), 1)).expect("the line is JSON");
        assert_eq!(value["trace_id"], "false");
        assert_eq!(value["span_id"], "1.5");
        assert_eq!(
            keys_of(&json_line(&record("m", Vec::new()), 1)),
            JSON_KEYS.map(str::to_owned).to_vec()
        );
    }

    #[test]
    fn the_line_is_one_line_and_keeps_its_text() {
        let line = json_line(&record("caf\u{e9}\nnext", Vec::new()), 1);
        assert!(!line.contains('\n'), "{line}");
        let value: serde_json::Value = serde_json::from_str(&line).expect("the line is JSON");
        assert_eq!(value["message"], "caf\u{e9}\nnext");
    }

    #[test]
    fn each_format_writes_its_line_and_the_text_format_is_the_default() {
        assert_eq!(
            LogFormatKind::of_code(TEXT_LOGS_CODE),
            LogFormatKind::TextLogs
        );
        let logged = record("worker ready", Vec::new());
        assert_eq!(
            line_in(LogFormatKind::TextLogs, &logged),
            logged.stderr_line()
        );
        assert_eq!(
            keys_of(&line_in(LogFormatKind::JsonLogs, &logged)),
            JSON_KEYS.map(str::to_owned).to_vec()
        );
    }

    #[test]
    fn a_json_notice_is_a_warning_record_of_the_bridge_and_a_text_notice_is_the_text() {
        let text = "perennial: 3 log records go to stderr: the JavaScript sink threw".to_owned();
        assert_eq!(notice_line_in(LogFormatKind::TextLogs, text.clone()), text);
        let value: serde_json::Value =
            serde_json::from_str(&notice_line_in(LogFormatKind::JsonLogs, text.clone()))
                .expect("the notice is JSON");
        assert_eq!(value["level"], "WARNING");
        assert_eq!(value["logger"], "perennial.bridge");
        assert_eq!(value["message"], text.as_str());
        assert_eq!(
            value
                .as_object()
                .map(|object| object.keys().cloned().collect::<Vec<_>>()),
            Some(JSON_KEYS.map(str::to_owned).to_vec())
        );
    }

    #[test]
    fn a_json_spill_is_the_record_line_then_the_notice_line_of_the_counts() {
        let logged = record("worker ready", Vec::new());
        let counts = "Perennial log channel full or closed; dropped TRACE/DEBUG/INFO records: 2, \
                      WARNING/ERROR records written to stderr: 1"
            .to_owned();
        let text = spill_text(LogFormatKind::JsonLogs, &logged, counts.clone());
        let lines: Vec<serde_json::Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).expect("each spill line is JSON"))
            .collect();
        assert_eq!(lines.len(), 2, "{text}");
        assert_eq!(lines[0]["message"], "worker ready");
        assert_eq!(lines[0]["logger"], "perennial.worker");
        assert_eq!(lines[1]["level"], "WARNING");
        assert_eq!(lines[1]["logger"], "perennial.bridge");
        assert_eq!(lines[1]["message"], counts.as_str());
        assert_eq!(
            spill_text(LogFormatKind::TextLogs, &logged, counts.clone()),
            format!("{} ({counts})", logged.stderr_line())
        );
    }

    #[test]
    fn a_stored_format_reads_back() {
        for format in [LogFormatKind::JsonLogs, LogFormatKind::TextLogs] {
            assert_eq!(LogFormatKind::of_code(format.code()), format);
        }
    }
}
