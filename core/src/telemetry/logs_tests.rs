//! The log lines: both formats, the correlation fields, the subscriber.

use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use chrono::{TimeZone, Utc};
use tracing::Level;
use uuid::Uuid;

use super::logs::{
    install_global_stderr, logger_name, render_json, render_text, Correlated, Correlation,
    FieldForm, IdField, LogFormat, LogLevel, LogRecord, LogSubscriber, CORRELATION_FIELDS,
    JSON_KEYS,
};
use crate::core::id_texts::{TaskRunIdText, WorkerIdText, WorkflowRunIdText};

/// A writer that keeps its bytes where the test can read them.
#[derive(Clone, Default)]
pub(super) struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

impl SharedBuffer {
    pub(super) fn text(&self) -> String {
        let bytes = self.0.lock().expect("the buffer lock").clone();
        String::from_utf8(bytes).expect("the lines are UTF-8")
    }
}

impl Write for SharedBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .expect("the buffer lock")
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A writer that refuses every write.
struct RefusingWriter;

impl Write for RefusingWriter {
    fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
        Err(io::Error::other("the sink is closed"))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn run_id() -> Uuid {
    Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0001)
}

fn task_id() -> Uuid {
    Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0002)
}

/// The text form of the API of the workflow run [`run_id`].
fn run_id_text() -> String {
    WorkflowRunIdText(run_id())
        .to_text()
        .expect("a workflow run id has a text form")
}

/// The text form of the API of the task run [`task_id`].
fn task_id_text() -> String {
    TaskRunIdText(task_id())
        .to_text()
        .expect("a task run id has a text form")
}

/// The text form of the API of the worker id 3.
fn worker_text() -> String {
    WorkerIdText(3)
        .to_text()
        .expect("a worker id has a text form")
}

fn full_record() -> LogRecord {
    LogRecord {
        at: Utc.with_ymd_and_hms(2026, 12, 12, 9, 30, 0).unwrap(),
        level: LogLevel::Warning,
        logger: "perennial_core::worker".to_owned(),
        message: "the end was not written".to_owned(),
        correlation: Correlation {
            workflow_run_id: Correlated::Present(WorkflowRunIdText(run_id())),
            step_seq: Correlated::Present(4),
            wake_up_generation: Correlated::Present(7),
            task_run_id: Correlated::Present(TaskRunIdText(task_id())),
            attempt: Correlated::Present(2),
            worker_id: Correlated::Present(WorkerIdText(3)),
            trace_id: Correlated::Absent,
            span_id: Correlated::Absent,
        },
    }
}

fn json_of(line: &str) -> serde_json::Value {
    serde_json::from_str(line).expect("the line is JSON")
}

#[test]
fn a_json_line_has_the_same_keys_in_the_same_order_with_or_without_correlation() {
    let bare = LogRecord {
        correlation: Correlation::none(),
        ..full_record()
    };
    for record in [full_record(), bare] {
        let value = json_of(&render_json(&record, 4242));
        let keys: Vec<&str> = value
            .as_object()
            .expect("an object")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            [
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
            ]
        );
    }
}

#[test]
fn a_json_line_holds_each_correlation_field_with_its_value() {
    let value = json_of(&render_json(&full_record(), 4242));
    assert_eq!(value["workflow_run_id"], run_id_text());
    assert_eq!(value["step_seq"], 4);
    assert_eq!(value["wake_up_generation"], 7);
    assert_eq!(value["task_run_id"], task_id_text());
    assert_eq!(value["attempt"], 2);
    assert_eq!(value["worker_id"], worker_text());
    assert_eq!(value["trace_id"], serde_json::Value::Null);
    assert_eq!(value["level"], "WARNING");
    assert_eq!(value["process"], 4242);
    assert_eq!(value["ts"], "2026-12-12T09:30:00.000000+00:00");
    assert_eq!(value["exc"], serde_json::Value::Null);
}

#[test]
fn a_json_line_without_correlation_has_null_in_each_context_key() {
    let bare = LogRecord {
        correlation: Correlation::none(),
        ..full_record()
    };
    let value = json_of(&render_json(&bare, 4242));
    for key in [
        "workflow_run_id",
        "step_seq",
        "wake_up_generation",
        "task_run_id",
        "attempt",
        "worker_id",
        "trace_id",
        "span_id",
        "exc",
    ] {
        assert_eq!(value[key], serde_json::Value::Null, "{key}");
    }
}

#[test]
fn a_message_with_non_ascii_characters_reads_back_equal_in_the_json_line() {
    let message = "caf\u{e9} \u{1F600} \"q\"\n";
    let record = LogRecord {
        message: message.to_owned(),
        ..full_record()
    };
    let value = json_of(&render_json(&record, 1));
    assert_eq!(value["message"], message);
}

#[test]
fn a_text_line_shows_each_present_field_and_no_absent_one() {
    let line = render_text(&full_record());
    assert_eq!(
        line,
        format!(
            "2026-12-12T09:30:00.000000+00:00 WARNING perennial_core::worker the end was not \
             written workflow_run_id={} step_seq=4 wake_up_generation=7 task_run_id={} attempt=2 \
             worker_id={}",
            run_id_text(),
            task_id_text(),
            worker_text()
        )
    );
    let bare = render_text(&LogRecord {
        correlation: Correlation::none(),
        ..full_record()
    });
    assert!(bare.ends_with("the end was not written"), "{bare}");
}

#[test]
fn a_field_of_the_wrong_form_stays_visible_in_both_formats() {
    let record = LogRecord {
        correlation: Correlation {
            attempt: Correlated::Unreadable("two".to_owned()),
            ..Correlation::none()
        },
        ..full_record()
    };
    assert!(render_text(&record).ends_with(" attempt=two"));
    assert_eq!(json_of(&render_json(&record, 1))["attempt"], "two");
}

/// Runs `emit` under a subscriber of `format` and returns the lines.
fn lines_of(format: LogFormat, max_level: Level, emit: impl FnOnce()) -> Vec<String> {
    let buffer = SharedBuffer::default();
    let subscriber = LogSubscriber::new(format, max_level, buffer.clone());
    tracing::subscriber::with_default(subscriber, emit);
    buffer.text().lines().map(str::to_owned).collect()
}

#[test]
fn a_core_log_call_with_the_correlation_fields_gives_them_in_json_and_text() {
    let emit = || {
        tracing::warn!(
            workflow_run_id = %run_id(),
            step_seq = 4_i32,
            wake_up_generation = 7_i64,
            task_run_id = %task_id(),
            attempt = 2_i16,
            worker_id = 3_i32,
            trace_id = "4bf92f3577b34da6a3ce929d0e0e4736",
            span_id = "00f067aa0ba902b7",
            "the end of the attempt was not written ({})",
            "database closed"
        );
    };
    let json = lines_of(LogFormat::Json, Level::INFO, emit);
    assert_eq!(json.len(), 1);
    let value = json_of(&json[0]);
    assert_eq!(value["workflow_run_id"], run_id_text());
    assert_eq!(value["step_seq"], 4);
    assert_eq!(value["wake_up_generation"], 7);
    assert_eq!(value["task_run_id"], task_id_text());
    assert_eq!(value["attempt"], 2);
    assert_eq!(value["worker_id"], worker_text());
    assert_eq!(value["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
    assert_eq!(value["span_id"], "00f067aa0ba902b7");
    assert_eq!(
        value["message"],
        "the end of the attempt was not written (database closed)"
    );
    let text = lines_of(LogFormat::Text, Level::INFO, emit);
    assert_eq!(text.len(), 1);
    for name in [
        "workflow_run_id",
        "step_seq",
        "wake_up_generation",
        "task_run_id",
        "attempt",
        "worker_id",
        "trace_id",
        "span_id",
    ] {
        assert!(
            text[0].contains(&format!(" {name}=")),
            "{name}: {}",
            text[0]
        );
    }
}

#[test]
fn a_correlation_field_with_a_value_of_the_wrong_form_is_unreadable_not_dropped() {
    let lines = lines_of(LogFormat::Json, Level::INFO, || {
        tracing::info!(task_run_id = "not-an-id", attempt = "two", "a line");
    });
    let value = json_of(&lines[0]);
    assert_eq!(value["task_run_id"], "not-an-id");
    assert_eq!(value["attempt"], "two");
}

/// A log query by the id that a call result gives (`run.id.to_text()` in
/// each client) finds the lines of the run: a line shows each id field in
/// the text form of the API, in both formats, and the text reads back as the
/// id that the log call gave.
#[test]
fn a_line_shows_each_run_id_and_the_worker_id_in_the_text_form_of_the_api() {
    let emit = || {
        tracing::warn!(
            workflow_run_id = %run_id(),
            task_run_id = %task_id(),
            attempt = 1_i64,
            worker_id = 3_i32,
            "a write failed"
        );
    };
    let json = lines_of(LogFormat::Json, Level::INFO, emit);
    let value = json_of(&json[0]);
    let task_run = value["task_run_id"].as_str().expect("a task run id text");
    assert!(task_run.starts_with("tr_"), "{task_run}");
    assert_eq!(
        TaskRunIdText::parse(task_run).expect("the API text of a task run id"),
        TaskRunIdText(task_id())
    );
    let workflow_run = value["workflow_run_id"]
        .as_str()
        .expect("a workflow run id text");
    assert!(workflow_run.starts_with("wr_"), "{workflow_run}");
    assert_eq!(
        WorkflowRunIdText::parse(workflow_run).expect("the API text of a workflow run id"),
        WorkflowRunIdText(run_id())
    );
    let worker = value["worker_id"].as_str().expect("a worker id text");
    assert!(worker.starts_with("wk_"), "{worker}");
    assert_eq!(
        WorkerIdText::parse(worker).expect("the API text of a worker id"),
        WorkerIdText(3)
    );
    let text = lines_of(LogFormat::Text, Level::INFO, emit);
    assert!(
        text[0].ends_with(&format!(
            " workflow_run_id={} task_run_id={} attempt=1 worker_id={}",
            run_id_text(),
            task_id_text(),
            worker_text()
        )),
        "{}",
        text[0]
    );
    assert!(!text[0].contains(&task_id().to_string()), "{}", text[0]);
}

/// A log call that gives the id in its text form of the API names the same
/// id: the line shows the same text.
#[test]
fn an_id_given_in_its_text_form_of_the_api_reads_as_the_id() {
    let task_run = task_id_text();
    let lines = lines_of(LogFormat::Json, Level::INFO, || {
        tracing::info!(task_run_id = %task_run, worker_id = %worker_text(), "a line");
    });
    let value = json_of(&lines[0]);
    assert_eq!(value["task_run_id"], task_run);
    assert_eq!(value["worker_id"], worker_text());
    let task_form = FieldForm::Text(task_run.clone());
    let worker_form = FieldForm::Text(worker_text());
    let correlation =
        Correlation::of_fields([("task_run_id", &task_form), ("worker_id", &worker_form)]);
    assert_eq!(
        correlation.task_run_id,
        Correlated::Present(TaskRunIdText(task_id()))
    );
    assert_eq!(correlation.worker_id, Correlated::Present(WorkerIdText(3)));
}

/// An id field whose value names no id of its kind stays visible with the
/// text that the log call gave: a worker id outside the range of a worker id,
/// a workflow run id given to `task_run_id`, a run id given as a number.
#[test]
fn an_id_field_that_names_no_id_of_its_kind_is_unreadable_with_its_text() {
    let workflow_run = run_id_text();
    let lines = lines_of(LogFormat::Json, Level::INFO, || {
        tracing::info!(
            task_run_id = %workflow_run,
            workflow_run_id = 7_i64,
            worker_id = 4_294_967_296_i64,
            "a line"
        );
    });
    let value = json_of(&lines[0]);
    assert_eq!(value["task_run_id"], workflow_run);
    assert_eq!(value["workflow_run_id"], "7");
    assert_eq!(value["worker_id"], "4294967296");
}

#[test]
fn the_api_text_of_an_id_field_reads_each_form_that_a_log_call_gives() {
    let uuid_text = FieldForm::Text(task_id().to_string());
    assert_eq!(IdField::TaskRun.api_text(&uuid_text), Some(task_id_text()));
    assert_eq!(
        IdField::WorkflowRun.api_text(&FieldForm::Text(run_id().to_string())),
        Some(run_id_text())
    );
    assert_eq!(
        IdField::Worker.api_text(&FieldForm::Signed(3)),
        Some(worker_text())
    );
    assert_eq!(
        IdField::Worker.api_text(&FieldForm::Unsigned(3)),
        Some(worker_text())
    );
    assert_eq!(
        IdField::Worker.api_text(&FieldForm::Text("3".to_owned())),
        Some(worker_text())
    );
    assert_eq!(
        IdField::TaskRun.api_text(&FieldForm::Text(task_id_text())),
        Some(task_id_text())
    );
    assert_eq!(
        IdField::TaskRun.api_text(&FieldForm::Text(run_id_text())),
        None
    );
    assert_eq!(IdField::TaskRun.api_text(&FieldForm::Signed(3)), None);
    assert_eq!(
        IdField::Worker.api_text(&FieldForm::Unsigned(u64::MAX)),
        None
    );
    assert_eq!(IdField::of_name("task_run_id"), Some(IdField::TaskRun));
    assert_eq!(IdField::of_name("attempt"), None);
    for field in IdField::ALL {
        assert!(CORRELATION_FIELDS.contains(&field.name()), "{field:?}");
    }
}

#[test]
fn a_field_that_is_no_correlation_field_is_not_a_line_field() {
    let lines = lines_of(LogFormat::Json, Level::INFO, || {
        tracing::info!(secret_input = "payload text", "a line");
    });
    assert!(!lines[0].contains("payload text"), "{}", lines[0]);
}

#[test]
fn the_subscriber_writes_the_levels_that_it_admits_and_no_other() {
    let lines = lines_of(LogFormat::Text, Level::WARN, || {
        tracing::debug!("debug line");
        tracing::info!("info line");
        tracing::warn!("warn line");
        tracing::error!("error line");
    });
    assert_eq!(lines.len(), 2);
    assert!(lines[0].contains("WARNING"), "{}", lines[0]);
    assert!(lines[1].contains("ERROR"), "{}", lines[1]);
}

#[test]
fn a_sink_that_refuses_a_line_counts_it_and_does_not_fail_the_caller() {
    let subscriber = Arc::new(LogSubscriber::new(
        LogFormat::Text,
        Level::INFO,
        RefusingWriter,
    ));
    let dispatch = tracing::Dispatch::new(Arc::clone(&subscriber));
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::info!("one");
        tracing::info!("two");
    });
    assert_eq!(subscriber.lines_not_written(), 2);
}

#[test]
fn the_correlation_names_are_the_json_keys_of_the_line() {
    for name in CORRELATION_FIELDS {
        assert!(JSON_KEYS.contains(&name), "{name}");
    }
}

/// The Rust client's worker installs the process-global log subscriber so a
/// log line of the worker reaches standard error in the configured format.
/// The child process keeps the global subscriber out of the test process.
#[test]
fn the_global_subscriber_writes_info_lines_to_stderr_in_the_chosen_format() {
    const CHILD_ENV: &str = "PERENNIAL_TEST_GLOBAL_LOG_CHILD";
    const TEST_NAME: &str = "telemetry::logs_tests::the_global_subscriber_writes_info_lines_to_stderr_in_the_chosen_format";
    if std::env::var_os(CHILD_ENV).is_some() {
        assert!(install_global_stderr(LogFormat::Json));
        assert!(!install_global_stderr(LogFormat::Text));
        tracing::debug!("hidden line");
        tracing::info!("visible line");
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().expect("the test binary"))
        .env(CHILD_ENV, "1")
        .arg("--exact")
        .arg(TEST_NAME)
        .arg("--nocapture")
        .output()
        .expect("the child test binary runs");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "child failed: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(stderr.contains("\"message\":\"visible line\""), "{stderr}");
    assert!(!stderr.contains("hidden line"), "{stderr}");
}

/// The Rust subscriber names each record with the `perennial.*` logger of the
/// Python and TypeScript clients: a module path goes to its component and a
/// named target keeps its name.
#[test]
fn a_rust_record_carries_the_perennial_logger_name_of_its_target() {
    let lines = lines_of(LogFormat::Json, Level::INFO, || {
        tracing::warn!(target: "perennial_core::worker::executor", "a worker line");
        tracing::warn!(target: "perennial_core::broker::postgres", "a broker line");
        tracing::warn!(target: "perennial.monitoring", "a named line");
    });
    assert_eq!(lines.len(), 3);
    assert_eq!(json_of(&lines[0])["logger"], "perennial.worker");
    assert_eq!(json_of(&lines[1])["logger"], "perennial.broker");
    assert_eq!(json_of(&lines[2])["logger"], "perennial.monitoring");
    let text = lines_of(LogFormat::Text, Level::INFO, || {
        tracing::warn!(target: "perennial_core::worker::executor", "a worker line");
    });
    assert!(
        text[0].contains(" perennial.worker a worker line"),
        "{}",
        text[0]
    );
}

/// The prefix of a name matches only at the end of a module or of a crate.
#[test]
fn a_target_that_only_begins_like_a_crate_of_the_core_has_no_logger() {
    assert_eq!(logger_name("perennial_core"), Some("perennial.core"));
    assert_eq!(logger_name("perennial_core_store"), Some("perennial.core"));
    assert_eq!(
        logger_name("perennial_core::workers"),
        Some("perennial.core")
    );
    assert_eq!(logger_name("perennial_core_stores::broker"), None);
    assert_eq!(logger_name("perennial_cores::broker"), None);
}

/// A target of another crate is not a log record of Perennial.
#[test]
fn a_target_of_another_crate_writes_no_line() {
    let lines = lines_of(LogFormat::Text, Level::INFO, || {
        tracing::warn!(target: "sqlx::query", "not a Perennial line");
    });
    assert!(lines.is_empty(), "{lines:?}");
}
