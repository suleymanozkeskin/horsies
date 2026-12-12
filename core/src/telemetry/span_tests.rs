//! The span facts that the core owns before a handler child exists: what a
//! send stores of a trace, the trace id in a log line, and the rule that no
//! payload text rides on an event.

use tracing::Level;

use super::logs::{LogFormat, LogSubscriber};
use super::trace_carrier::{
    stored_trace, CarrierRefusalLog, PropagatedTrace, SendTrace, StoredTraceId,
};
use crate::events::{ValueForm, EVENT_TYPES};

/// The text fields that an event may hold at its top level: names of the
/// task, the queue and the worker. A field of free text (an input, a result,
/// an error message) is never one of them.
const NAME_FIELDS: [&str; 3] = ["task_name", "queue", "worker_id"];

#[test]
fn no_event_holds_a_text_field_other_than_a_name_of_the_task_the_queue_or_the_worker() {
    for event in EVENT_TYPES {
        for field in event.fields {
            match field.form {
                ValueForm::Text { .. } => assert!(
                    NAME_FIELDS.contains(&field.name),
                    "{}.{} is text that is no name",
                    event.name,
                    field.name
                ),
                ValueForm::Uuid
                | ValueForm::WholeNumber { .. }
                | ValueForm::Duration
                | ValueForm::Time
                | ValueForm::Codes(_)
                | ValueForm::Named(_) => {}
            }
        }
    }
}

fn propagated() -> PropagatedTrace {
    PropagatedTrace {
        carrier: [(
            "traceparent".to_owned(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned(),
        )]
        .into_iter()
        .collect(),
        trace_id: vec![0x4b; 16],
    }
}

/// A send stores the carrier text and the trace id, and nothing else: the
/// columns of the stored trace are the kind, the text and the id bytes.
#[test]
fn a_send_stores_only_the_carrier_text_and_the_trace_id_of_its_span() {
    let log = CarrierRefusalLog::new();
    let stored = stored_trace(SendTrace::Propagated(propagated()), &log);
    let (kind, text, trace_id) = stored.columns();
    assert_eq!(kind, "CARRIER");
    assert_eq!(
        text,
        Some(r#"{"traceparent":"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}"#)
    );
    assert_eq!(trace_id, Some([0x4b_u8; 16].as_slice()));
    let none = stored_trace(SendTrace::NoCarrier, &log);
    assert_eq!(none.columns(), ("NO_CARRIER", None, None));
}

/// The `trace_id` field of a log line is the hex text of the stored id, and
/// a task with no trace leaves the field out of the line.
#[test]
fn the_trace_id_of_a_log_call_is_its_hex_text_and_no_trace_leaves_the_field_out() {
    let buffer = super::logs_tests::SharedBuffer::default();
    let subscriber = LogSubscriber::new(LogFormat::Json, Level::INFO, buffer.clone());
    tracing::subscriber::with_default(subscriber, || {
        let with_trace = StoredTraceId::TraceId([0xab; 16]);
        tracing::info!(trace_id = with_trace.log_field(), "with a trace");
        tracing::info!(trace_id = StoredTraceId::NoTraceId.log_field(), "with none");
    });
    let text = buffer.text();
    let lines: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).expect("a JSON line"))
        .collect();
    assert_eq!(lines[0]["trace_id"], "ab".repeat(16));
    assert_eq!(lines[1]["trace_id"], serde_json::Value::Null);
}
