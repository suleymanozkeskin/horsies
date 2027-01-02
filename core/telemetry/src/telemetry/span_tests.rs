//! The span facts that the core owns before a handler child exists: what a
//! send stores of a trace, the trace id in a log line, and the rule that no
//! payload text rides on an event.

use tracing::Level;

use super::logs::{LogFormat, LogSubscriber};
use perennial_core_model::core::trace_carrier::{
    stored_trace, CarrierRefusalLog, PropagatedTrace, SendTrace, StoredTraceId,
};
use perennial_core_model::events::{NamedShape, ValueForm, EVENT_TYPES, EVENT_VALUE_TYPES};

/// The text fields that an event may hold, each with the type of its
/// variant, its field and its bound in characters: a name of a task, a
/// workflow, a schedule, a signal or a suspect group (255), the code of a
/// declared error (64), the reason of an operator command (1,024) and the detail of a
/// refused version move, which is made from closed ids (512). A field of
/// free text (an input, a result, an exception message) is never one of
/// them.
const TEXT_FIELDS: [(&str, &str, usize); 22] = [
    ("TaskRunNoticeSent", "task_name", 255),
    ("WorkflowRunNoticeStarted", "workflow_name", 255),
    ("WorkflowRunNoticeSignalAccepted", "signal", 255),
    ("WorkflowRunNoticeSignalConsumed", "signal", 255),
    ("WorkflowRunNoticeSignalNotConsumedAtEnd", "signal", 255),
    ("WorkflowRunNoticeVersionMoveRefused", "detail", 512),
    ("OriginNoticeScheduledFire", "schedule", 255),
    ("OptionalReasonPresent", "value", 1_024),
    ("EndRequestReasonNoticeGiven", "value", 1_024),
    (
        "TaskPlacementChangeNoticeSetAloneByOperator",
        "reason",
        1_024,
    ),
    (
        "TaskPlacementChangeNoticeSharedAgainByOperator",
        "reason",
        1_024,
    ),
    ("FeedEventNoticeScheduleFireRefused", "schedule", 255),
    ("FeedEventNoticeTaskPlacementChanged", "task", 255),
    ("HeldCallDefinitionNoticeTask", "name", 255),
    ("HeldCallDefinitionNoticeWorkflow", "name", 255),
    ("HeldCallDefinitionNoticeWorkflowOfAnyVersion", "name", 255),
    ("HeldCallDefinitionNoticeNotRegistered", "name", 255),
    ("SuspectGroupNoticeTaskRuns", "name", 255),
    ("SuspectGroupNoticeWorkflowRuns", "name", 255),
    ("FailureNoticeDeclaredError", "code", 64),
    ("TaskEndCauseNoticeDeclaredError", "code", 64),
    ("WorkflowEndCauseNoticeDeclaredError", "code", 64),
];

/// The text fields of the variants of the contract: the type of each
/// variant, its field and its bound.
fn text_fields_of_the_variants() -> Vec<(String, &'static str, usize)> {
    let mut found = Vec::new();
    for named in EVENT_VALUE_TYPES {
        match named.shape {
            NamedShape::Variants { variants } => {
                for variant in variants {
                    for field in variant.fields {
                        match field.form {
                            ValueForm::Text { max_chars } => {
                                found.push((variant.type_name.to_owned(), field.name, max_chars));
                            }
                            ValueForm::Uuid
                            | ValueForm::WholeNumber { .. }
                            | ValueForm::Duration
                            | ValueForm::Time
                            | ValueForm::Codes(_)
                            | ValueForm::Named(_)
                            | ValueForm::List { .. } => {}
                        }
                    }
                }
            }
            NamedShape::Choice { .. } => {}
        }
    }
    found
}

#[test]
fn no_event_holds_a_text_field_other_than_a_name_a_declared_code_or_an_operator_reason() {
    for event in EVENT_TYPES {
        for field in event.fields {
            assert!(
                !matches!(field.form, ValueForm::Text { .. }),
                "{}.{} is text at the top level of an event",
                event.name,
                field.name
            );
        }
    }
    for (variant, field, max_chars) in text_fields_of_the_variants() {
        let allowed = TEXT_FIELDS
            .iter()
            .any(|(allowed_variant, allowed_field, bound)| {
                (*allowed_variant, *allowed_field, *bound) == (variant.as_str(), field, max_chars)
            });
        assert!(
            allowed,
            "{variant}.{field} is text of up to {max_chars} characters that no rule allows"
        );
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
    let buffer = crate::telemetry::log_buffer_in_tests::SharedBuffer::default();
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
