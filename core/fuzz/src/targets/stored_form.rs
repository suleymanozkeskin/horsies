//! The stored-form readers fed arbitrary text as a corrupted row: no panic,
//! a typed refusal or a value that reads back to the same value.

use perennial_core::values::JsonText;
use perennial_core_durable::host::{SubWorkflowSummary, TaskError};
use perennial_core_model::events::{decode_event, encode_event, WireValue};
use perennial_core_store::text_forms::signal::OutcomeUnknownSignal;
use perennial_core_store::text_forms::signal_or_start::OutcomeUnknownSignalOrStart;
use perennial_core_store::text_forms::task_rerun::OutcomeUnknownTaskRerun;
use perennial_core_store::text_forms::workflow_rerun::LostWorkflowRerun;
use perennial_core_store::text_forms::{runs_of_text, subtag_of_text};

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "stored_form",
    check,
    tokens: &[
        b"{\"error_code\":{\"__builtin_task_code__\":\"TASK_FAILED\"},\"data\":null,\"exception\":null,\"message\":\"failed\"}",
        b"{\"status\":\"COMPLETED\",\"output\":null,\"total_nodes\":1,\"completed_nodes\":1,\"failed_nodes\":0,\"skipped_nodes\":0,\"error_summary\":null}",
        b"{\"__h_task_result__\":true,\"ok\":null,\"err\":null}",
        b"[\"FeedNotice\",[\"TaskRun\",[\"Sent\",\"0192f6a1-7b3c-7d4e-8f00-0123456789ab\",\"send_email\",[\"SentByCaller\"]]]]",
        b"tr_",
        b"wr_",
        b"qr_",
        b"wk_",
        b"fp_",
        b"ct_",
        b"pc_",
        b"dc_",
        b"ou_",
        b"ci_",
        b"A",
        b"AA",
        b"AAA",
        b"AAAA",
        b"=====",
        b"null",
        b"[]",
        b"{}",
        b"\"\"",
        b"-0",
        b"1e400",
        b"NaN",
        b"Infinity",
        b"\"\\ud800\"",
    ],
};

const READERS: usize = 10;

fn check(data: &[u8]) -> Outcome {
    let Some((&selector, text)) = data.split_first() else {
        return Outcome::Refused(0);
    };
    let reader = usize::from(selector) % READERS;
    let tag = u8::try_from(reader).expect("the reader index is below 10");
    let Ok(text) = std::str::from_utf8(text) else {
        return Outcome::Refused(tag);
    };
    let accepted = match reader {
        0 => check_json_text(text),
        1 => check_task_error(text),
        2 => check_summary(text),
        3 => {
            let _ = subtag_of_text(text);
            true
        }
        4 => {
            let _ = runs_of_text(text);
            true
        }
        5 => check_event(text),
        6 => check_signal(text),
        7 => check_signal_or_start(text),
        8 => check_task_rerun(text),
        9 => check_workflow_rerun(text),
        _ => false,
    };
    match accepted {
        true => Outcome::Accepted(tag),
        false => Outcome::Refused(tag),
    }
}

fn check_json_text(text: &str) -> bool {
    let Ok(value) = JsonText::parse(text) else {
        return false;
    };
    let again = JsonText::parse(value.get()).unwrap_or_else(|error| {
        panic!("stored_form: JsonText::parse refused its own stored text: {error}")
    });
    if again != value {
        panic!("stored_form: the JsonText round trip changed the text");
    }
    true
}

fn check_task_error(text: &str) -> bool {
    let Ok(error) = TaskError::from_stored_text(text) else {
        return false;
    };
    let serialized = serde_json::to_string(&error).unwrap_or_else(|failure| {
        panic!("stored_form: a parsed TaskError does not serialize: {failure}")
    });
    let again = TaskError::from_stored_text(&serialized).unwrap_or_else(|failure| {
        panic!("stored_form: TaskError round trip refused its own output: {failure}")
    });
    if again != error {
        panic!("stored_form: the TaskError round trip changed the error");
    }
    true
}

fn check_summary(text: &str) -> bool {
    let Ok(summary) = SubWorkflowSummary::from_stored_text(text) else {
        return false;
    };
    let serialized = serde_json::to_string(&summary).unwrap_or_else(|failure| {
        panic!("stored_form: a parsed summary does not serialize: {failure}")
    });
    let again = SubWorkflowSummary::from_stored_text(&serialized).unwrap_or_else(|failure| {
        panic!("stored_form: summary round trip refused its own output: {failure}")
    });
    if again != summary {
        panic!("stored_form: the summary round trip changed the summary");
    }
    true
}

fn check_event(text: &str) -> bool {
    let Ok(json) = JsonText::parse(text) else {
        return false;
    };
    let Ok(wire) = json.decode::<WireValue>() else {
        return false;
    };
    let Ok(event) = decode_event(&wire) else {
        return false;
    };
    let encoded = encode_event(&event)
        .unwrap_or_else(|error| panic!("stored_form: a decoded event does not encode: {error}"));
    let decoded = decode_event(&encoded).unwrap_or_else(|error| {
        panic!("stored_form: event round trip refused its own wire form: {error}")
    });
    if decoded != event {
        panic!("stored_form: the event round trip changed the event");
    }
    true
}

fn check_signal(text: &str) -> bool {
    let Ok(signal) = OutcomeUnknownSignal::parse(text) else {
        return false;
    };
    let rendered = signal
        .to_text()
        .unwrap_or_else(|error| panic!("stored_form: a parsed signal does not write: {error}"));
    let again = OutcomeUnknownSignal::parse(&rendered).unwrap_or_else(|error| {
        panic!("stored_form: signal round trip refused its own text: {error}")
    });
    if again != signal {
        panic!("stored_form: the signal round trip changed the signal");
    }
    true
}

fn check_signal_or_start(text: &str) -> bool {
    let Ok(value) = OutcomeUnknownSignalOrStart::parse(text) else {
        return false;
    };
    let rendered = value.to_text().unwrap_or_else(|error| {
        panic!("stored_form: a parsed signal-or-start does not write: {error}")
    });
    let again = OutcomeUnknownSignalOrStart::parse(&rendered).unwrap_or_else(|error| {
        panic!("stored_form: signal-or-start round trip refused its own text: {error}")
    });
    if again != value {
        panic!("stored_form: the signal-or-start round trip changed the value");
    }
    true
}

fn check_task_rerun(text: &str) -> bool {
    let Ok(value) = OutcomeUnknownTaskRerun::parse(text) else {
        return false;
    };
    let rendered = value
        .to_text()
        .unwrap_or_else(|error| panic!("stored_form: a parsed task rerun does not write: {error}"));
    let again = OutcomeUnknownTaskRerun::parse(&rendered).unwrap_or_else(|error| {
        panic!("stored_form: task rerun round trip refused its own text: {error}")
    });
    if again != value {
        panic!("stored_form: the task rerun round trip changed the value");
    }
    true
}

fn check_workflow_rerun(text: &str) -> bool {
    let Ok(value) = LostWorkflowRerun::parse(text) else {
        return false;
    };
    let rendered = value.to_text().unwrap_or_else(|error| {
        panic!("stored_form: a parsed workflow rerun does not write: {error}")
    });
    let again = LostWorkflowRerun::parse(&rendered).unwrap_or_else(|error| {
        panic!("stored_form: workflow rerun round trip refused its own text: {error}")
    });
    if again != value {
        panic!("stored_form: the workflow rerun round trip changed the value");
    }
    true
}
