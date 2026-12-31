//! Tests of the text form of a lost signal-or-start.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::*;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::identity::uuid7::mint_workflow_id;
use crate::workflow_engine::signals::{
    prepare_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};
use crate::workflow_engine::start::{WorkflowStartDeadline, WorkflowStartDue};
use perennial_core_model::core::id_texts::TextFormKind;

fn start() -> PreparedWorkflowStart {
    PreparedWorkflowStart {
        workflow_run_id: mint_workflow_id().expect("id"),
        workflow_name: "wf.sig".to_owned(),
        version: Some(1),
        priority_override: None,
        retention_class_id: 2,
        request_digest: Uuid::from_u128(11),
        encoded_input: b"{}".to_vec(),
        started_at: DateTime::<Utc>::UNIX_EPOCH,
        due: WorkflowStartDue::Immediate,
        deadline: WorkflowStartDeadline::OfVersion,
        once: None,
        declared_run_limit: None,
        trace: None,
    }
}

fn signal_for(start: &PreparedWorkflowStart) -> PreparedSignal {
    prepare_signal(
        SignalSendRequest {
            target: WorkflowRunLocation {
                workflow_run_id: start.workflow_run_id,
                retention_class_id: start.retention_class_id,
            },
            expected: crate::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                start.workflow_name.clone(),
            ),
            signal_name: "ask".to_owned(),
            payload: b"1".to_vec(),
            match_key: SignalMatchKey::Key("eu".to_owned()),
            dedup: SignalDedup::ByRequestId,
            request_id: start.workflow_run_id,
        },
        SignalSender::Caller,
    )
    .expect("a valid signal")
}

#[test]
fn a_lost_signal_or_start_text_round_trips() {
    let start = start();
    let signal = signal_for(&start);
    let form = OutcomeUnknownSignalOrStart {
        start,
        signal,
        form: perennial_core_model::core::declarations::WorkflowForm::Graph,
    };
    let text = form.to_text().expect("text");
    assert_eq!(
        OutcomeUnknownSignalOrStart::parse(&text).expect("parse"),
        form
    );
}

#[test]
fn a_lost_signal_or_start_text_of_a_start_with_no_deadline_round_trips() {
    let mut start = start();
    start.deadline = WorkflowStartDeadline::NoDeadline;
    let signal = signal_for(&start);
    let form = OutcomeUnknownSignalOrStart {
        start,
        signal,
        form: perennial_core_model::core::declarations::WorkflowForm::Graph,
    };
    let text = form.to_text().expect("text");
    let parsed = OutcomeUnknownSignalOrStart::parse(&text).expect("parse");
    assert_eq!(parsed.start.deadline, WorkflowStartDeadline::NoDeadline);
    assert_eq!(parsed, form);
}

#[test]
fn a_text_over_its_byte_cap_is_refused_before_decode() {
    let valid = encode_text_form(TextFormKind::OutcomeUnknown, &[]).expect("encodes");
    let text = format!(
        "{}{}",
        &valid[..7],
        "A".repeat(TextFormKind::OutcomeUnknown.max_bytes() - 6)
    );
    assert!(text.len() > TextFormKind::OutcomeUnknown.max_bytes());
    assert!(matches!(
        OutcomeUnknownSignalOrStart::parse(&text),
        Err(TextFormError::TooLarge { .. })
    ));
}

#[test]
fn a_lost_signal_text_is_not_a_lost_signal_or_start_text() {
    let start = start();
    let signal = signal_for(&start);
    let text = crate::text_forms::signal::OutcomeUnknownSignal { signal }
        .to_text()
        .expect("text");
    assert!(matches!(
        OutcomeUnknownSignalOrStart::parse(&text),
        Err(TextFormError::Malformed { .. })
    ));
}

#[test]
fn a_lost_signal_or_start_text_keeps_the_key_field_of_an_input_field_limit() {
    let mut start = start();
    start.declared_run_limit = Some(
        crate::history::enqueue::DeclaredRunLimitBinding::input_field(
            "per_tenant",
            "tenant",
            br#""acme""#,
        ),
    );
    let signal = signal_for(&start);
    let form = OutcomeUnknownSignalOrStart {
        start,
        signal,
        form: perennial_core_model::core::declarations::WorkflowForm::Graph,
    };
    let text = form.to_text().expect("text");
    let parsed = OutcomeUnknownSignalOrStart::parse(&text).expect("parse");
    assert_eq!(parsed, form);
    assert_eq!(
        parsed
            .start
            .declared_run_limit
            .as_ref()
            .and_then(|limit| match &limit.keying {
                crate::history::enqueue::RunLimitKeying::InputField { key_field } => {
                    Some(key_field.as_str())
                }
                crate::history::enqueue::RunLimitKeying::WholeLimit
                | crate::history::enqueue::RunLimitKeying::CreatingRun => None,
            }),
        Some("tenant")
    );
}
