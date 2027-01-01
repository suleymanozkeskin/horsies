//! Tests of the text form of a lost signal.

use uuid::Uuid;

use super::*;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::identity::uuid7::mint_workflow_id;
use crate::workflow_engine::signals::{
    prepare_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};
use perennial_core_model::core::id_texts::TextFormKind;

fn prepared(match_key: SignalMatchKey, dedup: SignalDedup) -> PreparedSignal {
    prepare_signal(
        SignalSendRequest {
            target: WorkflowRunLocation {
                workflow_run_id: Uuid::from_u128(7),
                retention_class_id: 3,
            },
            expected: crate::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                "wf.sig".to_owned(),
            ),
            signal_name: "approval".to_owned(),
            payload: b"\"yes\"".to_vec(),
            match_key,
            dedup,
            request_id: mint_workflow_id().expect("id"),
        },
        SignalSender::Caller,
    )
    .expect("a valid signal")
}

#[test]
fn a_lost_signal_text_round_trips_with_and_without_a_match_key() {
    for (key, dedup) in [
        (SignalMatchKey::NoKey, SignalDedup::ByRequestId),
        (
            SignalMatchKey::Key("eu".to_owned()),
            SignalDedup::ByKey("order-1".to_owned()),
        ),
    ] {
        let mut signal = prepared(key, dedup);
        signal.expected.form = crate::workflow_engine::expected_run::ExpectedForm::Graph;
        let text = OutcomeUnknownSignal {
            signal: signal.clone(),
        }
        .to_text()
        .expect("text");
        assert!(text.starts_with("ou_"));
        assert_eq!(
            OutcomeUnknownSignal::parse(&text).expect("parse").signal,
            signal
        );
    }
}

#[test]
fn an_expected_form_that_no_writer_gives_is_malformed() {
    let signal = prepared(SignalMatchKey::NoKey, SignalDedup::ByRequestId);
    let mut buf = vec![LostCallSubtag::Signal.byte()];
    write_prepared_signal(&mut buf, &signal).expect("write");
    // After the subtag: the run id, the class, the name flag, and the name with its length.
    let form_at = 1 + 16 + 2 + 1 + 4 + "wf.sig".len();
    assert_eq!(
        buf[form_at], 0,
        "the form byte of a signal to a run of any form"
    );
    buf[form_at] = 9;
    let text = encode_text_form(TextFormKind::OutcomeUnknown, &buf).expect("text");
    assert!(matches!(
        OutcomeUnknownSignal::parse(&text),
        Err(TextFormError::Malformed {
            reason: "invalid expected workflow form",
            ..
        })
    ));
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
        OutcomeUnknownSignal::parse(&text),
        Err(TextFormError::TooLarge { .. })
    ));
}

#[test]
fn a_text_of_another_subtag_or_another_kind_is_refused() {
    let signal = prepared(SignalMatchKey::NoKey, SignalDedup::ByRequestId);
    let mut buf = vec![LostCallSubtag::TaskSend.byte()];
    write_prepared_signal(&mut buf, &signal).expect("write");
    let text = encode_text_form(TextFormKind::OutcomeUnknown, &buf).expect("text");
    assert!(matches!(
        OutcomeUnknownSignal::parse(&text),
        Err(TextFormError::Malformed { .. })
    ));
    let other_kind = encode_text_form(TextFormKind::HeldCall, &buf).expect("text");
    assert!(matches!(
        OutcomeUnknownSignal::parse(&other_kind),
        Err(TextFormError::WrongKind { .. })
    ));
}

#[test]
fn trailing_bytes_and_a_request_id_that_is_not_a_uuid7_are_malformed() {
    let signal = prepared(SignalMatchKey::NoKey, SignalDedup::ByRequestId);
    let mut buf = vec![LostCallSubtag::Signal.byte()];
    write_prepared_signal(&mut buf, &signal).expect("write");
    buf.push(0);
    let trailing = encode_text_form(TextFormKind::OutcomeUnknown, &buf).expect("text");
    assert!(OutcomeUnknownSignal::parse(&trailing).is_err());

    let mut forged = signal;
    forged.request_id = Uuid::from_u128(5);
    let text = OutcomeUnknownSignal { signal: forged }
        .to_text()
        .expect("text");
    assert!(OutcomeUnknownSignal::parse(&text).is_err());
}
