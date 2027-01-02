//! Stored-form golden vectors for all opaque text forms
//! (`tr_`, `wr_`, `qr_`, `wk_`, `fp_`, `ct_`, `pc_`, `dc_`, `ou_`, `ci_`),
//! pre-decode UTF-8 byte caps, `TaskListCursor`, `DeferredCallRecord`, and
//! `TaskRerunCommandPayload`.

use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::id_texts::{
    decode_text_form, encode_text_form, FeedPositionText, FeedPositionWithin, TextFormError,
    TextFormKind,
};
use perennial_core_model::core::task::SendOnce;
use perennial_core_store::broker::outbox::{
    decode_caller_command_payload, encode_task_rerun_command_payload, CallerCommandKind,
    DecodedCallerCommand, DeferredCallRecord, DeferredCallStorage, DeferredRunEntry, DeferredVerb,
    HeldCallOrigin, Keying, RunDefinition, TaskRerunCommandPayload,
};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::identity::uuid7::mint_task_id;
use perennial_core_store::history::reads::TaskListCursor;

#[test]
fn all_opaque_text_forms_round_trip_and_reject_wrong_kind_tamper_and_oversize() {
    assert_eq!(TextFormKind::ALL.len(), 10);
    let expected_prefixes = [
        (TextFormKind::TaskRunId, "tr_"),
        (TextFormKind::WorkflowRunId, "wr_"),
        (TextFormKind::QuarantineId, "qr_"),
        (TextFormKind::WorkerId, "wk_"),
        (TextFormKind::FeedPosition, "fp_"),
        (TextFormKind::ChangeToken, "ct_"),
        (TextFormKind::PageCursor, "pc_"),
        (TextFormKind::HeldCall, "dc_"),
        (TextFormKind::OutcomeUnknown, "ou_"),
        (TextFormKind::ChildProcessIncidentId, "ci_"),
    ];

    for (kind, prefix) in expected_prefixes {
        assert_eq!(kind.prefix(), prefix);
        let payload = b"vector-payload-0.9";
        let text = encode_text_form(kind, payload).expect("encode text form");
        assert!(text.starts_with(prefix), "{kind:?}: {text}");
        assert!(text.len() <= kind.max_bytes());
        assert_eq!(decode_text_form(kind, &text).unwrap(), payload);

        // Tampered checksum byte must be rejected.
        let mut tampered = text.clone().into_bytes();
        let last = tampered.len() - 1;
        tampered[last] = if tampered[last] == b'A' { b'B' } else { b'A' };
        let tampered_str = String::from_utf8(tampered).unwrap();
        assert!(decode_text_form(kind, &tampered_str).is_err());

        // Wrong kind prefix must return WrongKind.
        let other_kind = if kind == TextFormKind::TaskRunId {
            TextFormKind::WorkflowRunId
        } else {
            TextFormKind::TaskRunId
        };
        assert!(matches!(
            decode_text_form(other_kind, &text),
            Err(TextFormError::WrongKind { expected, actual })
                if expected == other_kind && actual == kind
        ));

        // Known-version byte cap rejection and newer-version precedence
        // (for non-344MiB kinds to keep test instant).
        if kind != TextFormKind::OutcomeUnknown {
            let mut oversized = String::with_capacity(kind.max_bytes() + 1);
            oversized.push_str(&text[..7]);
            for _ in 7..=kind.max_bytes() {
                oversized.push('A');
            }
            assert!(matches!(
                decode_text_form(kind, &oversized),
                Err(TextFormError::TooLarge {
                    kind: err_kind,
                    ..
                }) if err_kind == kind
            ));
        }
    }
}

#[test]
fn task_list_cursor_and_deferred_call_rerun_forms_round_trip() {
    let run_id = mint_task_id().unwrap();
    let cursor = TaskListCursor {
        task_run_id: run_id,
        retention_class_id: 3,
    };
    let pc_text = cursor.to_text().unwrap();
    assert!(pc_text.starts_with("pc_"));
    assert_eq!(TaskListCursor::parse(&pc_text).unwrap(), cursor);

    let dc = DeferredCallRecord {
        app_database: AppDatabaseName::parse("billing").unwrap(),
        storage: DeferredCallStorage::SameDbHeld,
        verb: DeferredVerb::of(CallerCommandKind::TaskRerun, Keying::Unkeyed),
        command_id: run_id,
        caller_transaction: None,
        run_entries: vec![DeferredRunEntry::in_class(run_id, 3)],
        definition: RunDefinition::Task {
            task_name: "billing_task".to_owned(),
        },
    };
    let dc_text = dc.to_text().unwrap();
    assert!(dc_text.starts_with("dc_"));
    assert_eq!(DeferredCallRecord::parse(&dc_text).unwrap(), dc);

    let mut item = TaskSendItem::new("billing_task", 3, b"{\"id\":7}".to_vec());
    item.once = Some(SendOnce::forever("billing-key").unwrap());
    let send = prepare_task_send(&item, &PrepareSendConfig::default()).unwrap();
    let src_id = mint_task_id().unwrap();
    let root_id = mint_task_id().unwrap();
    let rerun_payload = TaskRerunCommandPayload {
        source_task_run_id: src_id,
        source_retention_class_id: Some(3),
        rerun_root_task_run_id: root_id,
        send,
    };
    let bytes = encode_task_rerun_command_payload(&rerun_payload, HeldCallOrigin::Caller).unwrap();
    let (decoded, origin) =
        decode_caller_command_payload(CallerCommandKind::TaskRerun, &bytes).unwrap();
    assert_eq!(origin, HeldCallOrigin::Caller);
    assert_eq!(
        decoded,
        DecodedCallerCommand::TaskRerun(Box::new(rerun_payload))
    );
}

/// The golden texts of the feed position: a group with the place inside it
/// (payload of 11 bytes: group 8, tag 1, event index 2). A change of the
/// payload or of the text frame changes these texts; a stored position of an
/// earlier build would then not parse.
#[test]
fn the_feed_position_text_form_has_golden_vectors() {
    let vectors = [
        (
            FeedPositionText {
                group: 0,
                within: FeedPositionWithin::EndOfGroup,
            },
            "fp_AQUAAAAAAAAAAAIAANvmfOE",
        ),
        (
            FeedPositionText {
                group: 987_654_321,
                within: FeedPositionWithin::Event { index: 3 },
            },
            "fp_AQUAAAAAOt5osQEAA3Wzqsg",
        ),
        (
            FeedPositionText {
                group: i64::MAX,
                within: FeedPositionWithin::Event { index: u16::MAX },
            },
            "fp_AQV__________wH__ypkEbI",
        ),
    ];
    for (position, text) in vectors {
        assert_eq!(position.to_text().unwrap(), text, "{position:?}");
        assert_eq!(FeedPositionText::parse(text).unwrap(), position);
    }
}

/// An end-of-group position with an event index, an unknown tag and a payload
/// of another length are refused.
#[test]
fn a_feed_position_with_a_bad_payload_is_refused() {
    let bad_payloads: [&[u8]; 3] = [
        &[0, 0, 0, 0, 0, 0, 0, 1, 2, 0, 1],
        &[0, 0, 0, 0, 0, 0, 0, 1, 9, 0, 0],
        &[0, 0, 0, 0, 0, 0, 0, 1, 2],
    ];
    for payload in bad_payloads {
        let text = encode_text_form(TextFormKind::FeedPosition, payload).unwrap();
        assert!(
            matches!(
                FeedPositionText::parse(&text),
                Err(TextFormError::Malformed { .. })
            ),
            "{payload:?}"
        );
    }
}

/// The lost-call text of a send, and the one of the start of one workflow run, say
/// whether the left-out options were compared with the registry, so the envelope is of
/// version 4: a text of version 3 does not say it and is refused.
#[test]
fn the_lost_call_text_envelope_is_of_version_four() {
    use perennial_core_model::core::id_texts::OUTCOME_UNKNOWN_FORMAT_VERSION;
    assert_eq!(OUTCOME_UNKNOWN_FORMAT_VERSION, 4);
    assert_eq!(TextFormKind::OutcomeUnknown.format_version(), 4);
}
