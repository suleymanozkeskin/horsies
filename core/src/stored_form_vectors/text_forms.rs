//! 0.9.0 stored-form golden vectors for all 9 opaque text forms
//! (`tr_`, `wr_`, `qr_`, `wk_`, `fp_`, `ct_`, `pc_`, `dc_`, `ou_`),
//! pre-decode UTF-8 byte caps, `TaskListCursor`, `DeferredCallRecord`, and
//! `TaskRerunCommandPayload`.

use crate::broker::outbox::{
    decode_caller_command_payload, encode_task_rerun_command_payload, CallerCommandKind,
    DecodedCallerCommand, DeferredCallRecord, DeferredCallStorage, TaskRerunCommandPayload,
};
use crate::broker::repeat::{decode_text_form, encode_text_form, TextFormError, TextFormKind};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::history::identity::uuid7::mint_task_id;
use crate::core::history::reads::TaskListCursor;
use crate::core::task::SendOnce;

#[test]
fn all_nine_opaque_text_forms_round_trip_and_reject_wrong_kind_tamper_and_oversize() {
    assert_eq!(TextFormKind::ALL.len(), 9);
    let expected_prefixes = [
        (TextFormKind::TaskRunId, "tr_"),
        (TextFormKind::WorkflowRunId, "wr_"),
        (TextFormKind::QuarantineId, "qr_"),
        (TextFormKind::WorkerId, "wk_"),
        (TextFormKind::FeedPosition, "fp_"),
        (TextFormKind::ChangeToken, "ct_"),
        (TextFormKind::PageCursor, "pc_"),
        (TextFormKind::DeferredCall, "dc_"),
        (TextFormKind::OutcomeUnknown, "ou_"),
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

        // Pre-decode UTF-8 byte cap rejection (for non-344MiB kinds to keep test instant).
        if kind != TextFormKind::OutcomeUnknown {
            let mut oversized = String::with_capacity(kind.max_bytes() + 1);
            oversized.push_str(prefix);
            for _ in prefix.len()..=kind.max_bytes() {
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
        kind: CallerCommandKind::TaskRerun,
        command_id: run_id,
        run_entries: vec![(run_id, 3)],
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
    let bytes = encode_task_rerun_command_payload(&rerun_payload).unwrap();
    let decoded = decode_caller_command_payload(CallerCommandKind::TaskRerun, &bytes).unwrap();
    assert_eq!(
        decoded,
        DecodedCallerCommand::TaskRerun(Box::new(rerun_payload))
    );
}
