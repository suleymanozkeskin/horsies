//! The tests of `history::enqueue` that use the layer operations.

use crate::client_calls::refusal_of::stored_code::{stored_code_in_test, StoredRefusalCode};
use chrono::Utc;
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::core::call_name::CallName;
use perennial_core_model::core::defaults::{BATCH_ITEM_MAXIMUM, TRACE_CARRIER_MAXIMUM};
use perennial_core_model::core::task::{DeadlineScope, SendOnce};
use perennial_core_model::refusal::CallField;
use perennial_core_store::history::enqueue::{
    prepare_task_send, prepare_task_send_batch, PrepareSendConfig, SendValidationError,
    TaskSendBatch, TaskSendDeadline, TaskSendDue, TaskSendItem, TaskSendTrace,
};
use std::time::Duration;
use uuid::Uuid;

#[test]
fn prepare_task_send_and_batch_enforce_all_validation_rules() {
    let cfg = PrepareSendConfig::default();

    // SendsAndStartsTurnedOff
    let off_cfg = PrepareSendConfig::default().with_sends_and_starts_enabled(false);
    let base = TaskSendItem::new("app.t", 1, b"{}".to_vec());
    let err = prepare_task_send(&base, &off_cfg).unwrap_err();
    assert_eq!(err, SendValidationError::SendsAndStartsTurnedOff);
    assert_eq!(
        stored_code_in_test(err, CallName::Send),
        Some(StoredRefusalCode::Deploy(
            DeployCode::SendsAndStartsTurnedOff
        ))
    );

    // PriorityOutOfRange
    for bad_prio in [0_i16, 101] {
        let mut item = base.clone();
        item.priority = bad_prio;
        let err = prepare_task_send(&item, &cfg).unwrap_err();
        assert_eq!(
            err,
            SendValidationError::PriorityOutOfRange { priority: bad_prio }
        );
        assert_eq!(
            stored_code_in_test(err.clone(), CallName::Send),
            Some(StoredRefusalCode::InvalidCall {
                code: InvalidCallCode::CountOutOfRange,
                field: CallField::Priority,
            })
        );
    }

    // BatchEmpty & BatchOverMaximum
    let empty = prepare_task_send_batch(&TaskSendBatch::new(vec![]), &cfg).unwrap_err();
    assert_eq!(empty, SendValidationError::BatchEmpty);
    assert_eq!(
        stored_code_in_test(empty.clone(), CallName::Send),
        Some(StoredRefusalCode::InvalidCall {
            code: InvalidCallCode::BatchEmpty,
            field: CallField::Items,
        })
    );

    let ok_1000 = prepare_task_send_batch(
        &TaskSendBatch::new((0..BATCH_ITEM_MAXIMUM).map(|_| base.clone()).collect()),
        &cfg,
    )
    .unwrap();
    assert_eq!(ok_1000.items.len(), BATCH_ITEM_MAXIMUM);

    let over = prepare_task_send_batch(
        &TaskSendBatch::new((0..=BATCH_ITEM_MAXIMUM).map(|_| base.clone()).collect()),
        &cfg,
    )
    .unwrap_err();
    assert_eq!(
        over,
        SendValidationError::BatchOverMaximum {
            count: BATCH_ITEM_MAXIMUM + 1,
            maximum: BATCH_ITEM_MAXIMUM,
        }
    );

    // KeyRepeatedInBatch
    let mut k1 = base.clone();
    k1.once = Some(SendOnce::new("dup-key", 60).unwrap());
    let mut k2 = base.clone();
    k2.once = Some(SendOnce::new("dup-key", 60).unwrap());
    let dup_err = prepare_task_send_batch(&TaskSendBatch::new(vec![k1, k2]), &cfg).unwrap_err();
    assert!(matches!(
        dup_err,
        SendValidationError::KeyRepeatedInBatch {
            first_index: 0,
            second_index: 1,
            ..
        }
    ));
    assert_eq!(
        stored_code_in_test(dup_err.clone(), CallName::Send),
        Some(StoredRefusalCode::InvalidCall {
            code: InvalidCallCode::KeyRepeatedInBatch,
            field: CallField::Items,
        })
    );

    // InvalidKey & KeyWindowOutOfRange (overflow only; extended durations & forever accepted)
    let mut empty_key = base.clone();
    empty_key.once = Some(SendOnce {
        key: String::new(),
        keep_micros: Some(0),
    });
    assert!(matches!(
        prepare_task_send(&empty_key, &cfg),
        Err(SendValidationError::InvalidKey { actual_bytes: 0 })
    ));

    let mut bad_window = base.clone();
    bad_window.once = Some(SendOnce {
        key: "ok".to_owned(),
        keep_micros: Some(u64::MAX),
    });
    assert!(matches!(
        prepare_task_send(&bad_window, &cfg),
        Err(SendValidationError::KeyWindowOutOfRange { .. })
    ));

    let mut forever_key = base.clone();
    forever_key.once = Some(SendOnce::forever("forever-k").unwrap());
    let prep_forever = prepare_task_send(&forever_key, &cfg).unwrap();
    assert_eq!(prep_forever.once.as_ref().unwrap().keep_micros, None);

    let mut ninety_day_key = base.clone();
    ninety_day_key.once = Some(SendOnce::new("keep-90d", 90 * 86_400).unwrap());
    let prep_90d = prepare_task_send(&ninety_day_key, &cfg).unwrap();
    assert_eq!(
        prep_90d.once.as_ref().unwrap().keep_micros,
        Some(90 * 86_400 * 1_000_000)
    );

    let mut long_delay = base.clone();
    long_delay.due = TaskSendDue::AfterDelay(Duration::from_secs(500 * 86_400));
    long_delay.max_attempts = 32_767;
    let prep_long = prepare_task_send(&long_delay, &cfg).unwrap();
    assert_eq!(prep_long.max_attempts, 32_767);

    // DeadlineNotAfterDueTime
    let now = Utc::now();
    let mut bad_deadline = base.clone();
    bad_deadline.due = TaskSendDue::At(now);
    bad_deadline.deadline = Some(TaskSendDeadline::At {
        instant: now,
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    assert_eq!(
        prepare_task_send(&bad_deadline, &cfg).unwrap_err(),
        SendValidationError::DeadlineNotAfterDueTime
    );

    // TraceCarrierTooLarge
    let mut bad_trace = base.clone();
    bad_trace.trace = Some(TaskSendTrace {
        trace_id: Uuid::new_v4(),
        trace_carrier: "x".repeat(TRACE_CARRIER_MAXIMUM + 1),
    });
    assert!(matches!(
        prepare_task_send(&bad_trace, &cfg),
        Err(SendValidationError::TraceCarrierTooLarge { .. })
    ));

    // ValueOverRegisteredLimit & BatchTooLarge
    let tight_cfg = PrepareSendConfig::default().with_stored_value_limit(64);
    let mut big = base.clone();
    big.plain_input = vec![b'a'; 64]; // +1 header byte = 65 > 64
    let val_err = prepare_task_send(&big, &tight_cfg).unwrap_err();
    assert!(matches!(
        val_err,
        SendValidationError::ValueOverRegisteredLimit { .. }
    ));
    assert_eq!(
        stored_code_in_test(val_err.clone(), CallName::Send),
        Some(StoredRefusalCode::Deploy(
            DeployCode::ValueOverRegisteredLimit
        ))
    );

    let mut half = base.clone();
    half.plain_input = vec![b'b'; 40]; // 41 bytes each; 2 items = 82 > 64
    let batch_err =
        prepare_task_send_batch(&TaskSendBatch::new(vec![half.clone(), half]), &tight_cfg)
            .unwrap_err();
    assert!(matches!(
        batch_err,
        SendValidationError::BatchTooLarge { .. }
    ));
    assert_eq!(
        stored_code_in_test(batch_err, CallName::Send),
        Some(StoredRefusalCode::Deploy(DeployCode::BatchTooLarge))
    );
}
