//! The tests of `broker::enqueue_task` that use the layer operations.

use crate::client_calls::refusal_of::stored_code::{stored_code_in_test, StoredRefusalCode};
use chrono::{Duration as ChronoDuration, Timelike};
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::core::call_name::CallName;
use perennial_core_model::core::task::{DeadlineScope, SendOnce};
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec, CODEC_HEADER_CUSTOM};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, ReplayedRunEnd, SendItemOutcome, SendMode, SendTaskError,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, PrepareSendConfig, TaskSendDeadline, TaskSendDue, TaskSendItem,
};
use perennial_core_store::history::identity::uuid7::mint_task_id_at;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

struct NonceXorCodec(AtomicU8);

impl NonceXorCodec {
    fn new() -> Self {
        Self(AtomicU8::new(1))
    }
}

impl ValueCodec for NonceXorCodec {
    fn encode(&self, plain: &[u8], _ctx: &CodecContext) -> Vec<u8> {
        let nonce = self.0.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
        let mut out = Vec::with_capacity(plain.len() + 1);
        out.push(nonce);
        out.extend(plain.iter().map(|b| b ^ nonce));
        out
    }

    fn decode(&self, stored: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
        let (&nonce, body) = stored.split_first()?;
        Some(body.iter().map(|b| b ^ nonce).collect())
    }
}

#[tokio::test]
async fn send_enforces_clock_skew_delay_deadline_limit_mismatch_and_value_codec() {
    let fx = TaskSendFixture::new().await;
    let cfg = PrepareSendConfig::default();
    let now = fx.db_now().await;

    // 1. Clock skew > 5 min refused on Fresh.
    let old_id = mint_task_id_at((now - ChronoDuration::minutes(10)).timestamp_millis()).unwrap();
    let mut skew_item = TaskSendItem::new("plain_task", fx.period_14d_class, b"skew".to_vec());
    skew_item.task_run_id = Some(old_id);
    let prep_skew = prepare_task_send(&skew_item, &cfg).unwrap();
    let skew_err = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep_skew,
        SendMode::Fresh,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        skew_err,
        SendTaskError::ClientClockSkewTooLarge { .. }
    ));
    assert_eq!(
        stored_code_in_test(skew_err, CallName::Send),
        Some(StoredRefusalCode::Deploy(
            DeployCode::ClientClockSkewTooLarge
        ))
    );

    // 2. Long future delays (> 365 days) commit cleanly without artificial cap.
    let mut far_at = TaskSendItem::new("plain_task", fx.period_14d_class, b"far-at".to_vec());
    far_at.due = TaskSendDue::At(now + ChronoDuration::days(500));
    let prep_far_at = prepare_task_send(&far_at, &cfg).unwrap();
    let far_at_ans = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep_far_at,
        SendMode::Fresh,
    )
    .await
    .expect("500-day absolute due_at commits cleanly");
    assert!(matches!(far_at_ans.item, SendItemOutcome::Sent { .. }));

    let mut far_delay = TaskSendItem::new("plain_task", fx.period_14d_class, b"far-delay".to_vec());
    far_delay.due = TaskSendDue::AfterDelay(Duration::from_secs(500 * 86_400));
    let prep_far_delay = prepare_task_send(&far_delay, &cfg).unwrap();
    let far_delay_ans = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep_far_delay,
        SendMode::Fresh,
    )
    .await
    .expect("500-day relative delay commits cleanly");
    assert!(matches!(far_delay_ans.item, SendItemOutcome::Sent { .. }));

    // 3. Deadline <= due_at refused on DB clock.
    let mut bad_dl = TaskSendItem::new("plain_task", fx.period_14d_class, b"dl".to_vec());
    bad_dl.due = TaskSendDue::Immediate;
    bad_dl.deadline = Some(TaskSendDeadline::At {
        instant: now - ChronoDuration::seconds(5),
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    let prep_dl = prepare_task_send(&bad_dl, &cfg).unwrap();
    let dl_err = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep_dl,
        SendMode::Fresh,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        dl_err,
        SendTaskError::DeadlineNotAfterDueTime { .. }
    ));

    // 4. Declared run limit disagrees with registered task row.
    let mut mismatch = TaskSendItem::new("wait_whole_task", fx.period_14d_class, b"m".to_vec());
    mismatch.declared_run_limit = None;
    let prep_mis = prepare_task_send(&mismatch, &cfg).unwrap();
    let mis_err = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep_mis,
        SendMode::Fresh,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        mis_err,
        SendTaskError::RunLimitOfDefinitionDiffers { .. }
    ));
    assert_eq!(
        stored_code_in_test(mis_err, CallName::Send),
        Some(StoredRefusalCode::Deploy(
            DeployCode::RunLimitOfDefinitionDiffers
        ))
    );

    // 5. Database step task refused for queued send.
    let db_item = TaskSendItem::new("db_step_task", fx.period_14d_class, b"x".to_vec());
    let prep_db = prepare_task_send(&db_item, &cfg).unwrap();
    assert!(matches!(
        send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_db,
            SendMode::Fresh
        )
        .await,
        Err(SendTaskError::TaskNotQueued { .. })
    ));

    // 6. Nonce-adding custom ValueCodec: two sends produce distinct stored bytes,
    //    yet keyed replay matches strictly on plain-bytes request_digest!
    let codec = NonceXorCodec::new();
    let codec_cfg = PrepareSendConfig::default().with_codec(&codec);
    let mut c_item = TaskSendItem::new(
        "plain_task",
        fx.forever_class,
        br#"{"secret":"ok"}"#.to_vec(),
    );
    c_item.once = Some(SendOnce::new("codec-key", 60).unwrap());
    let prep_c1 = prepare_task_send(&c_item, &codec_cfg).unwrap();
    let prep_c2 = prepare_task_send(&c_item, &codec_cfg).unwrap();
    assert_eq!(prep_c1.encoded_input[0], CODEC_HEADER_CUSTOM);
    assert_ne!(prep_c1.encoded_input, prep_c2.encoded_input);
    assert_eq!(prep_c1.request_digest, prep_c2.request_digest);

    let a1 = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep_c1,
        SendMode::Fresh,
    )
    .await
    .expect("first codec send commits");
    let id1 = match a1.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let a2 = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep_c2,
        SendMode::Fresh,
    )
    .await
    .expect("second codec send replays by plain digest");
    assert_eq!(
        a2.item,
        SendItemOutcome::Replayed {
            task_run_id: id1,
            end_kind: ReplayedRunEnd::NotEnded,
            kept_until: None,
        }
    );
}
