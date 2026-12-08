use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::*;
use crate::broker::claims::{ClaimRouteInput, SkippedTaskNameIds};
use crate::broker::enqueue_task::{send_task, SendItemOutcome, SendMode};
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::value_codec::{CodecContext, ValueCodec};
use crate::test_support::task_send_fixture::TaskSendFixture;

struct ErasingCodec;

impl ValueCodec for ErasingCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.to_vec()
    }

    fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        None
    }
}

struct PanickingCodec;

impl ValueCodec for PanickingCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.to_vec()
    }

    fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        panic!("simulated codec failure")
    }
}

#[tokio::test]
async fn claim_pass_begins_hosted_tasks_and_releases_unhosted_bodies() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;

    let default_qid = fx.ids.queues["default"];
    let capped_qid = fx.ids.queues["capped"];
    let default_route: i32 = client
        .query_one(
            "SELECT route_id FROM horsies_claim_routes WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
            &[&default_qid],
        )
        .await
        .unwrap()
        .get(0);
    let capped_route: i32 = client
        .query_one(
            "SELECT route_id FROM horsies_claim_routes WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
            &[&capped_qid],
        )
        .await
        .unwrap()
        .get(0);

    let hosted_item = TaskSendItem::new(
        "plain_task",
        fx.period_14d_class,
        br#"{"ok":true}"#.to_vec(),
    );
    let hosted_prep = prepare_task_send(&hosted_item, &PrepareSendConfig::default()).unwrap();
    let hosted_id = match send_task(
        &fx.core,
        StatementLog::Off,
        None,
        &hosted_prep,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let unhosted_item = TaskSendItem::new(
        "capped_task",
        fx.period_14d_class,
        br#"{"ok":false}"#.to_vec(),
    );
    let unhosted_prep = prepare_task_send(&unhosted_item, &PrepareSendConfig::default()).unwrap();
    let unhosted_id = match send_task(
        &fx.core,
        StatementLog::Off,
        None,
        &unhosted_prep,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    // Host ONLY `plain_task`, NOT `capped_task`.
    let plain_task_name_id = fx.ids.task_names["plain_task"];
    let capped_task_name_id = fx.ids.task_names["capped_task"];
    let bodies = RegisteredTaskBodies::from_ids([(plain_task_name_id, ExecutionMode::Isolated)]);

    let req = ClaimAttemptsRequest {
        worker_id: fx.ids.worker_id,
        routes: vec![
            ClaimRouteInput {
                route_id: capped_route,
                queue_id: capped_qid,
                queue_priority: 30,
                execution_mode: ExecutionMode::Isolated,
            },
            ClaimRouteInput {
                route_id: default_route,
                queue_id: default_qid,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            },
        ],
        limit: 4,
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
    };

    let stop = CancellationToken::new();
    let out = run_claim_and_begin_pass(
        &fx.core,
        StatementLog::Off,
        &req,
        &bodies,
        None,
        None,
        &stop,
    )
    .await
    .expect("claim pass succeeds");

    assert_eq!(out.claimed_count, 2);
    assert_eq!(out.missing_body_task_name_ids, vec![capped_task_name_id]);
    assert_eq!(out.ready_to_dispatch.len(), 1);
    assert_eq!(out.ready_to_dispatch[0].task_run_id, hosted_id);
    assert_eq!(
        out.ready_to_dispatch[0].decoded_input.as_deref(),
        Some(br#"{"ok":true}"#.as_slice())
    );

    // Unhosted task was released back to state = 1 with future due_at delay (5s).
    let row = client
        .query_one(
            "SELECT state, due_at > horsies_now() FROM horsies_attempt_queue WHERE task_run_id = $1",
            &[&unhosted_id],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, i16>(0), 1);
    assert!(row.get::<_, bool>(1));

    // Hosted task is in state = 3 (begun).
    let hosted_state: i16 = client
        .query_one(
            "SELECT state FROM horsies_attempt_queue WHERE task_run_id = $1",
            &[&hosted_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(hosted_state, 3);
}

#[tokio::test]
async fn claim_pass_handles_codec_refusal_unstarted_and_erased_input_after_begin() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;

    let default_qid = fx.ids.queues["default"];
    let default_route: i32 = client
        .query_one(
            "SELECT route_id FROM horsies_claim_routes WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
            &[&default_qid],
        )
        .await
        .unwrap()
        .get(0);

    // Encode input with custom header using ErasingCodec (which encodes verbatim with header = 1).
    let mut cfg = PrepareSendConfig::default();
    let custom_codec = ErasingCodec;
    cfg.codec = Some(&custom_codec);

    let item1 = TaskSendItem::new(
        "plain_task",
        fx.period_14d_class,
        br#"{"secret":1}"#.to_vec(),
    );
    let prep1 = prepare_task_send(&item1, &cfg).unwrap();
    let t_refused = match send_task(&fx.core, StatementLog::Off, None, &prep1, SendMode::Fresh)
        .await
        .unwrap()
        .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let bodies = RegisteredTaskBodies::from_ids([(
        fx.ids.task_names["plain_task"],
        ExecutionMode::Isolated,
    )]);
    let req = ClaimAttemptsRequest {
        worker_id: fx.ids.worker_id,
        routes: vec![ClaimRouteInput {
            route_id: default_route,
            queue_id: default_qid,
            queue_priority: 50,
            execution_mode: ExecutionMode::Isolated,
        }],
        limit: 4,
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
    };

    // 1. PanickingCodec fails pre-begin decode -> released unstarted (state = 1), NOT begun!
    let panic_codec = PanickingCodec;
    let out_refused = run_claim_and_begin_pass(
        &fx.core,
        StatementLog::Off,
        &req,
        &bodies,
        Some(&panic_codec),
        None,
        &CancellationToken::new(),
    )
    .await
    .expect("codec refusal handled cleanly");
    assert_eq!(out_refused.codec_refused_task_run_ids, vec![t_refused]);
    assert!(out_refused.ready_to_dispatch.is_empty());
    let state_after_refusal: i16 = client
        .query_one(
            "SELECT state FROM horsies_attempt_queue WHERE task_run_id = $1",
            &[&t_refused],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(state_after_refusal, 1);

    // Move due_at back to now so we can re-claim and test ErasingCodec (ValueErased).
    client
        .execute(
            "UPDATE horsies_attempt_queue SET due_at = horsies_now() WHERE task_run_id = $1",
            &[&t_refused],
        )
        .await
        .unwrap();

    // 2. ErasingCodec returns None (ValueErased) -> proceeds through begin (state = 3)
    //    and reports in erased_input_begun with decoded_input = None!
    let out_erased = run_claim_and_begin_pass(
        &fx.core,
        StatementLog::Off,
        &req,
        &bodies,
        Some(&custom_codec),
        None,
        &CancellationToken::new(),
    )
    .await
    .expect("erased input begins cleanly");
    assert!(out_erased.ready_to_dispatch.is_empty());
    assert_eq!(out_erased.erased_input_begun.len(), 1);
    assert_eq!(out_erased.erased_input_begun[0].task_run_id, t_refused);
    assert!(out_erased.erased_input_begun[0].decoded_input.is_none());
    let state_after_erased: i16 = client
        .query_one(
            "SELECT state FROM horsies_attempt_queue WHERE task_run_id = $1",
            &[&t_refused],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(state_after_erased, 3);
}
