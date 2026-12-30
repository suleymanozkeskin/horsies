//! The tests of `broker::workflow_start` that use the layer durable.

use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::workflow_reads::{read_workflow_run_input, WorkflowReadOutcome};
use perennial_core_store::broker::workflow_start::tests::setup_workflow_fixture;
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, StartLimitDisposition, StartMode, StartWorkflowItemOutcome,
};
use uuid::Uuid;

struct XorCodec(u8);

impl ValueCodec for XorCodec {
    fn encode(&self, data: &[u8], _ctx: &CodecContext) -> Vec<u8> {
        data.iter().map(|b| b ^ self.0).collect()
    }

    fn decode(&self, data: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
        Some(data.iter().map(|b| b ^ self.0).collect())
    }
}

#[tokio::test]
async fn root_graph_and_durable_start_populates_runs_wake_up_feed_codec_and_notice() {
    let fx = setup_workflow_fixture().await;
    let codec = XorCodec(0x3c);
    let cfg = PrepareWorkflowStartConfig::default().with_codec(&codec);

    // 1. Root graph workflow start (deferred build_stage = 2).
    let graph_item = WorkflowStartItem::new(
        "wf.graph",
        Some(1),
        fx.period_class_id,
        br#"{"order":101}"#.to_vec(),
    );
    let prepared_graph = prepare_workflow_start(&graph_item, &cfg).unwrap();
    let graph_ans = start_workflow(
        &fx.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared_graph,
        StartMode::Fresh,
    )
    .await
    .expect("start root graph workflow");

    let (graph_id, graph_route_id) = match graph_ans.item {
        StartWorkflowItemOutcome::Started {
            workflow_run_id,
            version,
            form,
            route_id,
            limit,
            ..
        } => {
            assert_eq!(workflow_run_id, prepared_graph.workflow_run_id);
            assert_eq!(version, 1);
            assert_eq!(form, WorkflowForm::Graph);
            assert_eq!(limit, StartLimitDisposition::Unlimited);
            (workflow_run_id, route_id)
        }
        other => panic!("expected Started, got {other:?}"),
    };

    // Verify perennial_workflow_runs row directly.
    let run_row = fx
        .db
        .client()
        .query_one(
            "SELECT root_workflow_run_id, form, state, build_stage, shape_id, segment, \
                    segment_first_seq, depth, origin, wake_up_state, wake_up_placement, input \
             FROM perennial.perennial_workflow_runs \
             WHERE id = $1 AND retention_class_id = $2",
            &[&graph_id, &fx.period_class_id],
        )
        .await
        .expect("read graph workflow run row");
    assert_eq!(run_row.get::<_, Uuid>("root_workflow_run_id"), graph_id);
    assert_eq!(run_row.get::<_, i16>("form"), 1);
    assert_eq!(run_row.get::<_, i16>("state"), 1);
    assert_eq!(run_row.get::<_, Option<i16>>("build_stage"), Some(2));
    assert_eq!(run_row.get::<_, Option<i32>>("shape_id"), None);
    assert_eq!(run_row.get::<_, Option<i32>>("segment"), None);
    assert_eq!(run_row.get::<_, Option<i32>>("segment_first_seq"), None);
    assert_eq!(run_row.get::<_, i16>("depth"), 0);
    assert_eq!(run_row.get::<_, i16>("origin"), 1);
    assert_eq!(run_row.get::<_, i16>("wake_up_state"), 1);
    assert_eq!(run_row.get::<_, i16>("wake_up_placement"), 1);
    // Stored bytes must be ValueCodec-framed (not raw plaintext).
    assert_ne!(run_row.get::<_, Vec<u8>>("input"), br#"{"order":101}"#);

    // Verify perennial_wake_up_queue entry.
    let wq_row = fx
        .db
        .client()
        .query_one(
            "SELECT state, route_id, priority, retention_class_id \
             FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&graph_id],
        )
        .await
        .expect("read wake_up_queue row");
    assert_eq!(wq_row.get::<_, i16>("state"), 1);
    assert_eq!(wq_row.get::<_, i32>("route_id"), graph_route_id);
    assert_eq!(wq_row.get::<_, i16>("priority"), 40);
    assert_eq!(
        wq_row.get::<_, i16>("retention_class_id"),
        fx.period_class_id
    );

    // Verify packed feed event kind 4 in perennial_feed_pending.
    let feed_row = fx
        .db
        .client()
        .query_one(
            "SELECT event_count, events FROM perennial.perennial_feed_pending ORDER BY seq DESC LIMIT 1",
            &[],
        )
        .await
        .expect("read feed pending");
    assert_eq!(feed_row.get::<_, i16>("event_count"), 1);
    let events_bytes: Vec<u8> = feed_row.get("events");
    let event_kind = i16::from_be_bytes([events_bytes[0], events_bytes[1]]);
    assert_eq!(event_kind, 4);
    assert_eq!(&events_bytes[2..18], graph_id.as_bytes());
    let _typed =
        perennial_core_store::feed::support::assert_pending_events_known(fx.db.url()).await;

    // Verify owed wake-up route notice in perennial_notice_outbox.
    let expected_channel = format!("perennial_route_{graph_route_id}");
    let notice_count: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE channel = $1",
            &[&expected_channel],
        )
        .await
        .expect("count notice outbox")
        .get(0);
    assert!(notice_count >= 1);

    // Verify ValueCodec input decode via read_workflow_run_input.
    let decoded_in = read_workflow_run_input(
        &fx.pool,
        StatementLog::Off,
        graph_id,
        Some(fx.period_class_id),
        Some(&codec),
    )
    .await
    .expect("read workflow input");
    match decoded_in {
        WorkflowReadOutcome::Found(read) => {
            assert_eq!(
                read.input,
                DecodedValue::Decoded(br#"{"order":101}"#.to_vec())
            );
        }
        other => panic!("expected Found input, got {other:?}"),
    }

    // 2. Durable function start with version = None (resolves latest registered v2) on Forever class.
    let durable_item = WorkflowStartItem::new(
        "wf.durable",
        None,
        fx.forever_class_id,
        br#"{"step":"begin"}"#.to_vec(),
    );
    let prepared_durable = prepare_workflow_start(&durable_item, &cfg).unwrap();
    let durable_ans = start_workflow(
        &fx.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared_durable,
        StartMode::Fresh,
    )
    .await
    .expect("start durable function workflow");
    let durable_id = match durable_ans.item {
        StartWorkflowItemOutcome::Started {
            workflow_run_id,
            version,
            form,
            ..
        } => {
            assert_eq!(
                version, 2,
                "version=None must bind newest registered version"
            );
            assert_eq!(form, WorkflowForm::DurableFunction);
            workflow_run_id
        }
        other => panic!("expected Started durable, got {other:?}"),
    };

    let dur_row = fx
        .db
        .client()
        .query_one(
            "SELECT form, build_stage, shape_id, segment, segment_first_seq \
             FROM perennial.perennial_workflow_runs WHERE id = $1 AND retention_class_id = $2",
            &[&durable_id, &fx.forever_class_id],
        )
        .await
        .expect("read durable row");
    assert_eq!(dur_row.get::<_, i16>("form"), 2);
    assert_eq!(dur_row.get::<_, Option<i16>>("build_stage"), None);
    assert_eq!(dur_row.get::<_, Option<i32>>("shape_id"), None);
    assert_eq!(dur_row.get::<_, Option<i32>>("segment"), Some(1));
    assert_eq!(dur_row.get::<_, Option<i32>>("segment_first_seq"), Some(0));

    fx.pool.close();
    fx.db.drop().await;
}
