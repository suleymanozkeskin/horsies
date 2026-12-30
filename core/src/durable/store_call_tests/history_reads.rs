//! The tests of `broker::history_reads` that use the layer durable.

use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::history_reads::in_transaction::test_reads::assert_reads_as_on_the_pool;
use perennial_core_store::broker::history_reads::read_task_run_detail;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::reads::detail::TaskReadOutcome;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use uuid::Uuid;

#[tokio::test]
async fn a_task_and_a_workflow_run_carry_their_trace_id_live_and_after_their_end() {
    use crate::durable_test_support::graph_harness::GraphTestHarness;
    use perennial_core_store::broker::workflow_reads::{read_workflow_run, WorkflowReadOutcome};
    use perennial_core_store::history::enqueue::TaskSendTrace;
    use perennial_core_store::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
    };
    use perennial_core_store::workflow_engine::start::{
        prepare_workflow_start, PrepareWorkflowStartConfig,
    };
    use perennial_core_store::workflow_engine::start::{WorkflowStartItem, WorkflowStartTrace};
    use perennial_core_store::workflow_engine::start_statement::{
        start_workflow, StartMode, StartWorkflowItemOutcome,
    };

    let fx = TaskSendFixture::new().await;
    let cfg = PrepareSendConfig::default();
    let live_trace = Uuid::from_u128(0xa1a1_a1a1_a1a1_a1a1_a1a1_a1a1_a1a1_a1a1);
    let ended_trace = Uuid::from_u128(0xb2b2_b2b2_b2b2_b2b2_b2b2_b2b2_b2b2_b2b2);

    let mut traced_item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    traced_item.trace = Some(TaskSendTrace {
        trace_id: live_trace,
        trace_carrier: r#"{"traceparent":"00-a1"}"#.to_owned(),
    });
    let untraced_item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let mut ended_item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    ended_item.trace = Some(TaskSendTrace {
        trace_id: ended_trace,
        trace_carrier: r#"{"traceparent":"00-b2"}"#.to_owned(),
    });

    let send = |item: &TaskSendItem| {
        let prep = prepare_task_send(item, &cfg).expect("prepare");
        let core = &fx.core;
        async move {
            match send_task(
                core,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prep,
                SendMode::Fresh,
            )
            .await
            .expect("send")
            .item
            {
                SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
                other => panic!("expected Sent, got {other:?}"),
            }
        }
    };

    let traced_id = send(&traced_item).await;
    let untraced_id = send(&untraced_item).await;
    let ended_id = send(&ended_item).await;
    fx.end_task_run_completed(ended_id, fx.period_14d_class)
        .await;

    let read_trace = |id: Uuid| {
        let core = &fx.core;
        async move {
            match read_task_run_detail(core, StatementLog::Off, id, None, None, None)
                .await
                .expect("read task detail")
            {
                TaskReadOutcome::Found(detail) => detail.run.trace_id,
                other => panic!("expected Found, got {other:?}"),
            }
        }
    };
    assert_eq!(read_trace(traced_id).await, Some(live_trace));
    assert_eq!(read_trace(untraced_id).await, None);
    assert_eq!(read_trace(ended_id).await, Some(ended_trace));

    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "only",
                GraphTaskNodeSpec::new("t.echo"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    let wf_trace = Uuid::from_u128(0xc3c3_c3c3_c3c3_c3c3_c3c3_c3c3_c3c3_c3c3);
    let mut wf_item =
        WorkflowStartItem::new("wf.main", Some(1), h.workflow_class_id, b"{}".to_vec());
    wf_item.trace = Some(WorkflowStartTrace {
        trace_id: wf_trace,
        trace_carrier: r#"{"traceparent":"00-c3"}"#.to_owned(),
    });
    let wf_prep = prepare_workflow_start(&wf_item, &PrepareWorkflowStartConfig::default())
        .expect("prepare workflow start");
    let wf_id = match start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &wf_prep,
        StartMode::Fresh,
    )
    .await
    .expect("start workflow")
    .item
    {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => workflow_run_id,
        other => panic!("expected Started, got {other:?}"),
    };
    let WorkflowReadOutcome::Found(live_wf) =
        read_workflow_run(&h.pool, StatementLog::Off, wf_id, None, None)
            .await
            .expect("read live workflow")
    else {
        panic!("workflow run exists");
    };
    assert_eq!(live_wf.run.trace_id, Some(wf_trace));

    h.drive_until_quiescent(None, 20).await;
    let WorkflowReadOutcome::Found(ended_wf) =
        read_workflow_run(&h.pool, StatementLog::Off, wf_id, None, None)
            .await
            .expect("read ended workflow")
    else {
        panic!("ended workflow run exists");
    };
    assert_eq!(ended_wf.run.trace_id, Some(wf_trace));
    h.teardown().await;
}

#[tokio::test]
async fn a_step_task_run_carries_its_workflow_link_and_a_standalone_run_carries_none() {
    use crate::durable_test_support::graph_harness::GraphTestHarness;
    use perennial_core_store::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
    };

    let fx = TaskSendFixture::new().await;
    let prep = prepare_task_send(
        &TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec()),
        &PrepareSendConfig::default(),
    )
    .expect("prepare");
    let standalone_id = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep,
        SendMode::Fresh,
    )
    .await
    .expect("send")
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let TaskReadOutcome::Found(standalone) =
        read_task_run_detail(&fx.core, StatementLog::Off, standalone_id, None, None, None)
            .await
            .expect("read standalone detail")
    else {
        panic!("standalone run exists");
    };
    assert_eq!(standalone.run.workflow_run_id, None);
    assert_eq!(standalone.run.step_seq, None);

    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only",
                GraphTaskNodeSpec::new("t.echo"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let wf_id = h.start_graph("wf.main", 1, b"{}").await;
    let _dispatched = h.pump_one_wake_up(None).await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let step_task_id: Uuid = sql::query_scalar(
        "SELECT task_run_id FROM perennial.perennial_attempt_queue WHERE workflow_run_id = $1",
    )
    .bind(wf_id)
    .fetch_one(&client)
    .await
    .expect("the dispatched step task");
    let TaskReadOutcome::Found(step_detail) =
        read_task_run_detail(&h.pool, StatementLog::Off, step_task_id, None, None, None)
            .await
            .expect("read step task detail")
    else {
        panic!("step task run exists");
    };
    assert_eq!(step_detail.run.workflow_run_id, Some(wf_id));
    assert_eq!(step_detail.run.step_seq, Some(1));
    assert_reads_as_on_the_pool(&h.pool, step_task_id, None, None).await;
    h.teardown().await;
}
