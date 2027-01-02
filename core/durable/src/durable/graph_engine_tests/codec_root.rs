//! Live PostgreSQL tests of the codec root and the codec role of stored values on real runs.

use crate::durable::frontier::{run_durable_wake_up, DurableRunOptions};
use crate::durable::{DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::codec_root::{drive_tree, tree_harness, TreeKeyCodec};
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome,
};
use crate::durable_test_support::run_end::{durable_spec, try_begin_wake_up_of};
use perennial_core_model::core::value_codec::{CodecContext, CodecRole, CodecRoot, ValueCodec};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::history_reads::{read_task_run_detail, read_task_run_input};
use perennial_core_store::broker::workflow_reads::{
    SucceededEnvelope, WorkflowStepKind, WorkflowStepOutcomeRead, WorkflowStepsReadOutcome,
};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::reads::detail::{
    DecodedValue, TaskReadOutcome, TaskRunLifecycleState,
};
use perennial_core_store::history::rerun::operations::{rerun_task, TaskRerunAnswer};
use perennial_core_store::history::rerun::steps::TaskRerunRequest;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use uuid::Uuid;

const WRONG_ROLE_MARKER: &[u8] = b"decoded-with-another-role";

/// Frames a value with its role.
struct RoleKeyCodec;

impl ValueCodec for RoleKeyCodec {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        let mut framed = context.role.as_str().as_bytes().to_vec();
        framed.push(b':');
        framed.extend_from_slice(data);
        framed
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        let mut prefix = context.role.as_str().as_bytes().to_vec();
        prefix.push(b':');
        match data.strip_prefix(prefix.as_slice()) {
            Some(plain) => Some(plain.to_vec()),
            None => Some(WRONG_ROLE_MARKER.to_vec()),
        }
    }
}

fn decoded(bytes: &[u8]) -> Option<DecodedValue> {
    Some(DecodedValue::Decoded(bytes.to_vec()))
}

/// The stored result of the ended task run `task_run_id`, read through the
/// production history read with no root override.
async fn result_of(
    h: &GraphTestHarness,
    codec: &TreeKeyCodec,
    task_run_id: Uuid,
) -> Option<DecodedValue> {
    let outcome = read_task_run_detail(
        &h.pool,
        StatementLog::Off,
        task_run_id,
        None,
        Some(codec),
        None,
    )
    .await
    .expect("task run detail");
    let TaskReadOutcome::Found(detail) = outcome else {
        panic!("task run {task_run_id} was not found");
    };
    let TaskRunLifecycleState::Ended(end) = detail.state else {
        panic!("task run {task_run_id} has not ended");
    };
    end.result
}

fn is_erased(value: &Option<DecodedValue>) -> bool {
    matches!(value, Some(DecodedValue::Erased(_)))
}

#[tokio::test]
async fn a_value_of_a_child_workflow_hook_is_written_and_read_back_under_the_tree_root() {
    let h = tree_harness().await;
    let codec = TreeKeyCodec::default();
    let tree = drive_tree(&h, &codec).await;

    assert_eq!(
        result_of(&h, &codec, tree.hook_task).await,
        decoded(b"\"hooked\""),
        "the hook of child {} reads under the root {}",
        tree.child,
        tree.root
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_value_of_a_run_inside_a_tree_reads_as_erased_after_the_erasure_of_the_tree_root() {
    let h = tree_harness().await;
    let codec = TreeKeyCodec::default();
    let tree = drive_tree(&h, &codec).await;
    assert_eq!(
        result_of(&h, &codec, tree.hook_task).await,
        decoded(b"\"hooked\"")
    );

    codec.destroy(CodecRoot::workflow_run(tree.root));

    assert!(is_erased(&result_of(&h, &codec, tree.hook_task).await));
    h.teardown().await;
}

#[tokio::test]
async fn the_erasure_of_the_owning_child_workflow_erases_no_value_of_the_tree() {
    let h = tree_harness().await;
    let codec = TreeKeyCodec::default();
    let tree = drive_tree(&h, &codec).await;

    codec.destroy(CodecRoot::workflow_run(tree.child));

    assert_eq!(
        result_of(&h, &codec, tree.hook_task).await,
        decoded(b"\"hooked\""),
        "a child workflow is not the root of its tree"
    );
    h.teardown().await;
}

async fn send_standalone(h: &GraphTestHarness, codec: &TreeKeyCodec) -> Uuid {
    let config = PrepareSendConfig::default().with_codec(codec);
    let item = TaskSendItem::new("t.a", h.task_class_id, b"{\"n\":1}".to_vec());
    let prepared = prepare_task_send(&item, &config).expect("prepare the send");
    let sent = send_task(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send");
    match sent.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

#[tokio::test]
async fn a_value_of_a_top_level_task_run_is_encoded_under_its_own_id() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| {
        TaskHandlerOutcome::ok_bytes(b"\"alone\"".to_vec())
    });
    let codec = TreeKeyCodec::default();
    let task = send_standalone(&h, &codec).await;
    let _ = h.drive_until_quiescent(Some(&codec), 20).await;

    assert_eq!(result_of(&h, &codec, task).await, decoded(b"\"alone\""));
    codec.destroy(CodecRoot::task_run(Uuid::new_v4()));
    assert_eq!(result_of(&h, &codec, task).await, decoded(b"\"alone\""));
    codec.destroy(CodecRoot::task_run(task));
    assert!(is_erased(&result_of(&h, &codec, task).await));
    h.teardown().await;
}

#[tokio::test]
async fn the_values_of_a_rerun_read_as_erased_after_the_erasure_of_its_chain_root() {
    let mut h = GraphTestHarness::default_harness().await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&attempts);
    h.on_task("t.a", move |_| {
        match counted.fetch_add(1, Ordering::SeqCst) {
            0 => TaskHandlerOutcome::fail("USER_ERR", "first run fails"),
            _ => TaskHandlerOutcome::ok_bytes(b"\"rerun\"".to_vec()),
        }
    });
    let codec = TreeKeyCodec::default();
    let source = send_standalone(&h, &codec).await;
    let _ = h.drive_until_quiescent(Some(&codec), 20).await;

    let config = PrepareSendConfig::default().with_codec(&codec);
    let request = TaskRerunRequest::new(source, h.task_class_id, "run it again");
    let rerun = match rerun_task(
        &h.pool,
        StatementLog::Off,
        None,
        &request,
        &config,
        SendMode::Fresh,
    )
    .await
    .expect("rerun")
    {
        TaskRerunAnswer::Enqueued {
            new_task_run_id,
            rerun_root_task_run_id,
            ..
        } => {
            assert_eq!(rerun_root_task_run_id, source);
            new_task_run_id
        }
        other => panic!("expected Enqueued, got {other:?}"),
    };
    let _ = h.drive_until_quiescent(Some(&codec), 20).await;

    assert_eq!(result_of(&h, &codec, rerun).await, decoded(b"\"rerun\""));
    let input = read_task_run_input(&h.pool, StatementLog::Off, rerun, None, Some(&codec), None)
        .await
        .expect("rerun input");
    let TaskReadOutcome::Found(input) = input else {
        panic!("the rerun input was not found");
    };
    assert_eq!(input.input, DecodedValue::Decoded(b"{\"n\":1}".to_vec()));

    codec.destroy(CodecRoot::task_run(source));

    assert!(is_erased(&result_of(&h, &codec, rerun).await));
    let erased_input =
        read_task_run_input(&h.pool, StatementLog::Off, rerun, None, Some(&codec), None)
            .await
            .expect("rerun input");
    let TaskReadOutcome::Found(erased_input) = erased_input else {
        panic!("the rerun input was not found");
    };
    assert!(matches!(erased_input.input, DecodedValue::Erased(_)));
    h.teardown().await;
}

/// The read of the steps of a durable run decodes a recorded value and a
/// published value under the role that their writers gave to the codec.
#[tokio::test]
async fn the_steps_of_a_durable_run_read_each_value_under_the_role_of_its_writer() {
    let config = HarnessConfig::default()
        .with_workflow(durable_spec("dur.values").with_published_value("status"));
    let h = GraphTestHarness::new(config).await;
    let run = h
        .start_graph_with_codec("dur.values", 1, b"{}", Some(&RoleKeyCodec))
        .await;
    let begun = try_begin_wake_up_of(&h, "dur.values")
        .await
        .expect("a wake-up is due");
    let mut options = DurableRunOptions::for_test_url(h.db.url());
    options.codec = Arc::new(RoleKeyCodec);
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        |ctx| {
            Box::pin(async move {
                let _recorded = ctx.record(|| b"\"recorded\"".to_vec()).await?;
                ctx.publish("status", b"\"published\"").await?;
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        },
    )
    .await
    .expect("the wake-up runs");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{report:?}"
    );
    let WorkflowStepsReadOutcome::Found(steps) = h.read_steps(run, Some(&RoleKeyCodec)).await
    else {
        panic!("the steps of run {run} were not found");
    };
    let values: Vec<Option<WorkflowStepOutcomeRead>> =
        steps.into_iter().map(|step| step.outcome).collect();
    let succeeded = |plain: &[u8]| {
        Some(WorkflowStepOutcomeRead::Succeeded {
            value: DecodedValue::Decoded(plain.to_vec()),
        })
    };
    assert_eq!(
        values,
        vec![succeeded(b"\"recorded\""), succeeded(b"\"published\"")]
    );
    h.teardown().await;
}

/// The role of the stored value of each kind of step that is not an output.
#[test]
fn the_kinds_with_a_role_of_their_own_name_it() {
    for (kind, role) in [
        (WorkflowStepKind::SignalWait, CodecRole::SignalPayload),
        (WorkflowStepKind::PublishedValue, CodecRole::PublishedValue),
        (WorkflowStepKind::RecordedValue, CodecRole::RecordedValue),
        (WorkflowStepKind::SignalReply, CodecRole::Reply),
        (WorkflowStepKind::QueuedTask, CodecRole::Output),
    ] {
        assert_eq!(
            kind.succeeded_envelope(),
            SucceededEnvelope::StoredValue(role)
        );
    }
}
