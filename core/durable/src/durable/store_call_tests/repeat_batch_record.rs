//! Tests of the repeat of a batch that committed, when retention removed a record that the answer needs: the leaf of a run, or the key row of an item that the first call answered with the run of its key.

use crate::durable_test_support::graph_harness::{GraphTestHarness, HarnessConfig};
use perennial_core_db::db::CorePool;
use perennial_core_model::core::declarations::{
    RetentionClassDeclaration, RetentionFamily, RetentionKind,
};
use perennial_core_model::core::task::SendOnce;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, send_task_batch, NoticeDrain, SendMode,
};
use perennial_core_store::broker::partition_maintenance::{
    close_eligible_ranges, drop_expired_ranges,
};
use perennial_core_store::broker::repeat::{
    repeat_task_send_batch, repeat_workflow_start_batch, RemovedRecord, RepeatOutcome, RepeatWrite,
};
use perennial_core_store::history::commands::{CloseOptions, DropOptions};
use perennial_core_store::history::enqueue::{
    prepare_task_send, prepare_task_send_batch, PrepareSendConfig, PreparedTaskSendBatch,
    TaskSendBatch, TaskSendItem,
};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PrepareWorkflowStartConfig,
    PreparedWorkflowStartBatch, WorkflowStartBatch, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, start_workflow_batch, StartMode,
};
use std::time::Duration;
use uuid::Uuid;

const LOG: StatementLog = StatementLog::Off;

const NO_DRAIN: NoticeDrain<'static> = NoticeDrain::LeaveInOutbox;

const DAY: Duration = Duration::from_secs(86_400);

/// Closes the id ranges that ended, on the database of `pool`.
async fn close_ranges(pool: &CorePool) {
    let _report = close_eligible_ranges(pool, LOG, &CloseOptions::default())
        .await
        .expect("close the ranges that ended");
}

/// Drops the leaves whose retention passed, on the database of `pool`.
async fn drop_ranges(pool: &CorePool) {
    let _report = drop_expired_ranges(pool, LOG, &DropOptions::default())
        .await
        .expect("drop the ranges whose retention passed");
}

fn plain_send(class: i16) -> TaskSendItem {
    TaskSendItem::new("plain_task", class, b"{}".to_vec())
}

fn sends_of(items: Vec<TaskSendItem>) -> PreparedTaskSendBatch {
    prepare_task_send_batch(&TaskSendBatch::new(items), &PrepareSendConfig::default())
        .expect("a valid batch")
}

#[tokio::test]
async fn the_repeat_of_a_committed_batch_whose_first_leaf_is_dropped_answers_outcome_unknowable() {
    let fx = TaskSendFixture::new().await;
    let batch = sends_of(vec![
        plain_send(fx.period_14d_class),
        plain_send(fx.period_30d_class),
    ]);
    let _sent = send_task_batch(&fx.core, LOG, NO_DRAIN, &batch, SendMode::Fresh)
        .await
        .expect("the first call commits");
    for item in &batch.items {
        let _ended_at = fx
            .end_task_run_completed(item.task_run_id, item.retention_class_id)
            .await;
    }
    let _now = fx.advance_clock(2 * DAY).await;
    close_ranges(&fx.core).await;
    let _now = fx.advance_clock(15 * DAY).await;
    drop_ranges(&fx.core).await;

    let repeated =
        repeat_task_send_batch(&fx.core, LOG, NO_DRAIN, &batch, RepeatWrite::Allowed).await;
    assert!(
        matches!(
            &repeated,
            Ok(RepeatOutcome::OutcomeUnknowable {
                removed: RemovedRecord::IdRange { retention_class_id, .. }
            }) if *retention_class_id == fx.period_14d_class
        ),
        "retention dropped the run of the first item: {repeated:?}"
    );
}

#[tokio::test]
async fn the_repeat_of_a_committed_batch_whose_replayed_key_is_swept_answers_outcome_unknowable() {
    let fx = TaskSendFixture::new().await;
    let mut keyed = plain_send(fx.period_14d_class);
    keyed.once = Some(SendOnce::new("replayed", 3_600).expect("a key"));
    let earlier = prepare_task_send(&keyed, &PrepareSendConfig::default()).expect("a valid send");
    let _sent = send_task(&fx.core, LOG, NO_DRAIN, &earlier, SendMode::Fresh)
        .await
        .expect("an earlier call takes the key");
    let batch = sends_of(vec![keyed, plain_send(fx.period_14d_class)]);
    let first = send_task_batch(&fx.core, LOG, NO_DRAIN, &batch, SendMode::Fresh)
        .await
        .expect("the first call commits");
    let committed =
        repeat_task_send_batch(&fx.core, LOG, NO_DRAIN, &batch, RepeatWrite::Allowed).await;
    assert!(
        matches!(
            &committed,
            Ok(RepeatOutcome::Repaired { first_call_committed: true, answer }) if *answer == first
        ),
        "the key row names the run of the earlier call: {committed:?}"
    );

    let key = earlier.once.as_ref().expect("the key").key_digest;
    let swept =
        sql::query("DELETE FROM perennial.perennial_idempotency_keys WHERE key_digest = $1")
            .bind(key)
            .execute(&fx.pool)
            .await
            .expect("sweep the key row");
    assert_eq!(swept.rows_affected(), 1);
    let repeated =
        repeat_task_send_batch(&fx.core, LOG, NO_DRAIN, &batch, RepeatWrite::Allowed).await;
    assert!(
        matches!(
            &repeated,
            Ok(RepeatOutcome::OutcomeUnknowable {
                removed: RemovedRecord::KeyOfItem { key_digest }
            }) if *key_digest == key
        ),
        "no record says which run the first item was answered with: {repeated:?}"
    );
}

/// The retention class below the class of the harness (14 days).
const CLASS_BELOW: RetentionKind = RetentionKind::Period { days: 3 };

fn graph_start(class: i16) -> WorkflowStartItem {
    WorkflowStartItem::new("wf.main", Some(1), class, b"{}".to_vec())
}

fn starts_of(items: Vec<WorkflowStartItem>) -> PreparedWorkflowStartBatch {
    prepare_workflow_start_batch(
        &WorkflowStartBatch::new(items),
        &PrepareWorkflowStartConfig::default(),
    )
    .expect("a valid start batch")
}

async fn end_workflow_run(h: &GraphTestHarness, run: Uuid, class: i16) {
    let status: String = h
        .db
        .client()
        .query_one(
            "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
            &[&run, &class],
        )
        .await
        .expect("end the workflow run")
        .get(0);
    assert_eq!(status, "ENDED");
}

#[tokio::test]
async fn the_repeat_of_a_committed_start_batch_whose_first_leaf_is_dropped_answers_outcome_unknowable(
) {
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow_class_below(CLASS_BELOW))
        .await;
    h.install_test_clock().await;
    let below = h.ids.retention_classes[&RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: CLASS_BELOW,
    }];
    let batch = starts_of(vec![graph_start(below), graph_start(h.workflow_class_id)]);
    let _started = start_workflow_batch(&h.pool, LOG, NO_DRAIN, &batch, StartMode::Fresh)
        .await
        .expect("the first call commits");
    for item in &batch.items {
        end_workflow_run(&h, item.workflow_run_id, item.retention_class_id).await;
    }
    h.advance_clock(2 * 86_400).await;
    close_ranges(&h.pool).await;
    h.advance_clock(5 * 86_400).await;
    drop_ranges(&h.pool).await;

    let repeated = repeat_workflow_start_batch(&h.pool, LOG, NO_DRAIN, &batch).await;
    assert!(
        matches!(
            &repeated,
            Ok(RepeatOutcome::OutcomeUnknowable {
                removed: RemovedRecord::IdRange { retention_class_id, .. }
            }) if *retention_class_id == below
        ),
        "retention dropped the run of the first item: {repeated:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_repeat_of_a_committed_start_batch_whose_replayed_key_is_swept_answers_outcome_unknowable(
) {
    let h = GraphTestHarness::default_harness().await;
    let mut keyed = graph_start(h.workflow_class_id);
    keyed.once = Some(SendOnce::new("replayed", 3_600).expect("a key"));
    let earlier = prepare_workflow_start(&keyed, &PrepareWorkflowStartConfig::default())
        .expect("a valid start");
    let _started = start_workflow(&h.pool, LOG, NO_DRAIN, &earlier, StartMode::Fresh)
        .await
        .expect("an earlier call takes the key");
    let batch = starts_of(vec![keyed, graph_start(h.workflow_class_id)]);
    let first = start_workflow_batch(&h.pool, LOG, NO_DRAIN, &batch, StartMode::Fresh)
        .await
        .expect("the first call commits");
    let committed = repeat_workflow_start_batch(&h.pool, LOG, NO_DRAIN, &batch).await;
    assert!(
        matches!(
            &committed,
            Ok(RepeatOutcome::Repaired { first_call_committed: true, answer }) if *answer == first
        ),
        "the key row names the run of the earlier call: {committed:?}"
    );

    let key = earlier.once.as_ref().expect("the key").key_digest;
    let swept =
        h.db.client()
            .execute(
                "DELETE FROM perennial.perennial_idempotency_keys WHERE key_digest = $1",
                &[&key],
            )
            .await
            .expect("sweep the key row");
    assert_eq!(swept, 1);
    let repeated = repeat_workflow_start_batch(&h.pool, LOG, NO_DRAIN, &batch).await;
    assert!(
        matches!(
            &repeated,
            Ok(RepeatOutcome::OutcomeUnknowable {
                removed: RemovedRecord::KeyOfItem { key_digest }
            }) if *key_digest == key
        ),
        "no record says which run the first item was answered with: {repeated:?}"
    );
    h.teardown().await;
}
