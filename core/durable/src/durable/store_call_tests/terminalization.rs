//! The tests of `broker::terminalization` that use the layer durable.

use perennial_core_db::db::IsolationLevel;
use perennial_core_model::catalog::{AttemptEndedBy, BuiltInCode};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::terminalization::tests::a_backend_waits_for_a_lock;
use perennial_core_store::broker::terminalization::{
    end_task_run_batch, end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem,
    EndTaskRunItemOutcome,
};

/// The same wait for a step task of a workflow run: the end of a step
/// takes the shared advisory lock of its workflow run, then its row. A
/// worker end that meets a recovery end holding the row waits, and then
/// answers that its own end did not apply; the recovery's end stays.
#[tokio::test]
async fn a_step_end_waits_for_a_recovery_end_that_holds_its_row_and_then_does_not_apply() {
    use crate::durable_test_support::graph_harness::{GraphTestHarness, TaskHandlerOutcome};
    use perennial_core_store::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
    };

    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only",
                GraphTaskNodeSpec::new("t.slow"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    for code in BuiltInCode::ALL {
        h.db.client()
            .execute(
                "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
                 SELECT coalesce(max(error_code_id), 0) + 1, $1 \
                 FROM perennial.perennial_error_codes \
                 ON CONFLICT (code) DO NOTHING",
                &[&code.as_str()],
            )
            .await
            .unwrap();
    }
    let _run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let report = h.drive_until_quiescent(None, 30).await;
    let running = &report.running_attempts[0];
    let fence = AttemptFence::new(
        running.claimed.task_run_id,
        running.claimed.claim_generation,
        h.ids.worker_id,
        running.claimed.attempt,
    )
    .unwrap();
    let class = running.claimed.retention_class_id;
    let observer = h.db.connect().await;
    let deadline = h.pool.worker_parent_work_deadline();
    let mut conn = h
        .pool
        .checkout_before(EndBatchOptions::default().checkout_class, deadline)
        .await
        .expect("checkout");
    let mut recovery_tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let recovered = end_task_run_batch_in_tx(
        &mut recovery_tx,
        StatementLog::Off,
        None,
        &[EndTaskRunItem::recovery_worker_lost(fence, class, None)],
        EndBatchOptions::default(),
        deadline,
    )
    .await
    .expect("the recovery end writes in its open transaction");
    assert!(matches!(
        recovered.results[0].1,
        EndTaskRunItemOutcome::Applied { .. }
    ));

    let worker_end = h.finish_running_attempt(
        running,
        TaskHandlerOutcome::ok_json(&serde_json::json!("late")),
        None,
    );
    let recovering = async {
        assert!(
            a_backend_waits_for_a_lock(&observer).await,
            "the step end waits for the row of the recovery"
        );
        recovery_tx
            .commit(deadline)
            .await
            .expect("commit the recovery");
    };
    let ((), ()) = tokio::join!(worker_end, recovering);

    let ended_by: Vec<i16> = observer
        .query(
            "SELECT ended_by FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
            &[&fence.task_run_id],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(ended_by, [AttemptEndedBy::Recovery.to_db_code()]);
    drop(observer);
    h.teardown().await;
}

/// Ending a workflow step task on a capped queue owes both the notice of the
/// free permit of the queue and the wake-up route notice (from
/// arming the owning workflow run).
#[tokio::test]
async fn a_capped_workflow_step_end_owes_its_free_permit_and_wake_up_route_notices() {
    use crate::durable_test_support::graph_harness::GraphTestHarness;
    use perennial_core_store::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
    };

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
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let qid = h.default_queue_id();
    client
        .execute(
            "INSERT INTO perennial.perennial_queue_permit_pools \
             (pool_id, permit_limit, queue_id, kind, stripe_count) VALUES (1, 2, $1, 1, 1)",
            &[&qid],
        )
        .await
        .expect("insert permit pool");
    client
        .execute(
            "INSERT INTO perennial.perennial_queue_permit_stripes \
             (pool_id, stripe, capacity, free) VALUES (1, 0, 2, 2)",
            &[],
        )
        .await
        .expect("insert permit stripe");

    let wf_id = h.start_graph("wf.main", 1, b"{}").await;
    let _dispatched = h.pump_one_wake_up(None).await;
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("claim and begin step task");
    let task_route_id: i32 = client
        .query_one(
            "SELECT route_id FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&running.claimed.task_run_id],
        )
        .await
        .expect("step task route")
        .get(0);
    let held_stripe: Option<i16> = client
        .query_one(
            "SELECT queue_stripe FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&running.claimed.task_run_id],
        )
        .await
        .expect("step task stripe")
        .get(0);
    assert!(
        held_stripe.is_some(),
        "capped workflow step claim must hold a queue permit"
    );
    let wf_version_id = h.ids.workflow_versions[&("wf.main".to_owned(), 1)];
    let wake_up_route_id: i32 = client
        .query_one(
            "SELECT r.route_id \
             FROM perennial.perennial_claim_routes r \
             JOIN perennial.perennial_workflow_versions v \
               ON v.workflow_version_id = r.workflow_version_id \
              AND v.wake_up_queue_id = r.queue_id \
              AND v.execution_mode = r.execution_mode \
             WHERE r.kind = 2 AND r.workflow_version_id = $1",
            &[&wf_version_id],
        )
        .await
        .expect("wake-up route")
        .get(0);
    assert_ne!(task_route_id, wake_up_route_id);

    client
        .execute("DELETE FROM perennial.perennial_notice_outbox", &[])
        .await
        .expect("clear outbox");

    let fence = AttemptFence::new(
        running.claimed.task_run_id,
        running.claimed.claim_generation,
        h.ids.worker_id,
        running.claimed.attempt,
    )
    .expect("fence");
    let ended = end_task_run_batch(
        &h.pool,
        StatementLog::Off,
        None,
        &[EndTaskRunItem::worker_completed(
            fence,
            running.claimed.retention_class_id,
            Some(br#"{"ok":true}"#.to_vec()),
        )],
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("end capped step task");
    assert!(matches!(
        ended.results[0].1,
        EndTaskRunItemOutcome::Applied { .. }
    ));

    let notices: Vec<(String, String)> = client
        .query(
            "SELECT channel, payload FROM perennial.perennial_notice_outbox ORDER BY id",
            &[],
        )
        .await
        .expect("read outbox")
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let permit_channel = format!("perennial_permits_queue_{qid}");
    let wake_up_channel = format!("perennial_route_{wake_up_route_id}");
    assert!(
        notices
            .iter()
            .any(|(ch, pl)| ch == &permit_channel && pl == "permit"),
        "the end tells the free permit on {permit_channel}: {notices:?}"
    );
    assert!(
        notices
            .iter()
            .any(|(ch, _)| ch == &wake_up_channel),
        "capped step end must also owe wake-up route notice {wake_up_channel} for {wf_id}: {notices:?}"
    );
    drop(client);
    h.teardown().await;
}
