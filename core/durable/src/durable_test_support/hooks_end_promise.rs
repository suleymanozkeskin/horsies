//! Helpers of the tests of `workflow_engine::hooks::end_promise_tests`.

use crate::durable::frontier::{run_durable_wake_up, DurableContext, DurableRunOptions};
use crate::durable::wake_up::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};
use crate::durable_test_support::graph_harness::GraphTestHarness;
use crate::durable_test_support::hooks::{begin_durable, BodyFuture};
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::test_support::registries::registration_of;
use std::sync::Arc;
use uuid::Uuid;

/// Runs one durable wake-up of the due run with `body`.
pub(crate) async fn durable_turn(
    h: &GraphTestHarness,
    body: impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
) {
    let begun = begin_durable(h).await;
    let _report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        body,
    )
    .await
    .expect("wake-up");
}

pub async fn scalar(h: &GraphTestHarness, sql: &str, id: Uuid) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client.query_one(sql, &[&id]).await.expect("scalar").get(0)
}

pub async fn one_id(h: &GraphTestHarness, sql: &str, id: Uuid) -> Uuid {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client.query_one(sql, &[&id]).await.expect("id").get(0)
}

/// Claims the due wake-up of `run` and begins it with the crash limit
/// `crash_limit`.
pub(crate) async fn begin_at_crash_limit(h: &GraphTestHarness, run: Uuid, crash_limit: i16) {
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let entry = claim_wake_ups(&h.pool, StatementLog::Off, &request)
        .await
        .expect("claim")
        .claimed
        .into_iter()
        .next()
        .expect("a wake-up is due");
    assert_eq!(entry.workflow_run_id, run);
    let begin = BeginWakeUpRequest {
        workflow_run_id: run,
        retention_class_id: entry.retention_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: entry.claim_generation,
        served_version_ids: None,
        crash_limit: Some(crash_limit),
    };
    let begun = begin_wake_up(&h.pool, StatementLog::Off, &begin)
        .await
        .expect("begin");
    assert!(
        matches!(begun, BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }),
        "{begun:?}"
    );
}
