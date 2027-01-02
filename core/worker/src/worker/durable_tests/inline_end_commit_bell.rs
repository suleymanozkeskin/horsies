//! Tests of `durable::inline_step::cost_proof_tests::commit_bell_and_gating_tests` that use the layer worker.

use perennial_core_durable::durable::inline_step::cost_proof_tests::begin_one_inline_step_in_db;
use perennial_core_durable::durable::inline_step::cost_proof_tests::commit_bell_and_gating_tests::{attempt_of, begun_request_for};
use perennial_core_durable::durable::inline_step::{end_inline_success_autocommit, InlineResult};
use perennial_core_durable::durable::tests::DurableFixture;
use perennial_core_durable::durable::DurableBodyError;
use perennial_core_durable::durable_test_support::proxy_pools::warm_plaintext_proxy_pool;
use perennial_core_db::db::StatementFailure;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use std::sync::Arc;
use std::time::Duration;

async fn wait_for_bell(bell: &tokio::sync::Notify, timeout: Duration) -> bool {
    tokio::time::timeout(timeout, bell.notified()).await.is_ok()
}

/// On `OutcomeUnknown` of the autocommit inline end (TCP cut after server
/// commit, with no retry committing after it), `commit_bell` still rings.
#[tokio::test]
async fn autocommit_inline_end_rings_commit_bell_on_outcome_unknown() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let (leaves, call) = begin_one_inline_step_in_db(&fx, &begun, 1).await;
    let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);
    let proxy_pool = warm_plaintext_proxy_pool(&proxy, fx.db.url()).await;
    let bell = Arc::new(tokio::sync::Notify::new());
    assert!(proxy_pool.ring_at_commits(Arc::clone(&bell)).is_ok());
    proxy.arm(WireFaultRule::ResetOnNextReplyContaining(b"SELECT 1\0"));

    let req = begun_request_for(&fx, &call);
    let attempt = attempt_of(&req, &leaves, &call);
    let result = InlineResult {
        plain: b"\"ok\"".to_vec(),
        stored: call.envelope.clone(),
    };
    let err = end_inline_success_autocommit(
        &proxy_pool,
        StatementLog::Off,
        &attempt,
        &result,
        proxy_pool.worker_parent_work_deadline(),
    )
    .await
    .expect_err("post-commit TCP cut must fail with OutcomeUnknown");
    assert!(
        matches!(
            err,
            DurableBodyError::Broker(BrokerError::Statement(
                StatementFailure::OutcomeUnknown { .. }
            ))
        ),
        "expected OutcomeUnknown, got {err:?}"
    );
    assert!(
        wait_for_bell(&bell, Duration::from_secs(1)).await,
        "commit_bell must ring on OutcomeUnknown of autocommit inline end"
    );
    proxy_pool.close();
}
