//! The tests of `workflow_engine::signals::bounds_tests` that use the layer durable.

use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::signals::bounds_tests::request_with;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalRefusal, SignalSendError,
    SignalSender,
};
use uuid::Uuid;

/// A harness with a durable function `dur.sig` that declares the signal `approved`.
async fn signal_fixture() -> (GraphTestHarness, Uuid) {
    let spec = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph("dur.sig")
    }
    .with_signal("approved", 16);
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    (h, run)
}

async fn send_payload(
    h: &GraphTestHarness,
    run: Uuid,
    payload: Vec<u8>,
) -> Result<perennial_core_store::workflow_engine::signals::SignalSendAnswer, SignalSendError> {
    let mut request = request_with(SignalMatchKey::NoKey, SignalDedup::ByRequestId);
    request.target = WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    };
    request.payload = payload;
    let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid request");
    send_signal(&h.pool, StatementLog::Off, None, None, &prepared).await
}

#[tokio::test]
async fn a_signal_payload_over_the_registered_limit_is_refused() {
    let (h, run) = signal_fixture().await;
    h.db.client()
        .batch_execute("UPDATE perennial.perennial_cluster_settings SET stored_value_limit = 1024")
        .await
        .expect("lower the registered limit");
    let refused = send_payload(&h, run, vec![b'x'; 2048]).await;
    assert!(
        matches!(
            refused,
            Err(SignalSendError::Refused(SignalRefusal::PayloadOverLimit {
                limit_bytes: 1024,
                ..
            }))
        ),
        "the send refuses a payload over the registered limit: {refused:?}"
    );
    let at_the_limit = send_payload(&h, run, vec![b'x'; 512]).await;
    assert!(
        at_the_limit.is_ok(),
        "a payload under the limit is accepted: {at_the_limit:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_value_over_the_hard_cap_is_refused_value_too_large() {
    let (h, run) = signal_fixture().await;
    h.db.client()
        .batch_execute(&format!(
            "UPDATE perennial.perennial_cluster_settings SET stored_value_limit = {STORED_VALUE_MAXIMUM}"
        ))
        .await
        .expect("raise the registered limit to the cap");
    let over_the_cap = vec![0_u8; STORED_VALUE_MAXIMUM + 1];
    let refused = send_payload(&h, run, over_the_cap).await;
    assert!(
        matches!(
            refused,
            Err(SignalSendError::Refused(SignalRefusal::PayloadOverLimit { limit_bytes, .. }))
                if limit_bytes == STORED_VALUE_MAXIMUM
        ),
        "a payload over the engine cap is refused at the cap: {refused:?}"
    );
    h.teardown().await;
}
