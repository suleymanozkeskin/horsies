//! Tests of the bounds of the signal calls: the dedup key, the match key,
//! the reason of a rerun or of an end request, and the payload size.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use uuid::Uuid;

use super::end_request::{validate_end_request, EndRequestCommand, EndRequestValidationError};
use super::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalRefusal, SignalSendError,
    SignalSendRequest, SignalSender, SignalValidationError,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::identity::uuid7::mint_workflow_id;
use crate::history::rerun::workflow::{
    validate_rerun, RerunKey, WorkflowRerunError, WorkflowRerunRequest,
};
use crate::workflow_engine::lifecycle::CommandIssuer;
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::OPERATOR_REASON_MAXIMUM;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;

const KEY_MAXIMUM: usize = 255;

fn request_with(match_key: SignalMatchKey, dedup: SignalDedup) -> SignalSendRequest {
    SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: mint_workflow_id().expect("an id"),
            retention_class_id: 1,
        },
        expected: crate::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            "dur.sig".to_owned(),
        ),
        signal_name: "approved".to_owned(),
        payload: b"{}".to_vec(),
        match_key,
        dedup,
        request_id: mint_workflow_id().expect("an id"),
    }
}

#[test]
fn a_dedup_key_of_zero_or_256_bytes_is_refused() {
    for bytes in [0_usize, KEY_MAXIMUM + 1] {
        let request = request_with(SignalMatchKey::NoKey, SignalDedup::ByKey("d".repeat(bytes)));
        assert_eq!(
            prepare_signal(request, SignalSender::Caller).err(),
            Some(SignalValidationError::DedupKeyLength { bytes }),
            "a dedup key of {bytes} bytes"
        );
    }
    for bytes in [1_usize, KEY_MAXIMUM] {
        let request = request_with(SignalMatchKey::NoKey, SignalDedup::ByKey("d".repeat(bytes)));
        assert!(
            prepare_signal(request, SignalSender::Caller).is_ok(),
            "a dedup key of {bytes} bytes passes"
        );
    }
}

#[test]
fn a_match_key_of_zero_or_256_bytes_is_refused() {
    for bytes in [0_usize, KEY_MAXIMUM + 1] {
        let request = request_with(
            SignalMatchKey::Key("m".repeat(bytes)),
            SignalDedup::ByRequestId,
        );
        assert_eq!(
            prepare_signal(request, SignalSender::Caller).err(),
            Some(SignalValidationError::MatchKeyLength { bytes }),
            "a match key of {bytes} bytes"
        );
    }
    for bytes in [1_usize, KEY_MAXIMUM] {
        let request = request_with(
            SignalMatchKey::Key("m".repeat(bytes)),
            SignalDedup::ByRequestId,
        );
        assert!(
            prepare_signal(request, SignalSender::Caller).is_ok(),
            "a match key of {bytes} bytes passes"
        );
    }
}

#[test]
fn a_rerun_or_end_request_reason_outside_one_to_1024_bytes_is_refused() {
    let target = WorkflowRunLocation {
        workflow_run_id: mint_workflow_id().expect("an id"),
        retention_class_id: 1,
    };
    for bytes in [0_usize, OPERATOR_REASON_MAXIMUM + 1] {
        let rerun = WorkflowRerunRequest {
            command_id: mint_workflow_id().expect("an id"),
            source: target,
            operator_reason: "r".repeat(bytes),
            key: RerunKey::Unkeyed,
            trace: None,
        };
        assert!(
            matches!(
                validate_rerun(&rerun),
                Err(WorkflowRerunError::ReasonLength { bytes: seen }) if seen == bytes
            ),
            "a rerun reason of {bytes} bytes"
        );
        let end = EndRequestCommand {
            target,
            window: Duration::from_secs(30),
            command_id: mint_workflow_id().expect("an id"),
            operator_reason: "r".repeat(bytes),
            issuer: CommandIssuer::Operator,
        };
        assert_eq!(
            validate_end_request(&end),
            Err(EndRequestValidationError::ReasonLength { bytes }),
            "an end request reason of {bytes} bytes"
        );
    }
    for bytes in [1_usize, OPERATOR_REASON_MAXIMUM] {
        let rerun = WorkflowRerunRequest {
            command_id: mint_workflow_id().expect("an id"),
            source: target,
            operator_reason: "r".repeat(bytes),
            key: RerunKey::Unkeyed,
            trace: None,
        };
        assert!(
            validate_rerun(&rerun).is_ok(),
            "a rerun reason of {bytes} bytes"
        );
        let end = EndRequestCommand {
            target,
            window: Duration::from_secs(30),
            command_id: mint_workflow_id().expect("an id"),
            operator_reason: "r".repeat(bytes),
            issuer: CommandIssuer::Operator,
        };
        assert_eq!(
            validate_end_request(&end),
            Ok(()),
            "an end request reason of {bytes} bytes"
        );
    }
}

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
) -> Result<crate::workflow_engine::signals::SignalSendAnswer, SignalSendError> {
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
