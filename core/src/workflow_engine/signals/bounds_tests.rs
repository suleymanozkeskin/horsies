//! Tests of the bounds of the signal calls: the dedup key, the match key,
//! the reason of a rerun or of an end request, and the payload size.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use super::end_request::{validate_end_request, EndRequestCommand, EndRequestValidationError};
use super::{
    prepare_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
    SignalValidationError,
};

use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::identity::uuid7::mint_workflow_id;
use crate::history::rerun::workflow::{
    validate_rerun, RerunKey, WorkflowRerunError, WorkflowRerunRequest,
};
use crate::workflow_engine::lifecycle::CommandIssuer;

use perennial_core_model::core::defaults::OPERATOR_REASON_MAXIMUM;

const KEY_MAXIMUM: usize = 255;

pub(crate) fn request_with(match_key: SignalMatchKey, dedup: SignalDedup) -> SignalSendRequest {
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
