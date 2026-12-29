//! Pre-codec 128-bit request digest derivation for root workflow starts.
//!
//! Computes `perennial_workflow_runs.request_digest` strictly over plain canonical
//! input bytes and the options that the caller gave, BEFORE any
//! [`crate::ValueCodec`] encoding. What a definition fills (the version, the
//! run limit, a retention that the call left out) and the facts of one call
//! (`workflow_run_id`, `started_at`, `trace`) are not in it, so the same keyed
//! start is the same request after a deploy, and whatever the codec does.

use uuid::Uuid;

use crate::core::history::enqueue::push_given_option;
use crate::core::history::identity::fingerprint::workflow_request_digest;
use crate::workflow_engine::start::{WorkflowStartDeadline, WorkflowStartDue, WorkflowStartItem};

/// The binary form of the options that the caller of a start gave. Each option
/// that the caller left out has its own mark.
pub(crate) fn encode_workflow_start_options_fingerprint(item: &WorkflowStartItem) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    push_given_option(&mut out, item.retention_class_id, item.retention_source);
    match item.priority_override {
        None => out.push(0),
        Some(priority) => {
            out.push(1);
            out.extend_from_slice(&priority.to_be_bytes());
        }
    }
    match item.due {
        WorkflowStartDue::Immediate => out.push(0),
        WorkflowStartDue::At(at) => {
            out.push(1);
            out.extend_from_slice(&at.timestamp_micros().to_be_bytes());
        }
        WorkflowStartDue::AfterDelay(delay) => {
            out.push(2);
            out.extend_from_slice(&delay.as_micros().to_be_bytes());
        }
    }
    match item.deadline {
        WorkflowStartDeadline::OfVersion => out.push(0),
        WorkflowStartDeadline::At(instant) => {
            out.push(1);
            out.extend_from_slice(&instant.timestamp_micros().to_be_bytes());
        }
        WorkflowStartDeadline::AfterDue(duration) => {
            out.push(2);
            out.extend_from_slice(&duration.as_micros().to_be_bytes());
        }
        WorkflowStartDeadline::NoDeadline => out.push(3),
    }
    out
}

/// Computes the 128-bit domain-separated `request_digest` for a root workflow
/// start strictly over plain canonical bytes before [`crate::ValueCodec`] framing.
pub fn compute_workflow_start_digest(item: &WorkflowStartItem) -> Uuid {
    let options_fp = encode_workflow_start_options_fingerprint(item);
    workflow_request_digest(&item.workflow_name, &item.plain_input, &options_fp)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::Utc;

    use super::*;
    use crate::core::history::enqueue::{DeclaredRunLimitBinding, OptionSource};
    use crate::workflow_engine::start::WorkflowStartTrace;

    #[test]
    fn the_digest_holds_the_input_and_the_given_options_and_nothing_that_a_definition_fills() {
        let base = WorkflowStartItem::new("orders.flow", Some(1), 1, br#"{"id":42}"#.to_vec());
        let mut with_ephemerals = base.clone();
        with_ephemerals.workflow_run_id = Some(Uuid::from_u128(99));
        with_ephemerals.started_at = Some(Utc::now());
        with_ephemerals.trace = Some(WorkflowStartTrace {
            trace_id: Uuid::from_u128(123),
            trace_carrier: r#"{"traceparent":"00-1-2-01"}"#.to_owned(),
        });

        let d_base = compute_workflow_start_digest(&base);
        assert_eq!(d_base, compute_workflow_start_digest(&with_ephemerals));

        let mut other_input = base.clone();
        other_input.plain_input = br#"{"id":43}"#.to_vec();
        assert_ne!(d_base, compute_workflow_start_digest(&other_input));

        let mut after_a_deploy = base.clone();
        after_a_deploy.version = Some(2);
        after_a_deploy.retention_class_id = 9;
        after_a_deploy.declared_run_limit = Some(DeclaredRunLimitBinding::whole("orders.limit"));
        assert_eq!(d_base, compute_workflow_start_digest(&after_a_deploy));

        let mut given_retention = base.clone();
        given_retention.retention_source = OptionSource::Caller;
        assert_ne!(d_base, compute_workflow_start_digest(&given_retention));
        given_retention.retention_class_id = 9;
        assert_ne!(d_base, compute_workflow_start_digest(&given_retention));

        let mut given_priority = base.clone();
        given_priority.priority_override = Some(7);
        assert_ne!(d_base, compute_workflow_start_digest(&given_priority));

        let mut delayed = base.clone();
        delayed.due = WorkflowStartDue::AfterDelay(Duration::from_secs(30));
        assert_ne!(d_base, compute_workflow_start_digest(&delayed));

        let mut with_deadline = base.clone();
        with_deadline.deadline = WorkflowStartDeadline::AfterDue(Duration::from_secs(60));
        assert_ne!(d_base, compute_workflow_start_digest(&with_deadline));

        let mut without_deadline = base.clone();
        without_deadline.deadline = WorkflowStartDeadline::NoDeadline;
        assert_ne!(d_base, compute_workflow_start_digest(&without_deadline));
        assert_ne!(
            compute_workflow_start_digest(&with_deadline),
            compute_workflow_start_digest(&without_deadline)
        );
    }

    /// The options encoding and the digest of fixed starts, computed outside
    /// this code from the framing of [`digest_plain_bytes`]: a change of
    /// either turns every repeat of a stored keyed start into a conflict.
    #[test]
    fn a_fixed_start_keeps_its_options_encoding_and_digest() {
        let base = WorkflowStartItem::new("orders.flow", Some(1), 1, br#"{"id":42}"#.to_vec());
        assert_eq!(
            encode_workflow_start_options_fingerprint(&base),
            [0_u8, 0, 0, 0]
        );
        assert_eq!(
            compute_workflow_start_digest(&base),
            Uuid::parse_str("26f429ee-cd87-8294-79b4-d6676d4401b2").unwrap()
        );

        let mut delayed = base.clone();
        delayed.priority_override = Some(7);
        delayed.due = WorkflowStartDue::AfterDelay(Duration::from_secs(30));
        assert_eq!(
            encode_workflow_start_options_fingerprint(&delayed),
            [0_u8, 1, 0, 7, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01, 0xc9, 0xc3, 0x80, 0]
        );
        assert_eq!(
            compute_workflow_start_digest(&delayed),
            Uuid::parse_str("8efd8020-b347-945b-d674-7c9333fbe861").unwrap()
        );
    }
}
