//! Pre-codec 128-bit request digest derivation for root workflow starts.
//!
//! Computes `horsies_workflow_runs.request_digest` strictly over plain canonical
//! input bytes and logical start options BEFORE any [`crate::ValueCodec`]
//! encoding, excluding ephemeral call metadata (`workflow_run_id`, `started_at`,
//! `trace`) so identical keyed starts replay deterministically regardless of
//! codec nonces or client timestamps.

use uuid::Uuid;

use crate::core::history::identity::fingerprint::workflow_request_digest;
use crate::workflow_engine::start::{WorkflowStartDeadline, WorkflowStartDue, WorkflowStartItem};

/// Deterministic binary encoding of logical root-start options (excluding
/// ephemeral `workflow_run_id`, `started_at`, and `trace`).
pub(crate) fn encode_workflow_start_options_fingerprint(item: &WorkflowStartItem) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(&item.retention_class_id.to_be_bytes());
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
    match &item.declared_run_limit {
        None => out.push(0),
        Some(limit) => {
            out.push(1);
            out.extend_from_slice(&(limit.limit_name.len() as u32).to_be_bytes());
            out.extend_from_slice(limit.limit_name.as_bytes());
            out.extend_from_slice(&limit.keying.scope().as_i16().to_be_bytes());
            out.extend_from_slice(limit.limit_key_digest.as_bytes());
        }
    }
    out
}

/// Computes the 128-bit domain-separated `request_digest` for a root workflow
/// start strictly over plain canonical bytes before [`crate::ValueCodec`] framing.
///
/// When `item.version` is `None` (resolve latest registered version at start
/// time), version `0` is hashed so the pre-codec digest stays deterministic and
/// distinct from any pinned version (`>= 1`).
pub fn compute_workflow_start_digest(item: &WorkflowStartItem) -> Uuid {
    let options_fp = encode_workflow_start_options_fingerprint(item);
    let version_code = item.version.unwrap_or(0);
    workflow_request_digest(
        &item.workflow_name,
        version_code,
        &item.plain_input,
        &options_fp,
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::Utc;

    use super::*;
    use crate::core::history::enqueue::DeclaredRunLimitBinding;
    use crate::workflow_engine::start::WorkflowStartTrace;

    #[test]
    fn digest_ignores_ephemeral_fields_and_distinguishes_logical_options() {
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

        let mut other_version = base.clone();
        other_version.version = Some(2);
        assert_ne!(d_base, compute_workflow_start_digest(&other_version));

        let mut latest_version = base.clone();
        latest_version.version = None;
        assert_ne!(d_base, compute_workflow_start_digest(&latest_version));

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

        let mut with_limit = base.clone();
        with_limit.declared_run_limit = Some(DeclaredRunLimitBinding::whole("orders.limit"));
        assert_ne!(d_base, compute_workflow_start_digest(&with_limit));
    }

    /// The options encoding and the digest of fixed starts, computed outside
    /// this code from the framing of [`digest_plain_bytes`]: a change of
    /// either turns every repeat of a keyed start that an earlier release
    /// stored into a conflict.
    #[test]
    fn a_fixed_start_keeps_its_released_options_encoding_and_digest() {
        let base = WorkflowStartItem::new("orders.flow", Some(1), 1, br#"{"id":42}"#.to_vec());
        assert_eq!(
            encode_workflow_start_options_fingerprint(&base),
            [0_u8, 1, 0, 0, 0, 0]
        );
        assert_eq!(
            compute_workflow_start_digest(&base),
            Uuid::parse_str("df4dd610-4f7c-35d6-f6dd-9e2a40af933c").unwrap()
        );

        let mut latest = base.clone();
        latest.version = None;
        assert_eq!(
            compute_workflow_start_digest(&latest),
            Uuid::parse_str("8e0102a2-ded4-0f6d-dccf-506d2230d434").unwrap()
        );

        let mut delayed = base.clone();
        delayed.priority_override = Some(7);
        delayed.due = WorkflowStartDue::AfterDelay(Duration::from_secs(30));
        assert_eq!(
            encode_workflow_start_options_fingerprint(&delayed),
            [
                0_u8, 1, 1, 0, 7, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01, 0xc9, 0xc3, 0x80, 0,
                0
            ]
        );
        assert_eq!(
            compute_workflow_start_digest(&delayed),
            Uuid::parse_str("d00412dc-cfa4-dff9-ce03-f1b935692852").unwrap()
        );
    }
}
