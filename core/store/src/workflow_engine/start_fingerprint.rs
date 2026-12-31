//! Pre-codec 128-bit request digest derivation for root workflow starts.
//!
//! Computes `perennial_workflow_runs.request_digest` strictly over plain canonical
//! input bytes and the options that the caller gave, BEFORE any
//! [`perennial_core_model::core::value_codec::ValueCodec`] encoding. What a definition fills (the version, the
//! run limit, a retention that the call left out) and the facts of one call
//! (`workflow_run_id`, `started_at`, `trace`) are not in it, so the same keyed
//! start is the same request after a deploy, and whatever the codec does.

use std::ops::Deref;

use uuid::Uuid;

use crate::history::enqueue::OptionSource;
use crate::history::identity::fingerprint::workflow_request_digest;
use crate::workflow_engine::start::{WorkflowStartDeadline, WorkflowStartDue, WorkflowStartItem};

/// Stack-backed binary form of a workflow start's caller-given options
/// (maximum encoded length is `3 + 3 + 17 + 17 = 40` bytes; zero heap allocs).
pub(crate) struct WorkflowStartOptionsFingerprint {
    buf: [u8; 40],
    len: usize,
}

impl WorkflowStartOptionsFingerprint {
    fn new() -> Self {
        Self {
            buf: [0; 40],
            len: 0,
        }
    }

    fn push(&mut self, byte: u8) {
        self.buf[self.len] = byte;
        self.len += 1;
    }

    fn extend(&mut self, bytes: &[u8]) {
        let end = self.len + bytes.len();
        self.buf[self.len..end].copy_from_slice(bytes);
        self.len = end;
    }

    fn push_given_option(&mut self, value: i16, source: OptionSource) {
        match source {
            OptionSource::Caller => {
                self.push(1);
                self.extend(&value.to_be_bytes());
            }
            OptionSource::Definition => self.push(0),
        }
    }
}

impl Deref for WorkflowStartOptionsFingerprint {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

/// Encodes caller-given workflow start options directly from parts into stack
/// storage without requiring a `WorkflowStartItem`.
pub(crate) fn encode_workflow_start_options_parts(
    retention_class_id: i16,
    retention_source: OptionSource,
    priority_override: Option<i16>,
    due: WorkflowStartDue,
    deadline: WorkflowStartDeadline,
) -> WorkflowStartOptionsFingerprint {
    let mut out = WorkflowStartOptionsFingerprint::new();
    out.push_given_option(retention_class_id, retention_source);
    match priority_override {
        None => out.push(0),
        Some(priority) => {
            out.push(1);
            out.extend(&priority.to_be_bytes());
        }
    }
    match due {
        WorkflowStartDue::Immediate => out.push(0),
        WorkflowStartDue::At(at) => {
            out.push(1);
            out.extend(&at.timestamp_micros().to_be_bytes());
        }
        WorkflowStartDue::AfterDelay(delay) => {
            out.push(2);
            out.extend(&delay.as_micros().to_be_bytes());
        }
    }
    match deadline {
        WorkflowStartDeadline::OfVersion => out.push(0),
        WorkflowStartDeadline::At(instant) => {
            out.push(1);
            out.extend(&instant.timestamp_micros().to_be_bytes());
        }
        WorkflowStartDeadline::AfterDue(duration) => {
            out.push(2);
            out.extend(&duration.as_micros().to_be_bytes());
        }
        WorkflowStartDeadline::NoDeadline => out.push(3),
    }
    out
}

/// The binary form of the options that the caller of a start gave. Each option
/// that the caller left out has its own mark.
pub(crate) fn encode_workflow_start_options_fingerprint(
    item: &WorkflowStartItem,
) -> WorkflowStartOptionsFingerprint {
    encode_workflow_start_options_parts(
        item.retention_class_id,
        item.retention_source,
        item.priority_override,
        item.due,
        item.deadline,
    )
}

/// Computes the 128-bit domain-separated `request_digest` for a root workflow
/// start directly from borrowed name, plain input, and options parts.
pub fn compute_workflow_start_digest_parts(
    workflow_name: &str,
    plain_input: &[u8],
    retention_class_id: i16,
    retention_source: OptionSource,
    priority_override: Option<i16>,
    due: WorkflowStartDue,
    deadline: WorkflowStartDeadline,
) -> Uuid {
    let options_fp = encode_workflow_start_options_parts(
        retention_class_id,
        retention_source,
        priority_override,
        due,
        deadline,
    );
    workflow_request_digest(workflow_name, plain_input, &options_fp)
}

/// Computes the 128-bit domain-separated `request_digest` for a root workflow
/// start strictly over plain canonical bytes before [`perennial_core_model::core::value_codec::ValueCodec`] framing.
pub fn compute_workflow_start_digest(item: &WorkflowStartItem) -> Uuid {
    let options_fp = encode_workflow_start_options_fingerprint(item);
    workflow_request_digest(&item.workflow_name, &item.plain_input, &options_fp)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::{DateTime, Utc};

    use super::*;
    use crate::history::enqueue::{DeclaredRunLimitBinding, OptionSource};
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
            &*encode_workflow_start_options_fingerprint(&base),
            &[0_u8, 0, 0, 0][..]
        );
        assert_eq!(
            compute_workflow_start_digest(&base),
            Uuid::parse_str("26f429ee-cd87-8294-79b4-d6676d4401b2").unwrap()
        );

        let mut delayed = base.clone();
        delayed.priority_override = Some(7);
        delayed.due = WorkflowStartDue::AfterDelay(Duration::from_secs(30));
        assert_eq!(
            &*encode_workflow_start_options_fingerprint(&delayed),
            &[0_u8, 1, 0, 7, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01, 0xc9, 0xc3, 0x80, 0][..]
        );
        assert_eq!(
            compute_workflow_start_digest(&delayed),
            Uuid::parse_str("8efd8020-b347-945b-d674-7c9333fbe861").unwrap()
        );
    }

    /// The variants that [`a_fixed_start_keeps_its_options_encoding_and_digest`] leaves out,
    /// written here from the framing: the mark of each option, then its value, big-endian.
    #[test]
    fn each_option_of_a_start_keeps_its_bytes() {
        /// 1_800_000_000_123_456 microseconds.
        const AT: [u8; 8] = [0x00, 0x06, 0x65, 0x17, 0x28, 0x9a, 0x62, 0x40];
        /// 60_000_000 microseconds.
        const A_MINUTE: [u8; 16] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x03, 0x93, 0x87, 0x00];
        let at = DateTime::<Utc>::from_timestamp_micros(1_800_000_000_123_456).expect("a time");
        let bytes_of = |change: &dyn Fn(&mut WorkflowStartItem)| {
            let mut item = WorkflowStartItem::new("orders.flow", Some(1), 1, b"{}".to_vec());
            change(&mut item);
            encode_workflow_start_options_fingerprint(&item).to_vec()
        };

        assert_eq!(
            bytes_of(&|item| {
                item.retention_class_id = 7;
                item.retention_source = OptionSource::Caller;
            }),
            [1, 0, 7, 0, 0, 0]
        );
        assert_eq!(
            bytes_of(&|item| item.due = WorkflowStartDue::At(at)),
            [&[0, 0, 1][..], &AT, &[0]].concat()
        );
        assert_eq!(
            bytes_of(&|item| item.deadline = WorkflowStartDeadline::At(at)),
            [&[0, 0, 0, 1][..], &AT].concat()
        );
        assert_eq!(
            bytes_of(&|item| {
                item.deadline = WorkflowStartDeadline::AfterDue(Duration::from_secs(60));
            }),
            [&[0, 0, 0, 2][..], &A_MINUTE].concat()
        );
        assert_eq!(
            bytes_of(&|item| item.deadline = WorkflowStartDeadline::NoDeadline),
            [0, 0, 0, 3]
        );
    }

    #[test]
    fn workflow_start_digest_makes_zero_heap_allocs() {
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

        let mut item = WorkflowStartItem::new("orders.flow", Some(1), 1, br#"{"id":42}"#.to_vec());
        item.priority_override = Some(7);
        item.due = WorkflowStartDue::AfterDelay(Duration::from_secs(30));
        item.deadline = WorkflowStartDeadline::AfterDue(Duration::from_secs(60));

        let before = alloc_count_of_this_thread();
        let digest = compute_workflow_start_digest(&item);
        let allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            allocs, 0,
            "compute_workflow_start_digest must make 0 heap allocs, got {allocs}"
        );
        assert_ne!(digest, Uuid::nil());
    }
}
