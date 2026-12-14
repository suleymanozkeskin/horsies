//! Request digests and version-1 canonical enqueue-command fingerprint.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::core::value_codec::digest_plain_bytes;

/// Domain tag for task send/fire 128-bit request digests.
pub const DOMAIN_TASK_REQUEST_DIGEST: &[u8] = b"horsies:0.9:task_request";

/// Domain tag for task rerun (`origin = 3`) 128-bit request digests.
pub const DOMAIN_TASK_RERUN_REQUEST_DIGEST: &[u8] = b"horsies:0.9:task_rerun_request";

/// Domain tag for workflow start/fire/rerun 128-bit request digests.
pub const DOMAIN_WORKFLOW_REQUEST_DIGEST: &[u8] = b"horsies:0.9:workflow_request";

/// Domain tag for workflow run rerun (`origin = 4`) 128-bit request digests.
pub const DOMAIN_WORKFLOW_RERUN_REQUEST_DIGEST: &[u8] = b"horsies:0.9:workflow_rerun_request";

/// Domain tag for deterministic synthetic codec roots of stored schedule inputs.
pub const DOMAIN_SCHEDULE_CODEC_ROOT: &[u8] = b"horsies:0.9:schedule_codec_root";

/// Domain tag for schedule target + constant plain input 128-bit request digests.
pub const DOMAIN_SCHEDULE_REQUEST_DIGEST: &[u8] = b"horsies:0.9:schedule_request";

/// Derive the deterministic [`crate::core::value_codec::CodecRoot::Schedule`]
/// for a schedule's stored constant input (`CodecRole::StoredScheduleInput`).
pub fn schedule_codec_root(schedule_name: &str) -> crate::core::value_codec::CodecRoot {
    crate::core::value_codec::CodecRoot::Schedule(digest_plain_bytes(
        DOMAIN_SCHEDULE_CODEC_ROOT,
        &[schedule_name.as_bytes()],
    ))
}

/// Compute the 128-bit domain-separated `request_digest` for a task-targeted
/// schedule strictly over the target name, plain canonical input bytes, and
/// fire options BEFORE any [`crate::ValueCodec`] encoding.
pub fn schedule_task_request_digest(
    task_name: &str,
    plain_input_bytes: &[u8],
    priority: Option<i16>,
    deadline_after_us: Option<i64>,
    retention_class_id: i16,
) -> Uuid {
    let mut opts = Vec::with_capacity(14);
    opts.push(1_u8); // target_kind = task
    opts.extend_from_slice(&retention_class_id.to_be_bytes());
    match priority {
        Some(p) => {
            opts.push(1);
            opts.extend_from_slice(&p.to_be_bytes());
        }
        None => opts.push(0),
    }
    match deadline_after_us {
        Some(us) => {
            opts.push(1);
            opts.extend_from_slice(&us.to_be_bytes());
        }
        None => opts.push(0),
    }
    digest_plain_bytes(
        DOMAIN_SCHEDULE_REQUEST_DIGEST,
        &[task_name.as_bytes(), plain_input_bytes, &opts],
    )
}

/// Compute the 128-bit domain-separated `request_digest` for a workflow-targeted
/// schedule strictly over the workflow name, plain canonical input bytes, and
/// retention class BEFORE any [`crate::ValueCodec`] encoding.
pub fn schedule_workflow_request_digest(
    workflow_name: &str,
    plain_input_bytes: &[u8],
    retention_class_id: i16,
) -> Uuid {
    let mut opts = Vec::with_capacity(3);
    opts.push(2_u8); // target_kind = workflow
    opts.extend_from_slice(&retention_class_id.to_be_bytes());
    digest_plain_bytes(
        DOMAIN_SCHEDULE_REQUEST_DIGEST,
        &[workflow_name.as_bytes(), plain_input_bytes, &opts],
    )
}

/// Compute the 128-bit domain-separated request digest (`Uuid`) for a task
/// request strictly over plain canonical bytes before any [`crate::ValueCodec`]
/// encoding.
pub fn task_request_digest(
    task_name: &str,
    plain_input_bytes: &[u8],
    options_fingerprint: &[u8],
) -> Uuid {
    digest_plain_bytes(
        DOMAIN_TASK_REQUEST_DIGEST,
        &[task_name.as_bytes(), plain_input_bytes, options_fingerprint],
    )
}

/// Compute the 128-bit domain-separated request digest (`Uuid`) for a task
/// rerun (`origin = 3`) strictly over plain canonical bytes and rerun lineage
/// before any [`crate::ValueCodec`] encoding.
pub fn task_rerun_request_digest(
    task_name: &str,
    plain_input_bytes: &[u8],
    options_fingerprint: &[u8],
    rerun_of_task_run_id: Uuid,
    rerun_root_task_run_id: Uuid,
) -> Uuid {
    digest_plain_bytes(
        DOMAIN_TASK_RERUN_REQUEST_DIGEST,
        &[
            task_name.as_bytes(),
            plain_input_bytes,
            options_fingerprint,
            rerun_of_task_run_id.as_bytes(),
            rerun_root_task_run_id.as_bytes(),
        ],
    )
}

/// Compute the 128-bit domain-separated request digest (`Uuid`) for a workflow
/// start request strictly over plain canonical bytes before any
/// [`crate::ValueCodec`] encoding.
pub fn workflow_request_digest(
    workflow_name: &str,
    version: i16,
    plain_input_bytes: &[u8],
    options_fingerprint: &[u8],
) -> Uuid {
    let version_bytes = version.to_be_bytes();
    digest_plain_bytes(
        DOMAIN_WORKFLOW_REQUEST_DIGEST,
        &[
            workflow_name.as_bytes(),
            &version_bytes,
            plain_input_bytes,
            options_fingerprint,
        ],
    )
}

/// Compute the 128-bit domain-separated request digest (`Uuid`) of a workflow
/// run rerun over plain canonical bytes before any [`crate::ValueCodec`]
/// encoding: the workflow, its version, the input, the source run and the
/// rerun chain root. Its own domain keeps a keyed rerun from replaying a keyed
/// start of the same key and input.
pub fn workflow_rerun_request_digest(
    workflow_name: &str,
    version: i16,
    plain_input_bytes: &[u8],
    rerun_of_workflow_run_id: Uuid,
    rerun_root_workflow_run_id: Uuid,
) -> Uuid {
    let version_bytes = version.to_be_bytes();
    digest_plain_bytes(
        DOMAIN_WORKFLOW_RERUN_REQUEST_DIGEST,
        &[
            workflow_name.as_bytes(),
            &version_bytes,
            plain_input_bytes,
            rerun_of_workflow_run_id.as_bytes(),
            rerun_root_workflow_run_id.as_bytes(),
        ],
    )
}

pub const COMMAND_FINGERPRINT_VERSION: i16 = 1;

#[derive(Debug, thiserror::Error)]
pub enum FingerprintError {
    #[error("task_name must be non-empty")]
    EmptyTaskName,
    #[error("queue_name must be non-empty")]
    EmptyQueueName,
    #[error("priority must be between 1 and 100")]
    InvalidPriority,
    #[error("enqueue_delay_seconds must be non-negative")]
    InvalidEnqueueDelay,
    #[error("retention_class_key must be non-empty")]
    EmptyRetentionClass,
    #[error("rerun source and root must be present together")]
    IncompleteRerunLineage,
    #[error("canonical JSON serialization failed: {0}")]
    Serialization(#[from] serde_json::Error),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnqueueCommandV1 {
    task_name: String,
    queue_name: String,
    priority: i32,
    /// The version-1 element of the positional arguments. A task takes
    /// keyword arguments only, so every send passes `None`. (In 0.6 and 0.7
    /// a workflow node passed its stored args text, `"[]"` for a node that
    /// those versions wrote.) The field keeps its place in the canonical
    /// array, so no version-1 digest changes.
    positional_args_json: Option<String>,
    input_json: Option<String>,
    good_until: Option<DateTime<Utc>>,
    enqueue_delay_seconds: Option<i64>,
    task_options_json: Option<String>,
    retention_class_key: String,
    retain_rerun_input: bool,
    rerun_of_task_id: Option<Uuid>,
    rerun_root_task_id: Option<Uuid>,
}

impl EnqueueCommandV1 {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        task_name: impl Into<String>,
        queue_name: impl Into<String>,
        priority: i32,
        positional_args_json: Option<String>,
        input_json: Option<String>,
        good_until: Option<DateTime<Utc>>,
        enqueue_delay_seconds: Option<i64>,
        task_options_json: Option<String>,
        retention_class_key: impl Into<String>,
        retain_rerun_input: bool,
        rerun_of_task_id: Option<Uuid>,
        rerun_root_task_id: Option<Uuid>,
    ) -> Result<Self, FingerprintError> {
        let command = Self {
            task_name: task_name.into(),
            queue_name: queue_name.into(),
            priority,
            positional_args_json,
            input_json,
            good_until,
            enqueue_delay_seconds,
            task_options_json,
            retention_class_key: retention_class_key.into(),
            retain_rerun_input,
            rerun_of_task_id,
            rerun_root_task_id,
        };
        command.validate()?;
        Ok(command)
    }

    fn validate(&self) -> Result<(), FingerprintError> {
        if self.task_name.is_empty() {
            return Err(FingerprintError::EmptyTaskName);
        }
        if self.queue_name.is_empty() {
            return Err(FingerprintError::EmptyQueueName);
        }
        if !(1..=100).contains(&self.priority) {
            return Err(FingerprintError::InvalidPriority);
        }
        if self
            .enqueue_delay_seconds
            .is_some_and(|seconds| seconds < 0)
        {
            return Err(FingerprintError::InvalidEnqueueDelay);
        }
        if self.retention_class_key.is_empty() {
            return Err(FingerprintError::EmptyRetentionClass);
        }
        if self.rerun_of_task_id.is_some() != self.rerun_root_task_id.is_some() {
            return Err(FingerprintError::IncompleteRerunLineage);
        }
        Ok(())
    }

    pub fn canonical_bytes(&self) -> Result<Vec<u8>, FingerprintError> {
        self.validate()?;
        serde_json::to_vec(&Value::Array(vec![
            Value::from(COMMAND_FINGERPRINT_VERSION),
            Value::from(self.task_name.clone()),
            Value::from(self.queue_name.clone()),
            Value::from(self.priority),
            option_string_value(&self.positional_args_json),
            option_string_value(&self.input_json),
            self.good_until
                .map(|value| Value::from(value.format("%Y-%m-%dT%H:%M:%S%.6f+00:00").to_string()))
                .unwrap_or(Value::Null),
            self.enqueue_delay_seconds
                .map(Value::from)
                .unwrap_or(Value::Null),
            option_string_value(&self.task_options_json),
            Value::from(self.retention_class_key.clone()),
            Value::from(self.retain_rerun_input),
            self.rerun_of_task_id
                .map(|value| Value::from(value.to_string()))
                .unwrap_or(Value::Null),
            self.rerun_root_task_id
                .map(|value| Value::from(value.to_string()))
                .unwrap_or(Value::Null),
        ]))
        .map_err(FingerprintError::from)
    }

    pub fn fingerprint(&self) -> Result<[u8; 32], FingerprintError> {
        let digest = Sha256::digest(self.canonical_bytes()?);
        Ok(digest.into())
    }
}

fn option_string_value(value: &Option<String>) -> Value {
    value.clone().map(Value::from).unwrap_or(Value::Null)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[allow(clippy::too_many_arguments)]
    fn command(
        task_name: &str,
        queue_name: &str,
        priority: i32,
        delay: Option<i64>,
        class_key: &str,
        source: Option<Uuid>,
        root: Option<Uuid>,
    ) -> Result<EnqueueCommandV1, FingerprintError> {
        EnqueueCommandV1::new(
            task_name,
            queue_name,
            priority,
            Some("[1,2]".to_owned()),
            Some("{\"a\":true}".to_owned()),
            DateTime::parse_from_rfc3339("2026-08-07T12:00:00Z")
                .ok()
                .map(|value| value.with_timezone(&Utc)),
            delay,
            Some("{}".to_owned()),
            class_key,
            true,
            source,
            root,
        )
    }

    #[test]
    fn invalid_fingerprint_commands_cannot_be_constructed() {
        assert!(matches!(
            command("", "default", 50, Some(0), "finite", None, None),
            Err(FingerprintError::EmptyTaskName)
        ));
        assert!(matches!(
            command("task", "", 50, Some(0), "finite", None, None),
            Err(FingerprintError::EmptyQueueName)
        ));
        for priority in [0, 101] {
            assert!(matches!(
                command("task", "default", priority, Some(0), "finite", None, None),
                Err(FingerprintError::InvalidPriority)
            ));
        }
        assert!(matches!(
            command("task", "default", 50, Some(-1), "finite", None, None),
            Err(FingerprintError::InvalidEnqueueDelay)
        ));
        assert!(matches!(
            command("task", "default", 50, Some(0), "", None, None),
            Err(FingerprintError::EmptyRetentionClass)
        ));
        assert!(matches!(
            command(
                "task",
                "default",
                50,
                Some(0),
                "finite",
                Some(Uuid::nil()),
                None,
            ),
            Err(FingerprintError::IncompleteRerunLineage)
        ));
    }

    #[test]
    fn every_fingerprint_field_changes_the_digest() {
        let base = command("task", "default", 50, Some(0), "finite", None, None).unwrap();
        let base_digest = base.fingerprint().unwrap();
        let changed = [
            command("other", "default", 50, Some(0), "finite", None, None).unwrap(),
            command("task", "bulk", 50, Some(0), "finite", None, None).unwrap(),
            command("task", "default", 51, Some(0), "finite", None, None).unwrap(),
            command("task", "default", 50, Some(1), "finite", None, None).unwrap(),
            command("task", "default", 50, Some(0), "other", None, None).unwrap(),
            command(
                "task",
                "default",
                50,
                Some(0),
                "finite",
                Some(Uuid::nil()),
                Some(Uuid::nil()),
            )
            .unwrap(),
        ];
        for command in changed {
            assert_ne!(command.fingerprint().unwrap(), base_digest);
        }
    }

    #[test]
    fn task_and_workflow_request_digests_are_domain_separated_and_framed() {
        let base = task_request_digest("orders.charge", br#"{"amt":10}"#, b"opt1");
        assert_eq!(
            base,
            task_request_digest("orders.charge", br#"{"amt":10}"#, b"opt1")
        );
        assert_ne!(
            base,
            task_request_digest("orders.refund", br#"{"amt":10}"#, b"opt1")
        );
        assert_ne!(
            base,
            task_request_digest("orders.charge", br#"{"amt":11}"#, b"opt1")
        );
        assert_ne!(
            base,
            task_request_digest("orders.charge", br#"{"amt":10}"#, b"opt2")
        );
        // Boundary framing prevents concatenation ambiguity.
        assert_ne!(
            task_request_digest("ab", b"c", b"d"),
            task_request_digest("a", b"bc", b"d")
        );
        // Workflow request digest separates domain and version.
        let wf_v1 = workflow_request_digest("orders.charge", 1, br#"{"amt":10}"#, b"opt1");
        let wf_v2 = workflow_request_digest("orders.charge", 2, br#"{"amt":10}"#, b"opt1");
        assert_ne!(wf_v1, base);
        assert_ne!(wf_v1, wf_v2);

        // Schedule codec roots and request digests are deterministic and domain-separated.
        let root_a = schedule_codec_root("nightly");
        assert_eq!(root_a, schedule_codec_root("nightly"));
        assert_ne!(root_a, schedule_codec_root("hourly"));

        let sched_a =
            schedule_task_request_digest("orders.charge", br#"{"amt":10}"#, Some(50), None, 1);
        assert_eq!(
            sched_a,
            schedule_task_request_digest("orders.charge", br#"{"amt":10}"#, Some(50), None, 1)
        );
        assert_ne!(
            sched_a,
            schedule_task_request_digest("orders.charge", br#"{"amt":11}"#, Some(50), None, 1)
        );
        assert_ne!(
            sched_a,
            schedule_task_request_digest("orders.charge", br#"{"amt":10}"#, Some(40), None, 1)
        );
        assert_ne!(
            sched_a,
            schedule_workflow_request_digest("orders.charge", br#"{"amt":10}"#, 1)
        );
    }

    /// The request digest of a fixed send, computed outside this code from
    /// the framing of [`digest_plain_bytes`]. A change of the digest changes
    /// the replay and conflict answer of every keyed send.
    #[test]
    fn a_task_request_digest_of_a_fixed_send_keeps_its_released_value() {
        let options_fingerprint = [0_u8, 0, 50, 0, 3, 0, 1];
        assert_eq!(
            task_request_digest(
                "billing.charge",
                br#"{"amount":1e-06}"#,
                &options_fingerprint
            ),
            Uuid::parse_str("c82c76fb-8dd0-50ab-f4d2-962e5996ee5b").unwrap()
        );
    }
}
