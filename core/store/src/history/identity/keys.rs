//! Exact-byte scoped idempotency keys and 128-bit domain-separated key digests.

use chrono::Duration;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use perennial_core_model::core::keys::IDEMPOTENCY_KEY_MAX_BYTES;
use perennial_core_model::core::value_codec::digest_plain_bytes;

/// Domain tag for task run idempotency keys (`perennial_idempotency_keys`, subject kind 1).
pub const DOMAIN_TASK_IDEMPOTENCY_KEY: &[u8] = b"perennial:0.9:idem:task";

/// Domain tag for workflow run idempotency keys (`perennial_idempotency_keys`, subject kind 2).
pub const DOMAIN_WORKFLOW_IDEMPOTENCY_KEY: &[u8] = b"perennial:0.9:idem:workflow";

/// Domain tag for whole-limit run-limit keys (`run_limit_scope = 1`).
pub const DOMAIN_WHOLE_LIMIT_KEY: &[u8] = b"perennial:0.9:limit:whole";

/// Domain tag for input-field run-limit keys (`run_limit_scope = 2`).
pub const DOMAIN_INPUT_FIELD_LIMIT_KEY: &[u8] = b"perennial:0.9:limit:input_field";

/// Domain tag for creating-run run-limit keys (`run_limit_scope = 3`).
pub const DOMAIN_CREATING_RUN_LIMIT_KEY: &[u8] = b"perennial:0.9:limit:creating_run";

/// Domain tag for the fixed creating-run limit key used when no run created the limited run.
pub const DOMAIN_NO_CREATING_RUN_LIMIT_KEY: &[u8] = b"perennial:0.9:limit:no_creating_run";

/// Compute the 128-bit domain-separated idempotency key digest for a task send
/// or rerun strictly over plain UTF-8 key text before any [`perennial_core_model::core::value_codec::ValueCodec`]
/// encoding.
pub fn task_key_digest(task_name: &str, key_text: &str) -> Uuid {
    digest_plain_bytes(
        DOMAIN_TASK_IDEMPOTENCY_KEY,
        &[task_name.as_bytes(), key_text.as_bytes()],
    )
}

/// Compute the 128-bit domain-separated idempotency key digest for a workflow
/// start or rerun strictly over plain UTF-8 key text before any
/// [`perennial_core_model::core::value_codec::ValueCodec`] encoding.
pub fn workflow_key_digest(workflow_name: &str, key_text: &str) -> Uuid {
    digest_plain_bytes(
        DOMAIN_WORKFLOW_IDEMPOTENCY_KEY,
        &[workflow_name.as_bytes(), key_text.as_bytes()],
    )
}

/// Compute the 128-bit domain-separated limit key digest for a whole-limit
/// scope (`run_limit_scope = 1`).
pub fn whole_limit_key_digest(limit_name: &str) -> Uuid {
    digest_plain_bytes(DOMAIN_WHOLE_LIMIT_KEY, &[limit_name.as_bytes()])
}

/// Compute the 128-bit domain-separated limit key digest for an input-field
/// scope (`run_limit_scope = 2`) strictly over the plain canonical bytes of the
/// top-level input field before any [`perennial_core_model::core::value_codec::ValueCodec`] encoding.
pub fn input_field_limit_key_digest(
    limit_name: &str,
    field_name: &str,
    plain_canonical_field_bytes: &[u8],
) -> Uuid {
    digest_plain_bytes(
        DOMAIN_INPUT_FIELD_LIMIT_KEY,
        &[
            limit_name.as_bytes(),
            field_name.as_bytes(),
            plain_canonical_field_bytes,
        ],
    )
}

/// Compute the 128-bit domain-separated limit key digest for a creating-run
/// scope (`run_limit_scope = 3`) bound to `creating_run_id`.
pub fn creating_run_limit_key_digest(creating_run_id: Uuid) -> Uuid {
    digest_plain_bytes(
        DOMAIN_CREATING_RUN_LIMIT_KEY,
        &[creating_run_id.as_bytes().as_slice()],
    )
}

/// Compute the fixed 128-bit limit key digest for a creating-run scope
/// (`run_limit_scope = 3`) when the limited run was created outside any run.
pub fn no_creating_run_limit_key_digest() -> Uuid {
    digest_plain_bytes(DOMAIN_NO_CREATING_RUN_LIMIT_KEY, &[])
}

pub const IDEMPOTENCY_SCOPE_VERSION: i16 = 1;
/// The longest reservation window of a rerun's key (`RerunEnqueuePolicy`).
/// A send's key takes a [`KeyHorizon`](perennial_core_model::core::keys::key_horizon::KeyHorizon) instead.
pub const IDEMPOTENCY_WINDOW_MAX_DAYS: i64 = 30;
const SCOPE_DOMAIN_V1: &[u8] = b"perennial.enqueue-key.v1";

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IdempotencyKeyError {
    #[error("{label} must be non-empty")]
    Empty { label: &'static str },
    #[error("{label} must be at most 255 UTF-8 bytes")]
    OverBound { label: &'static str },
    #[error("idempotency reservation window must be positive")]
    NonPositiveWindow,
    #[error("idempotency reservation window exceeds the inclusive maximum of 30 days")]
    WindowOverBound,
    /// The database stores the window as an `interval`, exact to the
    /// microsecond; a finer window would be cut.
    #[error("idempotency reservation window must be a whole number of microseconds")]
    WindowFinerThanMicrosecond,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedIdempotencyKey {
    task_name: String,
    key: String,
}

impl ScopedIdempotencyKey {
    pub fn new(
        task_name: impl Into<String>,
        key: impl Into<String>,
    ) -> Result<Self, IdempotencyKeyError> {
        let task_name = task_name.into();
        let key = key.into();
        validate_opaque("task_name", &task_name)?;
        validate_opaque("idempotency key", &key)?;
        Ok(Self { task_name, key })
    }

    pub fn digest(&self) -> [u8; 32] {
        digest_framed(
            SCOPE_DOMAIN_V1,
            &[self.task_name.as_bytes(), self.key.as_bytes()],
        )
    }

    pub fn task_name(&self) -> &str {
        &self.task_name
    }

    pub fn key(&self) -> &str {
        &self.key
    }
}

/// Checks a reservation window: more than zero, at most 30 days, and a
/// whole number of microseconds (the unit of the stored `interval`).
pub fn validate_reservation_window(window: Duration) -> Result<Duration, IdempotencyKeyError> {
    if window <= Duration::zero() {
        return Err(IdempotencyKeyError::NonPositiveWindow);
    }
    if window > Duration::days(IDEMPOTENCY_WINDOW_MAX_DAYS) {
        return Err(IdempotencyKeyError::WindowOverBound);
    }
    if window.subsec_nanos() % 1_000 != 0 {
        return Err(IdempotencyKeyError::WindowFinerThanMicrosecond);
    }
    Ok(window)
}

/// The microseconds of a reservation window, for the `interval` that the
/// database stores.
///
/// Errors: the refusals of [`validate_reservation_window`].
pub fn reservation_window_micros(window: Duration) -> Result<i64, IdempotencyKeyError> {
    let window = validate_reservation_window(window)?;
    Ok(window
        .num_microseconds()
        .expect("a window of at most 30 days fits an i64 count of microseconds"))
}

fn validate_opaque(label: &'static str, value: &str) -> Result<(), IdempotencyKeyError> {
    if value.is_empty() {
        return Err(IdempotencyKeyError::Empty { label });
    }
    if value.len() > IDEMPOTENCY_KEY_MAX_BYTES {
        return Err(IdempotencyKeyError::OverBound { label });
    }
    Ok(())
}

fn digest_framed(domain: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut digest = Sha256::new();
    update_framed(&mut digest, domain);
    for part in parts {
        update_framed(&mut digest, part);
    }
    digest.finalize().into()
}

fn update_framed(digest: &mut Sha256, value: &[u8]) {
    digest.update((value.len() as u32).to_be_bytes());
    digest.update(value);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_key_bound_is_255_bytes() {
        assert_eq!(IDEMPOTENCY_KEY_MAX_BYTES, 255);
    }

    #[test]
    fn a_window_keeps_its_microseconds() {
        assert_eq!(reservation_window_micros(Duration::microseconds(1)), Ok(1));
        assert_eq!(
            reservation_window_micros(Duration::milliseconds(500)),
            Ok(500_000)
        );
        assert_eq!(
            reservation_window_micros(Duration::milliseconds(1_500)),
            Ok(1_500_000)
        );
        assert_eq!(
            reservation_window_micros(Duration::days(IDEMPOTENCY_WINDOW_MAX_DAYS)),
            Ok(2_592_000_000_000)
        );
    }

    #[test]
    fn a_window_outside_the_rule_is_refused() {
        assert_eq!(
            reservation_window_micros(Duration::zero()),
            Err(IdempotencyKeyError::NonPositiveWindow)
        );
        assert_eq!(
            reservation_window_micros(
                Duration::days(IDEMPOTENCY_WINDOW_MAX_DAYS) + Duration::microseconds(1)
            ),
            Err(IdempotencyKeyError::WindowOverBound)
        );
        assert_eq!(
            reservation_window_micros(Duration::nanoseconds(1_500)),
            Err(IdempotencyKeyError::WindowFinerThanMicrosecond)
        );
    }

    #[test]
    fn domain_separated_idempotency_and_run_limit_key_digests_are_distinct() {
        let t_key = task_key_digest("billing.charge", "inv-42");
        let w_key = workflow_key_digest("billing.charge", "inv-42");
        assert_eq!(t_key, task_key_digest("billing.charge", "inv-42"));
        assert_ne!(t_key, w_key);
        assert_ne!(task_key_digest("ab", "c"), task_key_digest("a", "bc"));

        let whole = whole_limit_key_digest("api_rate");
        assert_eq!(whole, whole_limit_key_digest("api_rate"));
        assert_ne!(whole, whole_limit_key_digest("other_rate"));

        let field_a = input_field_limit_key_digest("tenant_cap", "tenant_id", br#""acme""#);
        let field_b = input_field_limit_key_digest("tenant_cap", "tenant_id", br#""globex""#);
        let field_other_name = input_field_limit_key_digest("tenant_cap", "org_id", br#""acme""#);
        assert_ne!(field_a, field_b);
        assert_ne!(field_a, field_other_name);
        assert_ne!(field_a, whole_limit_key_digest("tenant_cap"));

        let run_a = Uuid::from_u128(1);
        let run_b = Uuid::from_u128(2);
        let cr_a = creating_run_limit_key_digest(run_a);
        let cr_b = creating_run_limit_key_digest(run_b);
        let cr_none = no_creating_run_limit_key_digest();
        assert_eq!(cr_a, creating_run_limit_key_digest(run_a));
        assert_ne!(cr_a, cr_b);
        assert_ne!(cr_a, cr_none);
    }

    /// The digests of fixed keys, computed outside this code from the framing
    /// the data design states: SHA-256 over the `u64` big-endian length and
    /// bytes of the domain tag, the `u64` part count, and the `u64` length
    /// and bytes of each part; the first 16 bytes. A change of a digest
    /// orphans every stored key of that kind.
    #[test]
    fn key_digests_of_fixed_keys_match_the_stated_framing() {
        assert_eq!(
            task_key_digest("billing.charge", "inv-42"),
            Uuid::parse_str("241fcc44-6ada-4e63-c9be-d7eefc7d12cd").unwrap()
        );
        assert_eq!(
            workflow_key_digest("billing.charge", "inv-42"),
            Uuid::parse_str("750bdcf6-61ad-4e66-ee21-31f7a6a5dcae").unwrap()
        );
        assert_eq!(
            task_key_digest("ab", "c"),
            Uuid::parse_str("fd2f29e2-c751-80de-a48c-5d0dae44aa30").unwrap()
        );
    }
}
