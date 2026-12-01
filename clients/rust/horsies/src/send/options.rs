//! The options of one send: its delay, its deadline, its idempotency key
//! and the retention of its history record.

use chrono::{DateTime, Utc};
use horsies_core::manifest::WholeSeconds;
use horsies_core::{
    BrokerRefusalCause, EnqueueRetention, KeyHorizon, RetentionConfig, RetentionDays,
    TaskSendError, IDEMPOTENCY_KEY_MAX_BYTES,
};

/// When a send asks the task to start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum SendStart {
    /// When a worker claims it (the default).
    #[default]
    Now,
    /// Not before the delay after the send.
    AfterDelay(WholeSeconds),
}

/// How long the history record of a sent task is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SendRetention {
    /// The period that `RetentionConfig.queue_retention` maps the task's
    /// queue to, else the 30-day default.
    #[default]
    FromQueueOrDefault,
    /// The record is kept forever.
    Forever,
    /// A period of whole days: the 30-day default, a period of
    /// `queue_retention`, or one of `retention_periods`. Build it with
    /// `RetentionDays::parse_period(chrono::Duration::days(n))`.
    Period(RetentionDays),
}

/// A key text that is not an idempotency key. Nothing was built.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IdempotencyKeyInvalid {
    /// The key is empty.
    #[error("an idempotency key has at least one byte")]
    Empty,
    /// The key is longer than [`IDEMPOTENCY_KEY_MAX_BYTES`] UTF-8 bytes.
    #[error("the idempotency key is {bytes} UTF-8 bytes; the most is {IDEMPOTENCY_KEY_MAX_BYTES}")]
    TooLong { bytes: usize },
}

impl From<IdempotencyKeyInvalid> for TaskSendError {
    /// The refusal of a key text as a send error, so a send function that
    /// returns `Result<_, TaskSendError>` can use `?` on
    /// [`IdempotencyKey::new`]. The class is the one of Python's send:
    /// `VALIDATION_FAILED`, nothing written.
    fn from(refused: IdempotencyKeyInvalid) -> Self {
        Self::ValidationFailed {
            message: refused.to_string(),
            cause: BrokerRefusalCause::Check,
        }
    }
}

/// The idempotency key of one send: 1 to [`IDEMPOTENCY_KEY_MAX_BYTES`] UTF-8
/// bytes, scoped by the task name, and optionally its own key horizon.
///
/// The key holds its task until the horizon after the end of that task: the
/// key's horizon ([`IdempotencyKey::with_horizon`]), else the task's
/// (`idempotency_key_horizon` attribute), else
/// `AppConfig::idempotency_key_horizon`. A horizon above the retention period
/// of the send's class is refused at the send (`VALIDATION_FAILED`).
///
/// ```ignore
/// let key = IdempotencyKey::new("receipt:42")?.with_horizon(KeyHorizon::from_days(3)?);
/// let options = TaskSendOptions::new().idempotency_key(key);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdempotencyKey {
    key: String,
    horizon: Option<KeyHorizon>,
}

impl IdempotencyKey {
    /// The key `key`, which takes the task's or the app's horizon.
    ///
    /// Errors: [`IdempotencyKeyInvalid`] for an empty key or one longer
    /// than [`IDEMPOTENCY_KEY_MAX_BYTES`] UTF-8 bytes.
    pub fn new(key: impl Into<String>) -> Result<Self, IdempotencyKeyInvalid> {
        let key = key.into();
        match key.len() {
            0 => Err(IdempotencyKeyInvalid::Empty),
            1..=IDEMPOTENCY_KEY_MAX_BYTES => Ok(Self { key, horizon: None }),
            bytes => Err(IdempotencyKeyInvalid::TooLong { bytes }),
        }
    }

    /// The same key with its own horizon, which replaces the task's and the
    /// app's for this send.
    pub fn with_horizon(self, horizon: KeyHorizon) -> Self {
        Self {
            horizon: Some(horizon),
            ..self
        }
    }

    /// The key text.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The key's own horizon, or `None` when it takes the task's or the
    /// app's.
    pub fn horizon(&self) -> Option<KeyHorizon> {
        self.horizon
    }
}

/// Options of one send (Python's `with_options` keyword arguments).
///
/// ```ignore
/// let options = TaskSendOptions::new()
///     .delay(WholeSeconds::from_secs(60))
///     .good_until(deadline)
///     .idempotency_key(IdempotencyKey::new(format!("invoice-{invoice_id}"))?)
///     .retention(SendRetention::Forever);
/// send_invoice::with_options(options).send(&app, invoice).await?;
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskSendOptions {
    start: SendStart,
    good_until: Option<DateTime<Utc>>,
    idempotency_key: Option<IdempotencyKey>,
    retention: SendRetention,
}

impl TaskSendOptions {
    /// No delay, no deadline, no key, the retention of the queue.
    pub fn new() -> Self {
        Self::default()
    }

    /// The task starts no earlier than `delay` after the send. The stored
    /// row is the row of a send with `enqueue_delay_seconds`.
    pub fn delay(self, delay: WholeSeconds) -> Self {
        Self {
            start: SendStart::AfterDelay(delay),
            ..self
        }
    }

    /// The task expires when no worker started it by `deadline`.
    pub fn good_until(self, deadline: DateTime<Utc>) -> Self {
        Self {
            good_until: Some(deadline),
            ..self
        }
    }

    /// Store the task once per `key` until the key horizon after the end of
    /// the task: a second send of the same command answers with the task
    /// that holds the key, a send of another command with that key is
    /// `IDEMPOTENCY_KEY_CONFLICT`.
    pub fn idempotency_key(self, key: IdempotencyKey) -> Self {
        Self {
            idempotency_key: Some(key),
            ..self
        }
    }

    /// The retention of the task's history record.
    pub fn retention(self, retention: SendRetention) -> Self {
        Self { retention, ..self }
    }

    /// Keep the task's history record forever: `retention(SendRetention::Forever)`.
    pub fn retain_forever(self) -> Self {
        self.retention(SendRetention::Forever)
    }

    pub(crate) fn start(&self) -> SendStart {
        self.start
    }

    pub(crate) fn deadline(&self) -> Option<DateTime<Utc>> {
        self.good_until
    }

    pub(crate) fn key(&self) -> Option<&IdempotencyKey> {
        self.idempotency_key.as_ref()
    }

    pub(crate) fn chosen_retention(&self) -> SendRetention {
        self.retention
    }
}

/// A period that this process does not register: a task sent with it
/// would finish into a history class that has no storage.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "retention of {days} days is not a period this deployment registers; omit it for the queue \
     mapping or the 30-day default, choose SendRetention::Forever, or one of: {allowed:?} days. \
     Add the period to AppConfig.retention.retention_periods to send with it"
)]
pub(crate) struct PeriodNotRegistered {
    pub(crate) days: u16,
    pub(crate) allowed: Vec<u16>,
}

/// The retention of a send on `queue` (Python `_stamped_class`): the
/// send's own choice first, then the queue mapping, then the 30-day
/// default. A chosen period must be one of `sendable_periods`. Pure.
pub(crate) fn send_retention(
    config: &RetentionConfig,
    queue: &str,
    chosen: SendRetention,
) -> Result<EnqueueRetention, PeriodNotRegistered> {
    match chosen {
        SendRetention::FromQueueOrDefault => Ok(config.resolve_queue_retention(queue)),
        SendRetention::Forever => Ok(EnqueueRetention::Forever),
        SendRetention::Period(days) => {
            let allowed = config.sendable_periods();
            match allowed.contains(&days) {
                true => Ok(EnqueueRetention::Period(days)),
                false => Err(PeriodNotRegistered {
                    days: days.get(),
                    allowed: allowed.iter().map(|days| days.get()).collect(),
                }),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn days(count: i64) -> RetentionDays {
        RetentionDays::parse_period(chrono::Duration::days(count)).unwrap()
    }

    fn config() -> RetentionConfig {
        let mut config = RetentionConfig::default();
        let _previous = config.queue_retention.insert("audit".to_owned(), None);
        let _previous = config
            .queue_retention
            .insert("short".to_owned(), Some(chrono::Duration::days(7)));
        config
    }

    #[test]
    fn the_options_hold_what_the_builder_sets() {
        let deadline = Utc::now();
        let options = TaskSendOptions::new()
            .delay(WholeSeconds::from_secs(60))
            .good_until(deadline)
            .idempotency_key(IdempotencyKey::new("invoice-7").unwrap())
            .retain_forever();
        assert_eq!(
            options.start(),
            SendStart::AfterDelay(WholeSeconds::from_secs(60))
        );
        assert_eq!(options.deadline(), Some(deadline));
        assert_eq!(options.key().map(IdempotencyKey::key), Some("invoice-7"));
        assert_eq!(options.chosen_retention(), SendRetention::Forever);
        let defaults = TaskSendOptions::new();
        assert_eq!(defaults.start(), SendStart::Now);
        assert_eq!(
            defaults.chosen_retention(),
            SendRetention::FromQueueOrDefault
        );
    }

    #[test]
    fn a_refused_key_text_is_a_validation_failed_send_error() {
        fn key_of(text: &str) -> Result<IdempotencyKey, TaskSendError> {
            Ok(IdempotencyKey::new(text)?)
        }
        for text in [String::new(), "k".repeat(256)] {
            match key_of(&text) {
                Err(TaskSendError::ValidationFailed { message, cause }) => {
                    assert_eq!(cause, BrokerRefusalCause::Check);
                    assert!(message.contains("idempotency key"), "{message}");
                }
                other => panic!("expected ValidationFailed, got {other:?}"),
            }
        }
        assert!(key_of("k").is_ok());
    }

    #[test]
    fn a_key_is_one_to_255_bytes_and_keeps_its_own_horizon() {
        assert_eq!(IdempotencyKey::new(""), Err(IdempotencyKeyInvalid::Empty));
        assert_eq!(
            IdempotencyKey::new("k".repeat(256)),
            Err(IdempotencyKeyInvalid::TooLong { bytes: 256 })
        );
        let at_bound = IdempotencyKey::new("k".repeat(255)).expect("255 bytes is a key");
        assert_eq!(at_bound.horizon(), None);
        let three_days = KeyHorizon::from_days(3).expect("three days is a horizon");
        let keyed = at_bound.with_horizon(three_days);
        assert_eq!(keyed.horizon(), Some(three_days));
        assert_eq!(keyed.key().len(), 255);
    }

    #[test]
    fn no_choice_takes_the_queue_mapping_or_the_default() {
        let config = config();
        let resolve = |queue| send_retention(&config, queue, SendRetention::FromQueueOrDefault);
        assert_eq!(resolve("audit"), Ok(EnqueueRetention::Forever));
        assert_eq!(resolve("short"), Ok(EnqueueRetention::Period(days(7))));
        assert_eq!(resolve("default"), Ok(EnqueueRetention::Default));
    }

    #[test]
    fn a_chosen_retention_wins_over_the_queue_mapping() {
        let config = config();
        assert_eq!(
            send_retention(&config, "short", SendRetention::Forever),
            Ok(EnqueueRetention::Forever)
        );
        assert_eq!(
            send_retention(&config, "audit", SendRetention::Period(days(30))),
            Ok(EnqueueRetention::Period(days(30)))
        );
    }

    #[test]
    fn a_period_that_is_not_registered_is_refused_with_the_allowed_ones() {
        let refused =
            send_retention(&config(), "default", SendRetention::Period(days(90))).unwrap_err();
        assert_eq!(refused.days, 90);
        assert_eq!(refused.allowed, vec![7, 30]);
    }
}
