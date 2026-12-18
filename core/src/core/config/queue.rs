use std::fmt;
use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};

/// Validation error constructing a [`Cap`] concurrency limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CapError {
    /// A finite concurrency cap must be at least 1 (`NonZeroU32`).
    #[error("concurrency cap must be at least 1, got 0")]
    Zero,
}

/// Concurrency cap for a queue or cluster permit pool.
///
/// Uses an explicit named variant ([`Cap::Unlimited`]) rather than `None` to
/// express "no concurrency cap", paired with [`Cap::AtMost`] for a positive
/// permit limit (`>= 1`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cap {
    /// No concurrency cap (`horsies_queues.permit_cap_kind = 1` /
    /// `horsies_cluster_settings.cluster_cap IS NULL`).
    #[default]
    Unlimited,
    /// At most `n` (`>= 1`) attempts claimed or running at once.
    AtMost(NonZeroU32),
}

impl Cap {
    /// Construct a finite concurrency cap of at most `limit` (`>= 1`).
    ///
    /// Returns [`CapError::Zero`] when `limit == 0`.
    pub const fn at_most(limit: u32) -> Result<Self, CapError> {
        match NonZeroU32::new(limit) {
            Some(n) => Ok(Self::AtMost(n)),
            None => Err(CapError::Zero),
        }
    }

    /// Returns `true` when this cap is [`Cap::Unlimited`].
    pub const fn is_unlimited(self) -> bool {
        matches!(self, Self::Unlimited)
    }

    /// Returns the finite permit limit (`Some(n)`), or `None` for [`Cap::Unlimited`].
    pub const fn limit(self) -> Option<u32> {
        match self {
            Self::Unlimited => None,
            Self::AtMost(n) => Some(n.get()),
        }
    }
}

impl fmt::Display for Cap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unlimited => f.write_str("unlimited"),
            Self::AtMost(n) => write!(f, "{n}"),
        }
    }
}

impl From<Cap> for Option<u32> {
    fn from(cap: Cap) -> Self {
        cap.limit()
    }
}

impl TryFrom<Option<u32>> for Cap {
    type Error = CapError;

    fn try_from(value: Option<u32>) -> Result<Self, Self::Error> {
        match value {
            None => Ok(Self::Unlimited),
            Some(n) => Self::at_most(n),
        }
    }
}

impl From<Option<NonZeroU32>> for Cap {
    fn from(value: Option<NonZeroU32>) -> Self {
        match value {
            None => Self::Unlimited,
            Some(n) => Self::AtMost(n),
        }
    }
}

impl From<Cap> for Option<NonZeroU32> {
    fn from(cap: Cap) -> Self {
        match cap {
            Cap::Unlimited => None,
            Cap::AtMost(n) => Some(n),
        }
    }
}

/// The name of the one queue of [`QueueMode::Default`].
pub const DEFAULT_QUEUE_NAME: &str = "default";

/// The priority of the queue of [`QueueMode::Default`], and of a task that
/// resolves no queue priority: 100, the last priority. It is not the
/// default of [`CustomQueueConfig::priority`].
pub const DEFAULT_QUEUE_PRIORITY: u32 = 100;

/// [`DEFAULT_QUEUE_PRIORITY`] as the `smallint` of `horsies_queues.priority`.
pub(crate) const DEFAULT_QUEUE_PRIORITY_STORED: i16 = {
    assert!(DEFAULT_QUEUE_PRIORITY <= i16::MAX as u32);
    DEFAULT_QUEUE_PRIORITY as i16
};

/// The priority of a queue row that a join may not find: the stored priority,
/// or [`DEFAULT_QUEUE_PRIORITY_STORED`] when the task names no queue row. Pure.
pub(crate) const fn queue_priority_or_default(stored: Option<i16>) -> i16 {
    match stored {
        Some(priority) => priority,
        None => DEFAULT_QUEUE_PRIORITY_STORED,
    }
}

/// Queue routing mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueMode {
    /// Single "default" queue, no custom routing.
    Default,
    /// User-defined queues with priority and concurrency settings.
    Custom,
}

/// Configuration for a custom queue.
///
/// - `name`: queue identifier, used in task registration (e.g. `"high_priority"`)
/// - `priority`: 1 = highest priority, 100 = lowest
/// - `max_concurrency`: max concurrent tasks for this queue (app-level cap still applies)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CustomQueueConfig {
    pub name: String,
    /// Queue priority (1 = first executed, 100 = last).
    #[serde(default = "default_priority")]
    pub priority: u32,
    /// Max concurrent tasks for this queue (app- and cluster-level caps still apply).
    ///
    /// `None` is the explicit uncapped sentinel (mirrors `cluster_wide_cap=None`):
    /// the queue is omitted from the worker's per-queue concurrency map, so the
    /// claim pass enforces no per-queue limit and skips that queue's in-flight
    /// count query entirely. `Some(0)` is valid and pauses claiming from the
    /// queue. Defaults to `Some(5)`.
    #[serde(default = "default_max_concurrency")]
    pub max_concurrency: Option<u32>,
}

/// Longest allowed queue name in bytes: the stored bound of
/// `horsies_queues.name` (check `horsies_queues_name_length`, 1 to 255 bytes),
/// the bound of every other registered name. A longer name is refused here, before the registry insert would fail that
/// check.
pub(crate) const MAX_QUEUE_NAME_BYTES: usize = crate::core::defaults::QUEUE_NAME_MAX_BYTES;

/// Validation error for CustomQueueConfig.
#[derive(Debug, Clone, thiserror::Error)]
pub enum CustomQueueConfigError {
    #[error("queue name must not be empty")]
    EmptyName,
    #[error("invalid queue name {name:?}: the name has whitespace at the start or the end")]
    EdgeWhitespace { name: String },
    #[error(
        "queue '{name}' name is {len} bytes; the stored queue name is at most {max} bytes \
         (`horsies_queues_name_length`)"
    )]
    NameTooLong {
        name: String,
        len: usize,
        max: usize,
    },
    #[error("queue '{name}' priority must be between 1 and 100, got {value}")]
    PriorityOutOfRange { name: String, value: u32 },
}

impl CustomQueueConfig {
    /// Validate the queue configuration.
    ///
    /// Checks:
    /// - `name` is not empty
    /// - `name` has no whitespace at the start or the end (Python
    ///   `check_queue_name`: `name != name.strip()`)
    /// - `name` is at most 255 bytes (the stored bound of the queue name)
    /// - `priority` is between 1 and 100 (matching Python `Field(ge=1, le=100)`)
    pub fn validate(&self) -> Vec<CustomQueueConfigError> {
        let mut errors = Vec::new();

        if self.name.is_empty() {
            errors.push(CustomQueueConfigError::EmptyName);
        }

        if has_edge_whitespace(&self.name) {
            errors.push(CustomQueueConfigError::EdgeWhitespace {
                name: self.name.clone(),
            });
        }

        if self.name.len() > MAX_QUEUE_NAME_BYTES {
            errors.push(CustomQueueConfigError::NameTooLong {
                name: self.name.clone(),
                len: self.name.len(),
                max: MAX_QUEUE_NAME_BYTES,
            });
        }

        if self.priority == 0 || self.priority > 100 {
            errors.push(CustomQueueConfigError::PriorityOutOfRange {
                name: self.name.clone(),
                value: self.priority,
            });
        }

        errors
    }
}

/// True when the name starts or ends with a character that Python's
/// `str.strip()` removes.
fn has_edge_whitespace(name: &str) -> bool {
    let first = name.chars().next();
    let last = name.chars().next_back();
    first.is_some_and(is_python_whitespace) || last.is_some_and(is_python_whitespace)
}

/// Python's `str.isspace()`: Unicode `White_Space`, plus the four
/// information separators U+001C to U+001F, which Python also strips.
fn is_python_whitespace(character: char) -> bool {
    character.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&character)
}

fn default_priority() -> u32 {
    1
}

fn default_max_concurrency() -> Option<u32> {
    Some(5)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_task_without_a_queue_priority_gets_the_default_queue_priority() {
        assert_eq!(
            i64::from(queue_priority_or_default(None)),
            i64::from(DEFAULT_QUEUE_PRIORITY)
        );
        assert_eq!(queue_priority_or_default(Some(7)), 7);
    }

    #[test]
    fn no_dispatch_path_holds_its_own_default_priority() {
        for (path, source) in [
            ("workflow_engine/steps.rs", include_str!("../../workflow_engine/steps.rs")),
            (
                "workflow_engine/durable/frontier.rs",
                include_str!("../../workflow_engine/durable/frontier.rs"),
            ),
        ] {
            assert!(
                !source.contains("unwrap_or(50)"),
                "{path} holds a literal default queue priority"
            );
        }
    }

    #[test]
    fn the_default_route_is_the_default_queue_at_the_last_priority() {
        assert_eq!(DEFAULT_QUEUE_NAME, "default");
        assert_eq!(DEFAULT_QUEUE_PRIORITY, 100);
    }

    #[test]
    fn queue_mode_serde() {
        let mode = QueueMode::Custom;
        let json = serde_json::to_string(&mode).unwrap();
        assert_eq!(json, "\"custom\"");
        let back: QueueMode = serde_json::from_str(&json).unwrap();
        assert_eq!(back, mode);
    }

    #[test]
    fn custom_queue_defaults() {
        let json = r#"{"name": "high"}"#;
        let config: CustomQueueConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.name, "high");
        assert_eq!(config.priority, 1);
        assert_eq!(config.max_concurrency, Some(5));
    }

    #[test]
    fn max_concurrency_none_deserializes() {
        let json = r#"{"name": "bulk", "max_concurrency": null}"#;
        let config: CustomQueueConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.max_concurrency, None);
    }

    #[test]
    fn max_concurrency_zero_accepted() {
        let json = r#"{"name": "drained", "max_concurrency": 0}"#;
        let config: CustomQueueConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.max_concurrency, Some(0));
        assert!(config.validate().is_empty());
    }

    #[test]
    fn custom_queue_validate_ok() {
        let config = CustomQueueConfig {
            name: "fast".to_owned(),
            priority: 1,
            max_concurrency: Some(10),
        };
        assert!(config.validate().is_empty());
    }

    #[test]
    fn custom_queue_validate_priority_at_100() {
        let config = CustomQueueConfig {
            name: "slow".to_owned(),
            priority: 100,
            max_concurrency: Some(5),
        };
        assert!(config.validate().is_empty());
    }

    #[test]
    fn custom_queue_name_at_255_bytes_ok() {
        // 255 bytes is the stored bound of the queue name.
        let config = CustomQueueConfig {
            name: "a".repeat(255),
            priority: 1,
            max_concurrency: Some(5),
        };
        assert!(
            config.validate().is_empty(),
            "255-byte name must be accepted"
        );
    }

    #[test]
    fn custom_queue_name_over_255_bytes_rejected() {
        // A 256-byte name is over the stored bound of the queue name and would
        // fail the registry insert. Reject it at config time instead.
        let config = CustomQueueConfig {
            name: "a".repeat(256),
            priority: 1,
            max_concurrency: Some(5),
        };
        let errors = config.validate();
        assert_eq!(errors.len(), 1);
        assert!(matches!(
            errors[0],
            CustomQueueConfigError::NameTooLong {
                len: 256,
                max: 255,
                ..
            }
        ));
    }

    #[test]
    fn custom_queue_validate_priority_zero_rejected() {
        let config = CustomQueueConfig {
            name: "bad".to_owned(),
            priority: 0,
            max_concurrency: Some(5),
        };
        let errors = config.validate();
        assert_eq!(errors.len(), 1);
        assert!(matches!(
            errors[0],
            CustomQueueConfigError::PriorityOutOfRange { .. }
        ));
    }

    #[test]
    fn custom_queue_validate_priority_over_100_rejected() {
        let config = CustomQueueConfig {
            name: "bad".to_owned(),
            priority: 101,
            max_concurrency: Some(5),
        };
        let errors = config.validate();
        assert_eq!(errors.len(), 1);
        assert!(matches!(
            errors[0],
            CustomQueueConfigError::PriorityOutOfRange { .. }
        ));
    }

    #[test]
    fn custom_queue_validate_empty_name_rejected() {
        let config = CustomQueueConfig {
            name: "".to_owned(),
            priority: 1,
            max_concurrency: Some(5),
        };
        let errors = config.validate();
        assert_eq!(errors.len(), 1);
        assert!(matches!(errors[0], CustomQueueConfigError::EmptyName));
    }

    /// Python `test_custom_queue_name.py::test_name_with_edge_whitespace_is_refused`.
    #[test]
    fn name_with_edge_whitespace_is_refused() {
        for name in [
            " fast",
            "fast ",
            "\tfast",
            "fast\n",
            "\u{1f}fast",
            "fast\u{3000}",
        ] {
            let config = CustomQueueConfig {
                name: name.to_owned(),
                priority: 1,
                max_concurrency: Some(5),
            };
            let errors = config.validate();
            assert_eq!(errors.len(), 1, "{name:?}: {errors:?}");
            assert!(
                matches!(errors[0], CustomQueueConfigError::EdgeWhitespace { .. }),
                "{name:?}: {errors:?}",
            );
            assert!(errors[0].to_string().contains("whitespace"));
        }
    }

    /// Python `test_custom_queue_name.py::test_name_with_inner_space_is_accepted`.
    #[test]
    fn name_with_inner_space_is_accepted() {
        let config = CustomQueueConfig {
            name: "fast lane".to_owned(),
            priority: 1,
            max_concurrency: Some(5),
        };
        assert!(config.validate().is_empty());
    }

    #[test]
    fn unknown_key_is_refused() {
        let error = serde_json::from_str::<CustomQueueConfig>(r#"{"name": "a", "prio": 2}"#)
            .expect_err("an unknown key must be refused");
        assert!(error.to_string().contains("unknown field"), "{error}");
    }

    #[test]
    fn cap_constructors_conversions_and_serde_round_trip() {
        assert_eq!(Cap::default(), Cap::Unlimited);
        assert!(Cap::Unlimited.is_unlimited());
        assert_eq!(Cap::Unlimited.limit(), None);
        assert_eq!(Cap::Unlimited.to_string(), "unlimited");

        let ten = Cap::at_most(10).unwrap();
        assert!(!ten.is_unlimited());
        assert_eq!(ten.limit(), Some(10));
        assert_eq!(ten.to_string(), "10");
        assert_eq!(Cap::at_most(0), Err(CapError::Zero));

        // Option<u32> <-> Cap conversions.
        assert_eq!(Option::<u32>::from(Cap::Unlimited), None);
        assert_eq!(Option::<u32>::from(ten), Some(10));
        assert_eq!(Cap::try_from(None::<u32>), Ok(Cap::Unlimited));
        assert_eq!(Cap::try_from(Some(10_u32)), Ok(ten));
        assert_eq!(Cap::try_from(Some(0_u32)), Err(CapError::Zero));

        // Option<NonZeroU32> <-> Cap conversions.
        let nz = NonZeroU32::new(7).unwrap();
        assert_eq!(Cap::from(None::<NonZeroU32>), Cap::Unlimited);
        assert_eq!(Cap::from(Some(nz)), Cap::AtMost(nz));
        assert_eq!(Option::<NonZeroU32>::from(Cap::Unlimited), None);
        assert_eq!(Option::<NonZeroU32>::from(Cap::AtMost(nz)), Some(nz));

        // JSON round-trip and zero refusal.
        let unlimited_json = serde_json::to_string(&Cap::Unlimited).unwrap();
        assert_eq!(unlimited_json, "\"unlimited\"");
        assert_eq!(
            serde_json::from_str::<Cap>(&unlimited_json).unwrap(),
            Cap::Unlimited
        );
        let finite_json = serde_json::to_string(&ten).unwrap();
        assert_eq!(finite_json, r#"{"at_most":10}"#);
        assert_eq!(serde_json::from_str::<Cap>(&finite_json).unwrap(), ten);
        assert!(serde_json::from_str::<Cap>(r#"{"at_most":0}"#).is_err());
    }
}
