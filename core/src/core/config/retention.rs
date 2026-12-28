//! Data-lifecycle configuration: how long records live and how they age.
//!
//! A finite retention class is identified by its period in whole days
//! (`standard_<days>d`). A queue maps to a period, or to `None` for forever;
//! `retention_periods` lists the other periods a send may choose. The
//! maintenance owner registers the class of every period this config can
//! stamp. Operational cluster tables age by whole-day windows
//! (`worker_snapshot_days`, `incident_record_days`, `request_record_days`).

use std::collections::{BTreeSet, HashMap, HashSet};

use chrono::Duration;
use serde::{de::Error as _, Deserialize, Deserializer, Serialize};

use crate::check::DEFAULT_DEFINITION_RETENTION_DAYS;
use crate::core::defaults::{
    CLUSTER_WINDOW_MAX_DAYS, DEFAULT_INCIDENT_RECORD_DAYS, DEFAULT_REQUEST_RECORD_DAYS,
    DEFAULT_WORKER_SNAPSHOT_DAYS,
};
use crate::core::history::ddl::classes::FOREVER_CLASS_KEY;
use crate::core::history::periods::{
    PeriodRefused, RetentionDays, MAX_RETENTION_DAYS, MIN_RETENTION_DAYS, PERIOD_CLASS_PREFIX,
};

fn default_retention_days() -> RetentionDays {
    validated_days(Duration::days(DEFAULT_DEFINITION_RETENTION_DAYS))
}

fn default_retention_class_key() -> String {
    default_retention_days().class_key()
}

/// Minimum allowed cluster operational retention window in days.
pub const CLUSTER_WINDOW_MIN_DAYS: u16 = 1;

/// The send-time retention choice that overrides the queue mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionChoice {
    /// A finite period; it must be one of `RetentionConfig::sendable_periods`.
    Period(RetentionDays),
    Forever,
}

impl RetentionChoice {
    /// The choice of a finite period, or why the duration is not a period.
    pub fn period(period: Duration) -> Result<Self, PeriodRefused> {
        RetentionDays::parse_period(period).map(Self::Period)
    }
}

/// The retention class of one enqueue (a call that names no class stores the
/// default class from `DEFAULT_DEFINITION_RETENTION_DAYS`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnqueueRetention {
    /// The call names no class: the default class (`DEFAULT_DEFINITION_RETENTION_DAYS`).
    Default,
    /// The record is kept forever.
    Forever,
    /// A finite period of whole days.
    Period(RetentionDays),
}

impl EnqueueRetention {
    /// The class key that the task row stores.
    pub fn class_key(self) -> String {
        match self {
            Self::Default => default_retention_class_key(),
            Self::Forever => FOREVER_CLASS_KEY.to_owned(),
            Self::Period(days) => days.class_key(),
        }
    }

    /// The retention of a class key, by the rule that derives each key
    /// ([`EnqueueRetention::class_key`]): `forever`, or `standard_<days>d` of
    /// a period of whole days within the period bounds, written as
    /// [`RetentionDays::class_key`] writes it (no sign, no leading zero). Pure.
    ///
    /// Errors: [`RetentionClassKeyRefused`] for any other text.
    pub fn from_class_key(key: &str) -> Result<Self, RetentionClassKeyRefused> {
        if key == FOREVER_CLASS_KEY {
            return Ok(Self::Forever);
        }
        let period = key
            .strip_prefix(PERIOD_CLASS_PREFIX)
            .and_then(|rest| rest.strip_suffix('d'))
            .and_then(|days| days.parse::<u16>().ok())
            .and_then(|days| RetentionDays::parse_period(Duration::days(i64::from(days))).ok())
            .filter(|days| days.class_key() == key);
        match period {
            Some(days) => Ok(Self::Period(days)),
            None => Err(RetentionClassKeyRefused {
                key: key.to_owned(),
            }),
        }
    }
}

/// A text that is not the key of a retention class. Nothing was written.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "retention class key {key:?} is neither {FOREVER_CLASS_KEY:?} nor standard_<days>d for a period of {MIN_RETENTION_DAYS} to {MAX_RETENTION_DAYS} whole days"
)]
pub struct RetentionClassKeyRefused {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RetentionConfig {
    /// Days to keep `perennial_worker_states` monitoring snapshots (1..=1,825, default 7).
    pub worker_snapshot_days: u16,
    /// Days to keep `perennial_child_process_incidents` records (1..=1,825, default 30).
    pub incident_record_days: u16,
    /// Days to keep caller and operator request records (1..=1,825, default 1).
    pub request_record_days: u16,
    /// Finite periods a send may choose besides the default period and the
    /// mapped periods. Whole days, 1 to 18,250.
    pub retention_periods: Vec<Duration>,
    /// Per-queue retention: a period in whole days, 1 to 18,250, or `None` to
    /// keep records forever. An unmapped queue uses the default.
    pub queue_retention: HashMap<String, Option<Duration>>,
    pub partition_maintenance_interval_seconds: u64,
    pub retention_sweep_interval_seconds: u64,
    pub retention_delete_batch_size: u32,
}

fn default_worker_snapshot_days() -> u16 {
    DEFAULT_WORKER_SNAPSHOT_DAYS
}

fn default_incident_record_days() -> u16 {
    DEFAULT_INCIDENT_RECORD_DAYS
}

fn default_request_record_days() -> u16 {
    DEFAULT_REQUEST_RECORD_DAYS
}

fn default_partition_maintenance_interval_seconds() -> u64 {
    900
}

fn default_retention_sweep_interval_seconds() -> u64 {
    300
}

fn default_retention_delete_batch_size() -> u32 {
    500
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            worker_snapshot_days: default_worker_snapshot_days(),
            incident_record_days: default_incident_record_days(),
            request_record_days: default_request_record_days(),
            retention_periods: Vec::new(),
            queue_retention: HashMap::new(),
            partition_maintenance_interval_seconds: default_partition_maintenance_interval_seconds(
            ),
            retention_sweep_interval_seconds: default_retention_sweep_interval_seconds(),
            retention_delete_batch_size: default_retention_delete_batch_size(),
        }
    }
}

/// The refusal of the named classes that periods replaced.
const RETENTION_CLASSES_REMOVED: &str = "retention_classes was removed: a retention class is identified by its period in whole days. Map a queue to the period in queue_retention, or list a period that sends choose explicitly in retention_periods";

/// Every field of `RetentionConfig`. An unknown key is refused.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetentionConfigWire {
    #[serde(default = "default_worker_snapshot_days")]
    worker_snapshot_days: u16,
    #[serde(default = "default_incident_record_days")]
    incident_record_days: u16,
    #[serde(default = "default_request_record_days")]
    request_record_days: u16,
    #[serde(default)]
    retention_periods: Vec<Duration>,
    #[serde(default)]
    queue_retention: HashMap<String, Option<Duration>>,
    #[serde(default = "default_partition_maintenance_interval_seconds")]
    partition_maintenance_interval_seconds: u64,
    #[serde(default = "default_retention_sweep_interval_seconds")]
    retention_sweep_interval_seconds: u64,
    #[serde(default = "default_retention_delete_batch_size")]
    retention_delete_batch_size: u32,
}

impl<'de> Deserialize<'de> for RetentionConfig {
    /// Refuses `retention_classes` and any unknown key.
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        if value
            .as_object()
            .is_some_and(|fields| fields.contains_key("retention_classes"))
        {
            return Err(D::Error::custom(RETENTION_CLASSES_REMOVED));
        }
        let wire: RetentionConfigWire = serde_json::from_value(value).map_err(D::Error::custom)?;
        Ok(Self {
            worker_snapshot_days: wire.worker_snapshot_days,
            incident_record_days: wire.incident_record_days,
            request_record_days: wire.request_record_days,
            retention_periods: wire.retention_periods,
            queue_retention: wire.queue_retention,
            partition_maintenance_interval_seconds: wire.partition_maintenance_interval_seconds,
            retention_sweep_interval_seconds: wire.retention_sweep_interval_seconds,
            retention_delete_batch_size: wire.retention_delete_batch_size,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RetentionConfigError {
    #[error("{field} ({value}) must be within {min}..={max}")]
    OutOfRange {
        field: &'static str,
        value: u64,
        min: u64,
        max: u64,
    },
    #[error(
        "queue {queue:?} maps to a period that is not one: {refused}; use whole days from \
         {MIN_RETENTION_DAYS} to {MAX_RETENTION_DAYS}, or None to keep records forever"
    )]
    QueuePeriodRefused {
        queue: String,
        refused: PeriodRefused,
    },
    #[error(
        "retention period refused: {refused}; use whole days from {MIN_RETENTION_DAYS} to \
         {MAX_RETENTION_DAYS}, or None to keep records forever"
    )]
    PeriodRefused { refused: PeriodRefused },
    #[error("retention period of {days} days listed twice: a period has exactly one class")]
    DuplicatePeriod { days: u16 },
    #[error("queue_retention references unknown queue {queue:?}")]
    UnknownQueue { queue: String },
    #[error(
        "retention of {days} days is not a period this deployment registers; omit it for the queue mapping or the 30-day default, choose forever, or choose one of {allowed:?} days. Add the period to retention_periods to send with it"
    )]
    UnregisteredPeriod { days: u16, allowed: Vec<u16> },
}

impl RetentionConfig {
    pub fn validate(&self) -> Vec<RetentionConfigError> {
        let mut errors = Vec::new();
        validate_range(
            &mut errors,
            "worker_snapshot_days",
            u64::from(self.worker_snapshot_days),
            u64::from(CLUSTER_WINDOW_MIN_DAYS),
            u64::from(CLUSTER_WINDOW_MAX_DAYS),
        );
        validate_range(
            &mut errors,
            "incident_record_days",
            u64::from(self.incident_record_days),
            u64::from(CLUSTER_WINDOW_MIN_DAYS),
            u64::from(CLUSTER_WINDOW_MAX_DAYS),
        );
        validate_range(
            &mut errors,
            "request_record_days",
            u64::from(self.request_record_days),
            u64::from(CLUSTER_WINDOW_MIN_DAYS),
            u64::from(CLUSTER_WINDOW_MAX_DAYS),
        );
        validate_range(
            &mut errors,
            "partition_maintenance_interval_seconds",
            self.partition_maintenance_interval_seconds,
            60,
            3_600,
        );
        validate_range(
            &mut errors,
            "retention_sweep_interval_seconds",
            self.retention_sweep_interval_seconds,
            30,
            86_400,
        );
        validate_range(
            &mut errors,
            "retention_delete_batch_size",
            u64::from(self.retention_delete_batch_size),
            50,
            10_000,
        );

        let mut mappings: Vec<_> = self.queue_retention.iter().collect();
        mappings.sort_by_key(|(queue, _)| queue.as_str());
        for (queue, period) in mappings {
            let Some(period) = period else {
                continue;
            };
            if let Err(refused) = RetentionDays::parse_period(*period) {
                errors.push(RetentionConfigError::QueuePeriodRefused {
                    queue: queue.clone(),
                    refused,
                });
            }
        }

        let mut listed = HashSet::new();
        for period in &self.retention_periods {
            match RetentionDays::parse_period(*period) {
                Err(refused) => errors.push(RetentionConfigError::PeriodRefused { refused }),
                Ok(days) if !listed.insert(days) => {
                    errors.push(RetentionConfigError::DuplicatePeriod { days: days.get() });
                }
                Ok(_) => {}
            }
        }
        errors
    }

    pub fn validate_queues<'a>(
        &self,
        declared_queues: impl IntoIterator<Item = &'a str>,
    ) -> Vec<RetentionConfigError> {
        let declared: HashSet<&str> = declared_queues.into_iter().collect();
        let mut unknown: Vec<_> = self
            .queue_retention
            .keys()
            .filter(|queue| !declared.contains(queue.as_str()))
            .cloned()
            .collect();
        unknown.sort();
        unknown
            .into_iter()
            .map(|queue| RetentionConfigError::UnknownQueue { queue })
            .collect()
    }

    /// The class a send on this queue stamps when it chooses none: the mapped
    /// period's class, `None` for a queue mapped to forever, or the default
    /// class for an unmapped queue.
    pub fn resolve_queue_retention_class(&self, queue: &str) -> Option<String> {
        match self.queue_retention.get(queue) {
            None => Some(default_retention_class_key()),
            Some(None) => None,
            Some(Some(period)) => Some(validated_days(*period).class_key()),
        }
    }

    /// The retention of one enqueue on this queue when the send chooses
    /// none: the default class for an unmapped queue, forever for a queue
    /// mapped to `None`, or the mapped period.
    pub fn resolve_queue_retention(&self, queue_name: &str) -> EnqueueRetention {
        match self.queue_retention.get(queue_name) {
            None => EnqueueRetention::Default,
            Some(None) => EnqueueRetention::Forever,
            Some(Some(period)) => EnqueueRetention::Period(validated_days(*period)),
        }
    }

    /// The class one send stamps: the queue mapping when the send chooses
    /// none, `None` for forever, or the class of a sendable period.
    pub fn resolve_choice(
        &self,
        queue_name: &str,
        choice: Option<&RetentionChoice>,
    ) -> Result<Option<String>, RetentionConfigError> {
        match choice {
            None => Ok(self.resolve_queue_retention_class(queue_name)),
            Some(RetentionChoice::Forever) => Ok(None),
            Some(RetentionChoice::Period(days)) => {
                let allowed = self.sendable_periods();
                match allowed.contains(days) {
                    true => Ok(Some(days.class_key())),
                    false => Err(RetentionConfigError::UnregisteredPeriod {
                        days: days.get(),
                        allowed: allowed.iter().map(|days| days.get()).collect(),
                    }),
                }
            }
        }
    }

    /// The finite periods a send may choose explicitly: the default, every
    /// mapped period, and `retention_periods`.
    pub fn sendable_periods(&self) -> BTreeSet<RetentionDays> {
        let mut periods = self.mapped_and_listed_periods();
        periods.insert(default_retention_days());
        periods
    }

    /// Every finite period the maintenance owner must register besides the
    /// default, which the library registers: the distinct mapped and listed
    /// periods, in day order. Queues with the same period share one class.
    pub fn registrable_periods(&self) -> Vec<RetentionDays> {
        let default = default_retention_days();
        self.mapped_and_listed_periods()
            .into_iter()
            .filter(|days| *days != default)
            .collect()
    }

    fn mapped_and_listed_periods(&self) -> BTreeSet<RetentionDays> {
        self.queue_retention
            .values()
            .flatten()
            .chain(self.retention_periods.iter())
            .map(|period| validated_days(*period))
            .collect()
    }
}

/// The days of a period that `RetentionConfig::validate` accepted.
fn validated_days(period: Duration) -> RetentionDays {
    match RetentionDays::parse_period(period) {
        Ok(days) => days,
        Err(refused) => panic!("retention period changed after validation: {refused}"),
    }
}

fn validate_range(
    errors: &mut Vec<RetentionConfigError>,
    field: &'static str,
    value: u64,
    min: u64,
    max: u64,
) {
    if !(min..=max).contains(&value) {
        errors.push(RetentionConfigError::OutOfRange {
            field,
            value,
            min,
            max,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_class_key_reads_back_as_the_retention_that_derives_it() {
        assert_eq!(
            EnqueueRetention::from_class_key("forever"),
            Ok(EnqueueRetention::Forever)
        );
        for days in [1, 30, 1_825, 18_250] {
            let key = format!("standard_{days}d");
            let retention = EnqueueRetention::from_class_key(&key).expect("a period key reads");
            assert_eq!(retention.class_key(), key);
        }
        assert_eq!(
            EnqueueRetention::from_class_key("standard_7d").map(EnqueueRetention::class_key),
            Ok(EnqueueRetention::Default.class_key())
        );
    }

    #[test]
    fn a_text_that_no_class_derives_is_refused() {
        for key in [
            "",
            "Forever",
            "standard_0d",
            "standard_18251d",
            "standard_030d",
            "standard_+30d",
            "standard_30",
            "standard_d",
            "standard_99999999999d",
            "STANDARD_30d",
            "standard_30d ",
        ] {
            let refused = EnqueueRetention::from_class_key(key).expect_err(key);
            assert_eq!(refused.key, key);
        }
    }

    #[test]
    fn defaults_and_all_bounds_match_the_retention_contract() {
        let config = RetentionConfig::default();
        assert!(config.validate().is_empty());
        assert_eq!(config.worker_snapshot_days, 7);
        assert_eq!(config.incident_record_days, 30);
        assert_eq!(config.request_record_days, 1);
        assert_eq!(config.partition_maintenance_interval_seconds, 900);
        assert_eq!(config.retention_sweep_interval_seconds, 300);
        assert_eq!(config.retention_delete_batch_size, 500);

        let invalid = RetentionConfig {
            worker_snapshot_days: 0,
            incident_record_days: 1_826,
            request_record_days: 0,
            partition_maintenance_interval_seconds: 59,
            retention_sweep_interval_seconds: 86_401,
            retention_delete_batch_size: 49,
            ..Default::default()
        };
        assert_eq!(invalid.validate().len(), 6);
    }

    #[test]
    fn every_numeric_boundary_is_inclusive_and_one_step_out_is_refused() {
        let cases: &[(&str, u64, u64)] = &[
            ("worker_snapshot_days", 1, 1_825),
            ("incident_record_days", 1, 1_825),
            ("request_record_days", 1, 1_825),
            ("partition_maintenance_interval_seconds", 60, 3_600),
            ("retention_sweep_interval_seconds", 30, 86_400),
            ("retention_delete_batch_size", 50, 10_000),
        ];
        for &(field, min, max) in cases {
            for value in [min, max] {
                let mut config = RetentionConfig::default();
                set_numeric(&mut config, field, value);
                assert!(
                    config.validate().is_empty(),
                    "{field}={value} must be accepted",
                );
            }
            for value in [min - 1, max + 1] {
                let mut config = RetentionConfig::default();
                set_numeric(&mut config, field, value);
                assert!(config.validate().iter().any(|error| matches!(
                    error,
                    RetentionConfigError::OutOfRange { field: found, value: found_value, .. }
                        if *found == field && *found_value == value
                )));
            }
        }
    }

    fn set_numeric(config: &mut RetentionConfig, field: &str, value: u64) {
        match field {
            "worker_snapshot_days" => config.worker_snapshot_days = value as u16,
            "incident_record_days" => config.incident_record_days = value as u16,
            "request_record_days" => config.request_record_days = value as u16,
            "partition_maintenance_interval_seconds" => {
                config.partition_maintenance_interval_seconds = value;
            }
            "retention_sweep_interval_seconds" => config.retention_sweep_interval_seconds = value,
            "retention_delete_batch_size" => config.retention_delete_batch_size = value as u32,
            unknown => panic!("unhandled retention boundary field {unknown}"),
        }
    }

    fn days(count: i64) -> RetentionDays {
        RetentionDays::parse_period(Duration::days(count)).unwrap()
    }

    #[test]
    fn periods_and_queue_mappings_fail_closed() {
        let config = RetentionConfig {
            retention_periods: vec![Duration::days(7), Duration::days(7), Duration::days(18_251)],
            queue_retention: HashMap::from([
                ("bulk".to_owned(), Some(Duration::hours(36))),
                ("empty".to_owned(), Some(Duration::zero())),
                ("forever_queue".to_owned(), None),
                ("week".to_owned(), Some(Duration::days(7))),
            ]),
            ..Default::default()
        };
        let errors = config.validate();
        assert_eq!(errors.len(), 4, "{errors:?}");
        assert!(errors.contains(&RetentionConfigError::QueuePeriodRefused {
            queue: "bulk".to_owned(),
            refused: PeriodRefused::NotWholeDays {
                period: Duration::hours(36)
            },
        }));
        assert!(errors.contains(&RetentionConfigError::QueuePeriodRefused {
            queue: "empty".to_owned(),
            refused: PeriodRefused::TooShort {
                period: Duration::zero()
            },
        }));
        assert!(errors.contains(&RetentionConfigError::DuplicatePeriod { days: 7 }));
        assert!(errors.contains(&RetentionConfigError::PeriodRefused {
            refused: PeriodRefused::TooLong {
                period: Duration::days(18_251)
            },
        }));
    }

    #[test]
    fn precedence_sendable_and_registrable_periods_are_exact() {
        let default_key = default_retention_class_key();
        let config = RetentionConfig {
            retention_periods: vec![Duration::days(14)],
            queue_retention: HashMap::from([
                ("bulk".to_owned(), Some(Duration::days(2))),
                ("shared".to_owned(), Some(Duration::days(2))),
                ("audit".to_owned(), None),
            ]),
            ..Default::default()
        };
        assert!(config.validate().is_empty());
        assert_eq!(
            config.resolve_choice("default", None).unwrap().as_deref(),
            Some(default_key.as_str())
        );
        assert_eq!(
            config.resolve_choice("bulk", None).unwrap().as_deref(),
            Some("standard_2d")
        );
        assert_eq!(config.resolve_choice("audit", None).unwrap(), None);
        assert_eq!(
            config
                .resolve_choice("bulk", Some(&RetentionChoice::Period(days(7))))
                .unwrap()
                .as_deref(),
            Some(default_key.as_str())
        );
        assert_eq!(
            config
                .resolve_choice("bulk", Some(&RetentionChoice::Forever))
                .unwrap(),
            None
        );
        for (period, key) in [(14, "standard_14d"), (2, "standard_2d")] {
            assert_eq!(
                config
                    .resolve_choice("default", Some(&RetentionChoice::Period(days(period))))
                    .unwrap()
                    .as_deref(),
                Some(key),
            );
        }
        assert_eq!(
            config.resolve_choice("default", Some(&RetentionChoice::Period(days(9)))),
            Err(RetentionConfigError::UnregisteredPeriod {
                days: 9,
                allowed: vec![2, 7, 14],
            })
        );
        assert_eq!(
            RetentionChoice::period(Duration::hours(12)),
            Err(PeriodRefused::NotWholeDays {
                period: Duration::hours(12)
            })
        );
        assert_eq!(
            config
                .sendable_periods()
                .into_iter()
                .map(RetentionDays::get)
                .collect::<Vec<_>>(),
            vec![2, 7, 14]
        );
        assert_eq!(config.registrable_periods(), vec![days(2), days(14)]);
    }

    #[test]
    fn unknown_and_retired_keys_are_refused_when_the_config_is_read() {
        for key in [
            "worker_snapshot_dayz",
            "history_leaf_horizon_days",
            "heartbeat_leaf_horizon_hours",
            "paused_workflow_cancel_after",
            "worker_state_retention_hours",
            "terminal_record_retention_hours",
        ] {
            let refused = serde_json::from_value::<RetentionConfig>(serde_json::json!({
                key: 3,
            }))
            .unwrap_err();
            assert!(refused.to_string().contains(key), "{key}: {refused}");
        }
    }

    #[test]
    fn named_classes_are_refused_when_the_config_is_read() {
        let refused = serde_json::from_value::<RetentionConfig>(serde_json::json!({
            "retention_classes": [],
        }))
        .unwrap_err();
        assert!(
            refused
                .to_string()
                .contains("retention_classes was removed"),
            "{refused}"
        );
        let read: RetentionConfig = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(read, RetentionConfig::default());
    }
}
