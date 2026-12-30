//! The settings that an app declares for its whole cluster.

use crate::core::defaults::STORED_VALUE_MAXIMUM;

/// Lower bound on `perennial_cluster_settings.stored_value_limit` (1 KiB).
pub const STORED_VALUE_MIN_BYTES: i64 = 1_024;

/// Upper bound on `perennial_cluster_settings.batches_at_once`.
pub const BATCHES_AT_ONCE_MAXIMUM: i32 = 10_000;

/// Upper bound on retention window settings in `perennial_cluster_settings`.
pub const MAX_CLUSTER_WINDOW_DAYS: i16 = 1_825;

/// The cap of the running tasks of the whole cluster. The stripes of its
/// permit pool exist only inside the cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClusterCapDeclaration {
    pub limit: i32,
    /// Optional explicit stripe count for the cluster permit pool (`1..=64` and `<= limit`).
    /// Defaults to `min(64, limit)`.
    pub stripes: Option<i16>,
}

/// The size limit of one stored value that an app declares for its cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoredValueLimitDeclaration {
    /// At most this many bytes: `STORED_VALUE_MIN_BYTES..=STORED_VALUE_MAXIMUM`.
    AtMostBytes(i64),
    /// The largest value that storage can carry: [`STORED_VALUE_MAXIMUM`] of the
    /// build that asks. The database holds the choice and not the number, so an app
    /// with it follows a release with another ceiling.
    LargestStorable,
}

impl StoredValueLimitDeclaration {
    /// `perennial_cluster_settings.stored_value_limit_kind` of `AtMostBytes`.
    pub const KIND_AT_MOST_BYTES: i16 = 1;
    /// `perennial_cluster_settings.stored_value_limit_kind` of `LargestStorable`.
    pub const KIND_LARGEST_STORABLE: i16 = 2;

    /// The limit in bytes, for this build. Pure.
    pub const fn bytes(self) -> i64 {
        match self {
            Self::AtMostBytes(bytes) => bytes,
            Self::LargestStorable => STORED_VALUE_MAXIMUM as i64,
        }
    }

    /// The value of the `stored_value_limit_kind` column. Pure.
    pub const fn stored_kind(self) -> i16 {
        match self {
            Self::AtMostBytes(_) => Self::KIND_AT_MOST_BYTES,
            Self::LargestStorable => Self::KIND_LARGEST_STORABLE,
        }
    }

    /// The value of the `stored_value_limit` column: the bytes, or null for the
    /// largest storable value. Pure.
    pub const fn stored_bytes(self) -> Option<i64> {
        match self {
            Self::AtMostBytes(bytes) => Some(bytes),
            Self::LargestStorable => None,
        }
    }
}

/// The text of a problem or a finding: `8388608 bytes`, `the largest storable value`.
impl std::fmt::Display for StoredValueLimitDeclaration {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AtMostBytes(bytes) => write!(formatter, "{bytes} bytes"),
            Self::LargestStorable => formatter.write_str("the largest storable value"),
        }
    }
}

/// Cluster-wide settings written to `perennial_cluster_settings`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterSettingsDeclaration {
    pub stored_value_limit: StoredValueLimitDeclaration,
    /// The cluster-wide cap, or none when the cluster has no cap.
    pub cluster_cap: Option<ClusterCapDeclaration>,
    pub worker_snapshot_days: i16,
    pub incident_record_days: i16,
    pub request_record_days: i16,
    pub batches_at_once: i32,
    /// The shared lock table entries that the live check keeps free for the
    /// applications of the server that are not Perennial apps. The server
    /// checks read it; no column stores it.
    pub lock_entries_for_other_apps: u32,
}

impl ClusterSettingsDeclaration {
    /// The value of the `cluster_cap` column: the limit, or null without a cap.
    pub fn cluster_cap_limit(&self) -> Option<i32> {
        self.cluster_cap.map(|cap| cap.limit)
    }
}
