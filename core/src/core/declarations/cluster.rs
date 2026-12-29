//! The settings that an app declares for its whole cluster.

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

/// Cluster-wide settings written to `perennial_cluster_settings`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterSettingsDeclaration {
    pub stored_value_limit: i64,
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
    pub(crate) fn cluster_cap_limit(&self) -> Option<i32> {
        self.cluster_cap.map(|cap| cap.limit)
    }
}
