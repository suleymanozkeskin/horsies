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

/// What becomes of a task that stood in an incident of a shared child process
/// (`perennial_cluster_settings.suspected_tasks`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SuspectedTasks {
    /// Its next attempts are tested alone. A task that crashes there runs alone,
    /// until 100 of its attempts in sequence end without a crash or an operator
    /// shares it again.
    TestAlone,
    /// Only the retry of a suspected run runs alone. A new run of the same task
    /// shares a process.
    KeepShared,
}

impl SuspectedTasks {
    /// The stored code of the setting. Pure.
    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::TestAlone => 1,
            Self::KeepShared => 2,
        }
    }

    /// The setting of the stored code; `None` for a code that is no setting. Pure.
    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::TestAlone),
            2 => Some(Self::KeepShared),
            _ => None,
        }
    }

    /// The setting that the public text names; `None` for another text. Pure.
    pub fn from_text(text: &str) -> Option<Self> {
        match text {
            "TEST_ALONE" => Some(Self::TestAlone),
            "KEEP_SHARED" => Some(Self::KeepShared),
            _ => None,
        }
    }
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
    pub suspected_tasks: SuspectedTasks,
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
