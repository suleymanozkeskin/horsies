use chrono::{DateTime, Utc};
use uuid::Uuid;

/// Row from the `perennial_heartbeats` table (`baseline/0001_tables.sql`): one
/// field per column, in the table's column order. Every column is NOT NULL.
///
/// Heartbeats are written by workers while tasks are CLAIMED or RUNNING,
/// and read by the recovery system to detect stale tasks (worker crashes).
/// The table has no key: no column set is held unique.
#[derive(Debug, Clone)]
pub struct HeartbeatRow {
    pub task_id: Uuid,
    /// `claimer` or `runner` (CHECK `perennial_heartbeats_role_known`).
    pub role: String,
    pub sent_at: DateTime<Utc>,
    pub sender_id: String,
    pub hostname: String,
    pub pid: i32,
}

#[cfg(test)]
mod tests {
    use super::HeartbeatRow;

    #[test]
    fn a_heartbeat_row_is_debug_and_clone() {
        fn assert_debug_clone<T: std::fmt::Debug + Clone>() {}
        assert_debug_clone::<HeartbeatRow>();
    }

    // Deferred to schema-install phase: `a_baseline_heartbeat_row_decodes_into_heartbeat_row`.
}
