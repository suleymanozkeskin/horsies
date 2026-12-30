//! Validated partition-maintenance configuration and command parameters.

use std::time::Duration;

use chrono::NaiveDate;

use perennial_core_db::db::SqlIdentifier;
use perennial_core_model::core::defaults::{
    FEED_KEEP_DAYS, FEED_LEAF_POSITIONS, FEED_LEAVES_AHEAD, LEAF_ANALYZE_PAGES_TRIGGER,
    LEAF_LEAD_TIME_LEAVES, MAX_CLIENT_CLOCK_SKEW_SECS,
};

/// Default session `lock_timeout` in microseconds for `DETACH PARTITION ... CONCURRENTLY`
/// and `DETACH PARTITION ... FINALIZE`.
pub const DETACH_STATEMENT_TIMEOUT_MICROS: u64 = 5_000_000;

/// Checks whether `name` is an unquoted lowercase PostgreSQL identifier fitting
/// within 63 bytes.
pub fn is_safe_identifier(name: &str) -> bool {
    SqlIdentifier::parse(name).is_ok()
}

/// Options governing a partition coverage pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoverageOptions {
    /// Whole future leaf widths pre-created ahead of the current UTC date.
    /// Defaults to [`LEAF_LEAD_TIME_LEAVES`] (`3`).
    pub lead_leaves: u16,
    /// Positions covered by each `perennial_feed_events` leaf partition.
    /// Defaults to [`FEED_LEAF_POSITIONS`] (`67_108_864`).
    pub feed_leaf_positions: i64,
    /// Whole empty feed leaves kept ahead of `perennial_feed_counter.next_position`.
    /// Defaults to [`FEED_LEAVES_AHEAD`] (`2`).
    pub feed_leaves_ahead: i32,
    /// Optional explicit inclusive UTC date span `(from_date, to_date)` to cover
    /// in addition to (or instead of) the clock-driven lead window.
    pub explicit_dates: Option<(NaiveDate, NaiveDate)>,
}

impl Default for CoverageOptions {
    fn default() -> Self {
        Self {
            lead_leaves: LEAF_LEAD_TIME_LEAVES,
            feed_leaf_positions: FEED_LEAF_POSITIONS as i64,
            feed_leaves_ahead: FEED_LEAVES_AHEAD as i32,
            explicit_dates: None,
        }
    }
}

/// Options governing a partition range close pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloseOptions {
    /// Maximum client clock skew tolerated past `upper_id` before a range is
    /// eligible to close. Defaults to [`MAX_CLIENT_CLOCK_SKEW_SECS`] (5 minutes).
    pub max_id_skew: Duration,
    /// Optional cap on candidate ranges inspected in one pass.
    pub max_ranges_per_pass: Option<usize>,
}

impl Default for CloseOptions {
    fn default() -> Self {
        Self {
            max_id_skew: Duration::from_secs(MAX_CLIENT_CLOCK_SKEW_SECS as u64),
            max_ranges_per_pass: None,
        }
    }
}

/// Options governing an expired-range and expired-feed-leaf drop pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DropOptions {
    /// Session `lock_timeout` in microseconds for `DETACH PARTITION ... CONCURRENTLY`
    /// and `DETACH PARTITION ... FINALIZE`. Must be positive; defaults to
    /// [`DETACH_STATEMENT_TIMEOUT_MICROS`] (`5_000_000` microseconds).
    pub detach_lock_timeout_micros: u64,
    /// Minimum age of a full feed leaf's newest sequenced group before drop
    /// eligibility. Defaults to [`FEED_KEEP_DAYS`] (7 days).
    pub feed_keep: Duration,
    /// Optional cap on fact ranges processed in one drop pass.
    pub max_ranges_per_pass: Option<usize>,
    /// Optional cap on feed leaves processed in one drop pass.
    pub max_feed_leaves_per_pass: Option<usize>,
}

impl Default for DropOptions {
    fn default() -> Self {
        Self {
            detach_lock_timeout_micros: DETACH_STATEMENT_TIMEOUT_MICROS,
            feed_keep: Duration::from_secs(u64::from(FEED_KEEP_DAYS) * 86_400),
            max_ranges_per_pass: None,
            max_feed_leaves_per_pass: None,
        }
    }
}

/// Options governing the 32-page one-time open-leaf `ANALYZE` pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AnalyzeOptions {
    /// Minimum main-fork relation size in 8 KiB heap pages before an open leaf
    /// is analyzed. Defaults to [`LEAF_ANALYZE_PAGES_TRIGGER`] (`32` pages = 256 KiB).
    /// Values below `1` are clamped to `1` so empty leaves are never analyzed.
    pub min_heap_pages: u32,
    /// Optional cap on leaves analyzed in one pass.
    pub max_leaves_per_pass: Option<usize>,
}

impl Default for AnalyzeOptions {
    fn default() -> Self {
        Self {
            min_heap_pages: LEAF_ANALYZE_PAGES_TRIGGER,
            max_leaves_per_pass: None,
        }
    }
}

impl AnalyzeOptions {
    /// Minimum main-fork byte size (`max(1, min_heap_pages) * 8192`).
    pub fn min_bytes(self) -> i64 {
        i64::from(self.min_heap_pages.max(1)).saturating_mul(8_192)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifier_contract_accepts_only_postgres_safe_names() {
        assert!(is_safe_identifier("a"));
        assert!(is_safe_identifier(&"a".repeat(63)));
        for value in ["", "Upper", "1leading", "has-hyphen", "has space"] {
            assert!(!is_safe_identifier(value), "accepted {value:?}");
        }
        assert!(!is_safe_identifier(&"a".repeat(64)));
    }

    #[test]
    fn default_maintenance_options_match_engine_constants() {
        let coverage = CoverageOptions::default();
        assert_eq!(coverage.lead_leaves, 3);
        assert_eq!(coverage.feed_leaf_positions, 67_108_864);
        assert_eq!(coverage.feed_leaves_ahead, 2);
        assert!(coverage.explicit_dates.is_none());

        let close = CloseOptions::default();
        assert_eq!(close.max_id_skew, Duration::from_secs(300));

        let drop = DropOptions::default();
        assert_eq!(drop.detach_lock_timeout_micros, 5_000_000);
        assert_eq!(drop.feed_keep, Duration::from_secs(7 * 86_400));

        let analyze = AnalyzeOptions::default();
        assert_eq!(analyze.min_heap_pages, 32);
        assert_eq!(analyze.min_bytes(), 32 * 8_192);
        assert_eq!(
            AnalyzeOptions {
                min_heap_pages: 0,
                max_leaves_per_pass: None,
            }
            .min_bytes(),
            8_192
        );
    }
}
