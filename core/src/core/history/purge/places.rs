//! Where the purge of each range goes on at the next pass.
//!
//! A pass reads the ended runs of a range in `(ended_at, id)` order and
//! handles a bounded count of them. The place of a range is the last run that
//! a pass handled: deleted, kept, or refused by the server. The next pass goes
//! on behind it, so runs that stay (a released child is still open, a row
//! that the server does not delete) hide the runs behind them for a bounded
//! count of passes. A pass that reaches the last ended run clears the place,
//! and the next pass starts at the first ended run again.
//!
//! The places are the memory of one worker. A worker that starts has none and
//! reads each range from its first ended run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use uuid::Uuid;

/// Where a page of the ended runs of a range starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PageCursor {
    /// The first page: before every ended run.
    Start,
    /// The page after the run with this end time and id.
    After { ended_at: DateTime<Utc>, id: Uuid },
}

/// The place of each range whose last pass did not reach its last ended run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PurgePlaces {
    of_range: BTreeMap<i32, PageCursor>,
}

impl PurgePlaces {
    /// Where the next page of the range `range_id` starts. Pure.
    pub(super) fn of(&self, range_id: i32) -> PageCursor {
        match self.of_range.get(&range_id) {
            Some(cursor) => *cursor,
            None => PageCursor::Start,
        }
    }

    /// Keeps `cursor` as the place of the range `range_id`.
    pub(super) fn set(&mut self, range_id: i32, cursor: PageCursor) {
        match cursor {
            PageCursor::Start => {
                self.of_range.remove(&range_id);
            }
            PageCursor::After { .. } => {
                self.of_range.insert(range_id, cursor);
            }
        }
    }

    /// Forgets the place of every range that is not in `range_ids`, the ranges
    /// that qualify for a purge now: the memory holds one place for each of
    /// them at most.
    pub(super) fn keep_only(&mut self, range_ids: &BTreeSet<i32>) {
        self.of_range
            .retain(|range_id, _cursor| range_ids.contains(range_id));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn behind(second: i64) -> PageCursor {
        PageCursor::After {
            ended_at: DateTime::from_timestamp(second, 0).expect("a time"),
            id: Uuid::from_u128(7),
        }
    }

    #[test]
    fn a_range_starts_at_its_first_run_until_a_place_is_kept_and_again_after_it_is_cleared() {
        let mut places = PurgePlaces::default();
        assert_eq!(places.of(3), PageCursor::Start);
        places.set(3, behind(10));
        places.set(4, behind(20));
        assert_eq!(places.of(3), behind(10));
        places.set(3, PageCursor::Start);
        assert_eq!(places.of(3), PageCursor::Start);
        assert_eq!(places.of(4), behind(20));
    }

    #[test]
    fn a_range_that_left_the_purge_loses_its_place() {
        let mut places = PurgePlaces::default();
        places.set(3, behind(10));
        places.set(4, behind(20));
        places.keep_only(&BTreeSet::from([4]));
        assert_eq!(places.of(3), PageCursor::Start);
        assert_eq!(places.of(4), behind(20));
    }
}
