//! The tap of the feed events that a pool's transactions commit.
//!
//! A worker process that has an event handler wants the feed events that its
//! own transactions commit. A statement of the engine writes its feed group
//! into `perennial_feed_pending` in the same statement, so the events are in the
//! transaction when it commits and nowhere in Rust. A pool with a tap reads
//! the groups of its own transaction (`xact_id` of the transaction) just before
//! `COMMIT` and keeps them in the tap only when the commit succeeded.
//!
//! - A pool with no tap reads nothing and builds nothing.
//! - The tap holds at most [`TAP_GROUPS_MAXIMUM`] groups and
//!   [`TAP_BYTES_MAXIMUM`] bytes. A group that does not fit is dropped and
//!   counted ([`FeedTap::dropped_groups`]); the events of a dropped group stay
//!   in the feed.
//! - A read of the tap is a hand-over: [`FeedTap::take`] empties it.
//!
//! The read before the commit is one statement of the transaction. A failure
//! of it fails the transaction like any other statement.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use super::statement::TypedStatement;

/// The most groups that a tap holds. A group is the events of one write
/// statement. The bound keeps a child that serves a long wake-up from holding
/// events without end; the worker takes the groups at each wake-up end.
pub const TAP_GROUPS_MAXIMUM: usize = 1_024;

/// The most bytes of packed events that a tap holds: 16 MiB, the size of
/// 1,024 groups of 16 KiB. The bound is the memory that a child spends on
/// the notices.
pub const TAP_BYTES_MAXIMUM: usize = 16 * 1024 * 1024;

/// The statement that reads the feed groups of the open transaction.
pub(super) static READ_OWN_GROUPS: TypedStatement = TypedStatement::new(
    "feed_tap_read_own_groups",
    "SELECT event_count, events FROM perennial.perennial_feed_pending \
     WHERE xact_id = pg_current_xact_id()::text::bigint ORDER BY seq",
    &[],
);

/// One feed group: the count of its events and their packed bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TappedGroup {
    pub event_count: i16,
    pub packed: Vec<u8>,
}

#[derive(Debug, Default)]
struct Held {
    groups: Vec<TappedGroup>,
    bytes: usize,
}

/// The groups that the transactions of a pool committed, since the last
/// [`FeedTap::take`].
#[derive(Debug, Default)]
pub struct FeedTap {
    held: Mutex<Held>,
    dropped_groups: AtomicU64,
}

impl FeedTap {
    /// An empty tap.
    pub fn new() -> Self {
        Self::default()
    }

    /// Keep the groups of a committed transaction, in order. A group that
    /// would pass a bound is dropped and counted. Never waits.
    pub(super) fn keep(&self, groups: Vec<TappedGroup>) {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        for group in groups {
            let fits = held.groups.len() < TAP_GROUPS_MAXIMUM
                && held.bytes.saturating_add(group.packed.len()) <= TAP_BYTES_MAXIMUM;
            match fits {
                true => {
                    held.bytes += group.packed.len();
                    held.groups.push(group);
                }
                false => {
                    let _before = self.dropped_groups.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    /// The groups held, in the order of their commits. The tap is empty
    /// after it.
    pub fn take(&self) -> Vec<TappedGroup> {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.bytes = 0;
        std::mem::take(&mut held.groups)
    }

    /// The groups dropped at a bound since the tap was made.
    pub fn dropped_groups(&self) -> u64 {
        self.dropped_groups.load(Ordering::Relaxed)
    }
}
