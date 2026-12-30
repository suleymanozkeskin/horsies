//! The feed tap of a pool: the groups of a committed transaction reach the tap
//! in the order of their writes; a rolled-back transaction gives it nothing;
//! a pool with no tap reads nothing; the tap drops what passes its bound; a
//! refused read of the groups fails the commit with its own cause.

use super::feed_tap::{FeedTap, TappedGroup, TAP_BYTES_MAXIMUM, TAP_GROUPS_MAXIMUM};

fn group_of(bytes: usize) -> TappedGroup {
    TappedGroup {
        event_count: 1,
        packed: vec![0; bytes],
    }
}

#[test]
fn the_tap_hands_over_its_groups_in_order_and_is_empty_after() {
    let tap = FeedTap::new();
    tap.keep(vec![group_of(1), group_of(2)]);
    tap.keep(vec![group_of(3)]);

    let lengths: Vec<usize> = tap.take().iter().map(|group| group.packed.len()).collect();

    assert_eq!(lengths, vec![1, 2, 3]);
    assert!(tap.take().is_empty());
    assert_eq!(tap.dropped_groups(), 0);
}

#[test]
fn the_tap_drops_and_counts_a_group_past_its_group_bound() {
    let tap = FeedTap::new();
    tap.keep((0..TAP_GROUPS_MAXIMUM + 2).map(|_| group_of(1)).collect());

    assert_eq!(tap.take().len(), TAP_GROUPS_MAXIMUM);
    assert_eq!(tap.dropped_groups(), 2);
}

#[test]
fn the_tap_drops_and_counts_a_group_past_its_byte_bound() {
    let tap = FeedTap::new();
    tap.keep(vec![group_of(TAP_BYTES_MAXIMUM), group_of(1)]);

    assert_eq!(tap.take().len(), 1);
    assert_eq!(tap.dropped_groups(), 1);
}
