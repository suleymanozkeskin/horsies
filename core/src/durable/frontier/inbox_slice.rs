//! Which items of the inbox of a durable run one phase 1 takes.
//!
//! Phase 1 takes the items in the order of their seqs, and it takes a prefix of
//! them. The first item that stays ends the prefix:
//! - An item that has no room in the slice ([`PhaseRoom`]). The wake-up yields, and
//!   the next one, due at once, goes on with this item.
//! - The change of another run of the open wait, when phase 1 did not lock that run.
//!   The wait takes its items in their order, and the items that stay make the run
//!   due again at once.
//!
//! After the first item that stays, phase 1 takes commands only: a command waits for
//! no other item.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use uuid::Uuid;

use crate::durable::waits::LockedTargets;
use perennial_core_db::db::WorkDeadline;
use perennial_core_store::workflow_engine::signals::matching::WaitInboxItem;
use perennial_core_store::workflow_engine::slice_work::{PhaseRoom, SlicePiece};

/// What phase 1 left in the inbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum InboxRest {
    /// No item for want of room. Changes of runs that phase 1 did not lock can stay,
    /// with the items after them: only the open wait needs them.
    NoneForWantOfRoom,
    /// At least one item for want of room. A left item can change every later part
    /// of the wake-up: the slice does no more than write what it took.
    Items,
}

/// The inbox of the run as the open wait reads it.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct WaitInbox {
    /// The items in inbox order, but those of confirmed members, and then one
    /// change item of each run that the look at the time of the wait left.
    pub(super) items: Vec<WaitInboxItem>,
    /// How many of `items`, from the first one, phase 1 took for the wait.
    pub(super) settled: usize,
    /// The count of items that the inbox held.
    pub(super) rows: usize,
    pub(super) rest: InboxRest,
}

/// The items that one phase 1 takes, as it goes through the inbox.
pub(super) struct InboxSlice<'a> {
    locked_targets: &'a LockedTargets,
    room: PhaseRoom,
    /// The changed runs whose facts the open wait reads in this slice.
    read_runs: BTreeSet<Uuid>,
    items: Vec<WaitInboxItem>,
    /// The place in `items` of the first one that stays.
    first_left: Option<usize>,
    rest: InboxRest,
}

impl<'a> InboxSlice<'a> {
    /// A slice that ends at `deadline` and has taken nothing yet. Pure.
    pub(super) fn of(locked_targets: &'a LockedTargets, deadline: WorkDeadline) -> Self {
        Self {
            locked_targets,
            room: PhaseRoom::of(deadline),
            read_runs: BTreeSet::new(),
            items: Vec::new(),
            first_left: None,
            rest: InboxRest::NoneForWantOfRoom,
        }
    }

    /// Adds `item`, the next one of the inbox, and answers whether phase 1 takes it.
    /// `cost` is what phase 1 does for it. The change of a run that the open wait
    /// reads costs a piece with statements of its own, once for each run: the wait
    /// reads the run after the last item. Reads the monotonic clock.
    pub(super) fn takes(&mut self, item: WaitInboxItem, cost: SlicePiece) -> bool {
        let place = self.items.len();
        self.items.push(item);
        let waits_for_no_item = item == WaitInboxItem::Command;
        if self.first_left.is_some() && !waits_for_no_item {
            return false;
        }
        let piece = match item {
            WaitInboxItem::RunChanged { other_run_id } => {
                if self.locked_targets.leaves_item_of(other_run_id) {
                    self.first_left = Some(place);
                    return false;
                }
                self.cost_of_read(other_run_id)
            }
            WaitInboxItem::StepEnded { .. }
            | WaitInboxItem::SignalArrived { .. }
            | WaitInboxItem::Command => cost,
        };
        if self.room.take(piece) {
            return true;
        }
        let _first = self.first_left.get_or_insert(place);
        self.rest = InboxRest::Items;
        false
    }

    /// Adds the run `other_run_id` after the last item of the inbox: the look at the
    /// time of the wait left it to this phase 1. It asks for no room. No item stands for
    /// the run, so a slice that left it would leave it to the next one again, and
    /// [`LockedTargets`] bounds the runs that one phase 1 reads. Pure.
    pub(super) fn add_run_of_the_look(&mut self, other_run_id: Uuid) {
        let place = self.items.len();
        self.items.push(WaitInboxItem::RunChanged { other_run_id });
        if self.first_left.is_none() && self.locked_targets.leaves_item_of(other_run_id) {
            self.first_left = Some(place);
        }
    }

    /// What the change of the run `other_run_id` costs: the read of its facts, when
    /// the open wait reads it and no item before this one paid for it.
    fn cost_of_read(&mut self, other_run_id: Uuid) -> SlicePiece {
        let is_read_first =
            self.locked_targets.reads(other_run_id) && self.read_runs.insert(other_run_id);
        match is_read_first {
            true => SlicePiece::with_statements(0),
            false => SlicePiece::in_set_statements(0),
        }
    }

    /// The items for the open wait, from an inbox of `rows` items. Pure.
    pub(super) fn into_wait_inbox(self, rows: usize) -> WaitInbox {
        WaitInbox {
            settled: self.first_left.unwrap_or(self.items.len()),
            items: self.items,
            rows,
            rest: self.rest,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use perennial_core_store::workflow_engine::slice_work::{
        PIECES_WITH_STATEMENTS_MAXIMUM, SET_ROWS_MAXIMUM,
    };

    const UNIT: Duration = Duration::from_secs(30);
    const OWN: SlicePiece = SlicePiece::with_statements(0);
    const FREE: SlicePiece = SlicePiece::in_set_statements(0);

    fn ended(step_seq: usize) -> WaitInboxItem {
        let step_seq = i32::try_from(step_seq).expect("a step number");
        WaitInboxItem::StepEnded { step_seq }
    }

    fn changed(run: u128) -> WaitInboxItem {
        let other_run_id = Uuid::from_u128(run);
        WaitInboxItem::RunChanged { other_run_id }
    }

    fn no_wait() -> LockedTargets {
        LockedTargets::Every {
            read: BTreeSet::new(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_slice_takes_the_first_items_up_to_its_bound() {
        let targets = no_wait();
        let mut slice = InboxSlice::of(&targets, WorkDeadline::caller_work(UNIT));
        let count = PIECES_WITH_STATEMENTS_MAXIMUM + 5;
        let taken: Vec<bool> = (0..count)
            .map(|step| slice.takes(ended(step), OWN))
            .collect();
        let expected: Vec<bool> = (0..count)
            .map(|step| step < PIECES_WITH_STATEMENTS_MAXIMUM)
            .collect();
        assert_eq!(taken, expected);
        assert!(
            !slice.takes(ended(count), FREE),
            "it is after the first left"
        );
        assert!(!slice.takes(WaitInboxItem::Command, OWN), "no room");
        let inbox = slice.into_wait_inbox(count + 2);
        assert_eq!(inbox.rest, InboxRest::Items);
        assert_eq!(inbox.settled, PIECES_WITH_STATEMENTS_MAXIMUM);
        assert_eq!((inbox.items.len(), inbox.rows), (count + 2, count + 2));
    }

    /// The step after the full slice has too many hooks for it. The command after
    /// that step has room, and waits for no other item.
    #[tokio::test(start_paused = true)]
    async fn a_command_after_an_item_with_no_room_is_taken() {
        let targets = no_wait();
        let mut slice = InboxSlice::of(&targets, WorkDeadline::caller_work(UNIT));
        assert!(slice.takes(ended(1), SlicePiece::in_set_statements(SET_ROWS_MAXIMUM)));
        assert!(!slice.takes(ended(2), SlicePiece::in_set_statements(1)));
        assert!(!slice.takes(ended(3), FREE));
        assert!(slice.takes(WaitInboxItem::Command, OWN));
        let inbox = slice.into_wait_inbox(4);
        assert_eq!((inbox.settled, inbox.rest), (1, InboxRest::Items));
    }

    /// Only the open wait needs the items of a run that is not locked, so the
    /// wake-up goes on.
    #[tokio::test(start_paused = true)]
    async fn a_change_of_a_run_that_is_not_locked_ends_the_prefix_and_leaves_nothing_else() {
        let targets = LockedTargets::First {
            read: BTreeSet::from([Uuid::from_u128(1)]),
            left: BTreeSet::from([Uuid::from_u128(2)]),
        };
        let mut slice = InboxSlice::of(&targets, WorkDeadline::caller_work(UNIT));
        assert!(slice.takes(changed(1), FREE));
        assert!(!slice.takes(changed(2), FREE));
        assert!(!slice.takes(changed(1), FREE), "it is after the first left");
        assert!(slice.takes(WaitInboxItem::Command, OWN));
        let inbox = slice.into_wait_inbox(4);
        assert_eq!(
            (inbox.settled, inbox.rest),
            (1, InboxRest::NoneForWantOfRoom)
        );
    }

    /// A slice without room and without time still reads them, so the time of the wait
    /// answers in the end.
    #[tokio::test(start_paused = true)]
    async fn a_run_of_the_look_at_the_time_of_the_wait_asks_for_no_room() {
        let targets = LockedTargets::First {
            read: BTreeSet::from([Uuid::from_u128(1)]),
            left: BTreeSet::from([Uuid::from_u128(2)]),
        };
        let mut slice = InboxSlice::of(&targets, WorkDeadline::caller_work(UNIT));
        for step in 0..PIECES_WITH_STATEMENTS_MAXIMUM {
            assert!(slice.takes(ended(step), OWN), "step {step}");
        }
        tokio::time::advance(UNIT).await;
        slice.add_run_of_the_look(Uuid::from_u128(1));
        slice.add_run_of_the_look(Uuid::from_u128(2));
        let inbox = slice.into_wait_inbox(PIECES_WITH_STATEMENTS_MAXIMUM);
        assert_eq!(
            (inbox.settled, inbox.rest),
            (
                PIECES_WITH_STATEMENTS_MAXIMUM + 1,
                InboxRest::NoneForWantOfRoom
            )
        );
    }

    /// The reads of the open wait come after the items, so each of them has its place
    /// among the pieces of the slice.
    #[tokio::test(start_paused = true)]
    async fn each_run_that_the_wait_reads_is_one_piece_of_the_slice() {
        let runs = 1..=u128::try_from(PIECES_WITH_STATEMENTS_MAXIMUM).expect("a count");
        let targets = LockedTargets::Every {
            read: runs.clone().map(Uuid::from_u128).collect(),
        };
        let mut slice = InboxSlice::of(&targets, WorkDeadline::caller_work(UNIT));
        for run in runs.clone().chain(runs) {
            assert!(slice.takes(changed(run), FREE), "run {run}");
        }
        assert!(slice.takes(changed(9_999), FREE), "no member waits for it");
        assert!(!slice.takes(ended(1), OWN), "the reads fill the slice");
    }
}
