//! How much work one slice of a wake-up takes.
//!
//! A slice is one transaction under one deadline. It holds the row and the lock
//! of its run, so a command on the run waits for its commit. A slice that passes
//! its deadline commits nothing, and the next wake-up meets the same work again.
//! So each phase of a slice that does work for each item asks its [`PhaseRoom`]
//! before each piece, and stops at the first piece that has no room. The slice
//! commits the pieces that it did, and the run is due at once for the rest.
//!
//! The first piece of a phase always has room, so a slice makes progress however
//! slow the database is.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::core::defaults::FEED_GROUP_EVENTS_MAXIMUM;
use crate::db::WorkDeadline;

/// The most pieces with statements of their own that one phase takes. Engine
/// tuning: a larger bound gives fewer wake-ups for the same work, and holds the
/// lock of the run for longer. No result depends on it: a piece that a phase
/// leaves is the first one of the next slice, and the time rule of [`PhaseRoom`]
/// alone keeps a slice inside its deadline.
pub(crate) const PIECES_WITH_STATEMENTS_MAXIMUM: usize = 64;

/// The most rows that the pieces of one phase add to the set statements of the
/// slice: the events of one feed group. A set statement that writes the feed
/// runs once for each group, so a phase adds one run of each.
pub(crate) const SET_ROWS_MAXIMUM: usize = FEED_GROUP_EVENTS_MAXIMUM;

/// One piece of the work of a phase: what it costs the slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SlicePiece {
    statements: PieceStatements,
    set_rows: usize,
}

/// Which statements write a piece.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PieceStatements {
    /// The set statements of the slice, together with the other pieces.
    OfTheSlice,
    /// Statements of its own, whose number does not grow with the slice.
    OfItsOwn,
}

impl SlicePiece {
    /// A piece that sends no statement of its own and adds `set_rows` rows to
    /// the set statements of the slice (a hook run, or an entry that ends).
    pub(crate) const fn in_set_statements(set_rows: usize) -> Self {
        Self {
            statements: PieceStatements::OfTheSlice,
            set_rows,
        }
    }

    /// A piece that sends statements of its own and adds `set_rows` rows to the
    /// set statements of the slice.
    pub(crate) const fn with_statements(set_rows: usize) -> Self {
        Self {
            statements: PieceStatements::OfItsOwn,
            set_rows,
        }
    }

    /// Whether the piece costs the slice nothing that a bound counts.
    const fn is_free(self) -> bool {
        match self.statements {
            PieceStatements::OfTheSlice => self.set_rows == 0,
            PieceStatements::OfItsOwn => false,
        }
    }
}

/// Whether a phase did its first piece.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FirstPiece {
    Open,
    Done,
}

/// The room that one phase of a slice has left.
///
/// A piece has room when it is the first one of the phase, when it costs
/// nothing, or when all of these hold:
/// - the phase did fewer than [`PIECES_WITH_STATEMENTS_MAXIMUM`] pieces with
///   statements of their own;
/// - its rows fit into the [`SET_ROWS_MAXIMUM`] rows of the phase;
/// - half of the time of the slice is left, for the set statements and the
///   commit after the phase.
#[derive(Debug)]
pub(crate) struct PhaseRoom {
    deadline: WorkDeadline,
    first_piece: FirstPiece,
    with_statements: usize,
    set_rows: usize,
}

impl PhaseRoom {
    /// The room of a phase of the slice that ends at `deadline`.
    pub(crate) const fn of(deadline: WorkDeadline) -> Self {
        Self {
            deadline,
            first_piece: FirstPiece::Open,
            with_statements: 0,
            set_rows: 0,
        }
    }

    /// Whether `piece` has room. A phase stops at the first piece that has none.
    /// Reads the monotonic clock.
    pub(crate) fn admits(&self, piece: SlicePiece) -> bool {
        match self.first_piece {
            FirstPiece::Open => true,
            FirstPiece::Done => {
                piece.is_free()
                    || (self.with_statements < PIECES_WITH_STATEMENTS_MAXIMUM
                        && self.set_rows.saturating_add(piece.set_rows) <= SET_ROWS_MAXIMUM
                        && half_of_the_time_is_left(self.deadline))
            }
        }
    }

    /// Counts `piece`, which the phase does.
    pub(crate) fn count(&mut self, piece: SlicePiece) {
        self.first_piece = FirstPiece::Done;
        self.set_rows = self.set_rows.saturating_add(piece.set_rows);
        match piece.statements {
            PieceStatements::OfTheSlice => {}
            PieceStatements::OfItsOwn => self.with_statements += 1,
        }
    }

    /// Counts `piece` when it has room, and answers whether it has.
    pub(crate) fn take(&mut self, piece: SlicePiece) -> bool {
        let has_room = self.admits(piece);
        if has_room {
            self.count(piece);
        }
        has_room
    }
}

/// Whether half of the time of `deadline` is left. Reads the monotonic clock.
fn half_of_the_time_is_left(deadline: WorkDeadline) -> bool {
    deadline
        .left()
        .is_some_and(|left| left >= deadline.bound() / 2)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    const UNIT: Duration = Duration::from_secs(30);

    fn room() -> PhaseRoom {
        PhaseRoom::of(WorkDeadline::caller_work(UNIT))
    }

    /// Takes `piece` again and again until it has no room, at most
    /// `SET_ROWS_MAXIMUM + 1` times.
    fn taken(room: &mut PhaseRoom, piece: SlicePiece) -> usize {
        (0..=SET_ROWS_MAXIMUM)
            .take_while(|_| room.take(piece))
            .count()
    }

    #[tokio::test(start_paused = true)]
    async fn a_phase_stops_at_its_bound_of_pieces_with_statements() {
        let own = SlicePiece::with_statements(0);
        assert_eq!(taken(&mut room(), own), PIECES_WITH_STATEMENTS_MAXIMUM);
    }

    #[tokio::test(start_paused = true)]
    async fn a_phase_stops_before_the_rows_of_a_second_feed_group() {
        let hooks = 300;
        let piece = SlicePiece::in_set_statements(hooks);
        assert_eq!(taken(&mut room(), piece), SET_ROWS_MAXIMUM / hooks);
    }

    #[tokio::test(start_paused = true)]
    async fn a_piece_that_costs_nothing_always_has_room() {
        let mut full = room();
        let own = SlicePiece::with_statements(0);
        let _taken = taken(&mut full, own);
        assert!(!full.admits(own), "the phase is full");
        assert!(full.admits(SlicePiece::in_set_statements(0)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_phase_stops_when_less_than_half_of_the_time_is_left() {
        let mut phase = room();
        let own = SlicePiece::with_statements(0);
        assert!(phase.take(own));
        tokio::time::advance(UNIT / 2).await;
        assert!(phase.take(own), "half of the time is left");
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(!phase.take(own));
    }

    /// A slice whose time is over still does one piece of each phase: the next
    /// slice does not meet the same work again.
    #[tokio::test(start_paused = true)]
    async fn the_first_piece_of_a_phase_has_room_at_any_time_and_of_any_size() {
        let mut late = room();
        tokio::time::advance(UNIT).await;
        let large = SlicePiece::with_statements(SET_ROWS_MAXIMUM + 1);
        assert!(late.take(large));
        assert!(!late.take(SlicePiece::with_statements(0)));
    }
}
