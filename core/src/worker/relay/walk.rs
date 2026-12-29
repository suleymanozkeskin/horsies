//! The walk of a relay over one source of caller commands, kept between its
//! passes, and when the relay passes again.
//!
//! A walk begins at the oldest queued command and ends after the last command
//! that was queued when it began (by `queued_at`, then `command_id`). It tries
//! each command at most once. A pass tries a bounded number of commands, so a
//! walk can take several passes: the next pass goes on behind the last command
//! that the walk tried. So commands that stay queued never keep the commands
//! behind them from the relay, whatever their number and their failure.
//!
//! The commands of one caller's transaction have one `queued_at`, the start of
//! that transaction, and ascending ids in the order of its calls. Behind a
//! command that stays queued the walk goes on after the whole transaction: the
//! later calls of the transaction wait for that command, so the calls of one
//! transaction are applied in their order. Two transactions with one
//! `queued_at` count as one.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

/// The order of a relay queue: by `queued_at`, then by `command_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct QueueKey {
    pub(crate) queued_at: DateTime<Utc>,
    pub(crate) command_id: Uuid,
}

impl QueueKey {
    /// The last key that a command of the caller's transaction of this key can
    /// have. Pure.
    const fn end_of_its_transaction(self) -> Self {
        Self {
            queued_at: self.queued_at,
            command_id: Uuid::from_u128(u128::MAX),
        }
    }
}

/// How far a walk has read its queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PassCursor {
    /// The database time of the first read of the walk: the walk reads no
    /// command queued after it.
    pub(crate) began_at: DateTime<Utc>,
    /// The walk reads no command at or before this key again.
    pub(crate) last_read: QueueKey,
}

/// Where the next read of a walk starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PassPosition {
    /// The walk has read nothing: the next read takes the oldest commands.
    Start,
    /// The next read takes the commands after the cursor.
    After(PassCursor),
}

/// What a command that the relay tried left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TriedCommand {
    /// The Perennial database holds its answer.
    Applied,
    /// It stays queued.
    StaysQueued,
    /// It stays queued: a signal whose run a queued command can still make.
    WaitsForItsRun,
}

/// How one pass of a walk ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WalkPassEnd {
    /// The pass tried the most commands that it may try.
    AtItsBound,
    /// The pass read the last command of the walk.
    AtTheLastCommand,
    /// The pass ended before both: at a failure that the next command would
    /// meet too, at the relay lock of another relay, or at the stop of the
    /// relay.
    Cut,
}

/// When a relay passes again after a pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum NextRelayPass {
    /// At once: the walk can have a command that no pass tried, or a new walk
    /// can apply a command that this one could not.
    AtOnce,
    /// At the next wake of the relay (a notice, its poll or its safety pass).
    #[default]
    AtTheNextWake,
}

/// When a walk began, seen from the last wake of its relay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalkBegan {
    /// The walk reaches each command that was queued at the last wake.
    SinceTheLastWake,
    /// A command that was queued at the last wake can be missing in the walk.
    BeforeTheLastWake,
}

/// A walk that tried a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WalkUnderWay {
    /// The next pass reads the commands after it.
    cursor: PassCursor,
    began: WalkBegan,
    /// The commands that the walk applied.
    applied: usize,
    /// The signals of the walk that stay queued because their run does not
    /// exist.
    signals_without_run: usize,
}

/// How far a relay is in its queue: its memory between two passes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum RelayWalk {
    /// No walk is under way: the next pass begins one at the oldest command.
    #[default]
    NotBegun,
    /// The next pass goes on with this walk.
    UnderWay(WalkUnderWay),
}

impl RelayWalk {
    /// Where the next read of the walk starts. Pure.
    pub(super) const fn position(self) -> PassPosition {
        match self {
            Self::NotBegun => PassPosition::Start,
            Self::UnderWay(walk) => PassPosition::After(walk.cursor),
        }
    }

    /// Whether the walk leaves the command `key` queued with no try: an earlier
    /// call of its caller's transaction stays queued. For the commands that a
    /// pass read behind the position of the walk. Pure.
    pub(super) fn passes_over(self, key: QueueKey) -> bool {
        match self {
            Self::NotBegun => false,
            Self::UnderWay(walk) => key <= walk.cursor.last_read,
        }
    }

    /// Goes on behind the command `tried`, which the pass read at `read`:
    /// behind its whole caller's transaction when it stays queued.
    pub(super) fn go_behind(&mut self, read: PassCursor, tried: TriedCommand) {
        let (last_read, applied, signals_without_run) = match tried {
            TriedCommand::Applied => (read.last_read, 1, 0),
            TriedCommand::StaysQueued => (read.last_read.end_of_its_transaction(), 0, 0),
            TriedCommand::WaitsForItsRun => (read.last_read.end_of_its_transaction(), 0, 1),
        };
        let cursor = PassCursor {
            began_at: read.began_at,
            last_read,
        };
        *self = Self::UnderWay(match *self {
            Self::NotBegun => WalkUnderWay {
                cursor,
                began: WalkBegan::SinceTheLastWake,
                applied,
                signals_without_run,
            },
            Self::UnderWay(walk) => WalkUnderWay {
                cursor,
                began: walk.began,
                applied: walk.applied + applied,
                signals_without_run: walk.signals_without_run + signals_without_run,
            },
        });
    }

    /// Notes a wake of the relay: a walk under way began before it, so the walk
    /// does not reach each command that is queued now.
    pub(crate) fn note_wake(&mut self) {
        match self {
            Self::NotBegun => {}
            Self::UnderWay(walk) => walk.began = WalkBegan::BeforeTheLastWake,
        }
    }

    /// Ends a pass of the walk, and says when the relay passes again. At its
    /// last command the walk is over, and the next pass begins a new one.
    pub(super) fn end_pass(&mut self, end: WalkPassEnd) -> NextRelayPass {
        match end {
            WalkPassEnd::AtItsBound => NextRelayPass::AtOnce,
            WalkPassEnd::Cut => NextRelayPass::AtTheNextWake,
            WalkPassEnd::AtTheLastCommand => match std::mem::take(self) {
                Self::NotBegun => NextRelayPass::AtTheNextWake,
                Self::UnderWay(walk) => walk.next_walk(),
            },
        }
    }
}

impl WalkUnderWay {
    /// When the relay begins a new walk after this one. At once when the walk
    /// can have missed a command whose wake is over, or when it applied a
    /// command while a signal has no run: the applied command can be the start
    /// of that run. Every other walk waits for the next wake, so commands that
    /// stay queued at each walk never keep a relay busy. Pure.
    fn next_walk(self) -> NextRelayPass {
        match (self.began, self.applied, self.signals_without_run) {
            (WalkBegan::BeforeTheLastWake, _, _) => NextRelayPass::AtOnce,
            (WalkBegan::SinceTheLastWake, 0, _) | (WalkBegan::SinceTheLastWake, _, 0) => {
                NextRelayPass::AtTheNextWake
            }
            (WalkBegan::SinceTheLastWake, _, _) => NextRelayPass::AtOnce,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(second: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(second, 0).expect("a time")
    }

    fn key(second: i64, command: u128) -> QueueKey {
        QueueKey {
            queued_at: at(second),
            command_id: Uuid::from_u128(command),
        }
    }

    /// The read of the command `key` in a walk that began at second 100.
    fn read(key: QueueKey) -> PassCursor {
        PassCursor {
            began_at: at(100),
            last_read: key,
        }
    }

    /// A walk that tried the command 1 of the transaction of second 1.
    fn walk_after(tried: TriedCommand) -> RelayWalk {
        let mut walk = RelayWalk::default();
        walk.go_behind(read(key(1, 1)), tried);
        walk
    }

    #[test]
    fn a_command_that_stays_queued_holds_back_the_later_calls_of_its_transaction_and_no_other() {
        for tried in [TriedCommand::StaysQueued, TriedCommand::WaitsForItsRun] {
            let walk = walk_after(tried);
            assert!(walk.passes_over(key(1, 2)), "{tried:?}");
            assert!(walk.passes_over(key(1, u128::MAX)), "{tried:?}");
            assert!(!walk.passes_over(key(2, 0)), "{tried:?}");
        }
        let walk = walk_after(TriedCommand::Applied);
        assert!(!walk.passes_over(key(1, 2)), "the next call of its order");
    }

    #[test]
    fn the_next_pass_goes_on_behind_the_last_tried_command_in_the_time_of_the_walk() {
        assert_eq!(RelayWalk::default().position(), PassPosition::Start);
        let mut walk = walk_after(TriedCommand::Applied);
        assert_eq!(
            walk.end_pass(WalkPassEnd::AtItsBound),
            NextRelayPass::AtOnce
        );
        assert_eq!(walk.position(), PassPosition::After(read(key(1, 1))));

        walk.go_behind(read(key(2, 5)), TriedCommand::StaysQueued);
        let behind = PassPosition::After(read(key(2, u128::MAX)));
        assert_eq!(
            walk.end_pass(WalkPassEnd::Cut),
            NextRelayPass::AtTheNextWake
        );
        assert_eq!(walk.position(), behind, "a cut pass is not tried again");
    }

    #[test]
    fn a_walk_that_ends_begins_again_at_the_oldest_command_at_the_next_wake() {
        for tried in [
            TriedCommand::Applied,
            TriedCommand::StaysQueued,
            TriedCommand::WaitsForItsRun,
        ] {
            let mut walk = walk_after(tried);
            let next = walk.end_pass(WalkPassEnd::AtTheLastCommand);
            assert_eq!(next, NextRelayPass::AtTheNextWake, "{tried:?}");
            assert_eq!(walk, RelayWalk::NotBegun, "{tried:?}");
        }
        let mut idle = RelayWalk::default();
        idle.note_wake();
        assert_eq!(
            idle.end_pass(WalkPassEnd::AtTheLastCommand),
            NextRelayPass::AtTheNextWake,
            "a queue with no command"
        );
    }

    #[test]
    fn a_walk_that_applied_a_command_while_a_signal_has_no_run_is_followed_by_another_at_once() {
        let (first, second) = (TriedCommand::WaitsForItsRun, TriedCommand::Applied);
        for order in [[first, second], [second, first]] {
            let mut walk = RelayWalk::default();
            for (command, tried) in (1_i64..).zip(order) {
                walk.go_behind(read(key(command, 1)), tried);
                let _between = walk.end_pass(WalkPassEnd::AtItsBound);
            }
            assert_eq!(
                walk.end_pass(WalkPassEnd::AtTheLastCommand),
                NextRelayPass::AtOnce,
                "{order:?}"
            );
        }
    }

    #[test]
    fn a_walk_that_goes_on_after_a_wake_is_followed_by_another_at_once() {
        let mut walk = walk_after(TriedCommand::StaysQueued);
        assert_eq!(
            walk.end_pass(WalkPassEnd::Cut),
            NextRelayPass::AtTheNextWake
        );
        walk.note_wake();
        assert_eq!(
            walk.end_pass(WalkPassEnd::AtTheLastCommand),
            NextRelayPass::AtOnce,
            "the command of the wake can be behind the end of the walk"
        );
        assert_eq!(
            walk.end_pass(WalkPassEnd::AtTheLastCommand),
            NextRelayPass::AtTheNextWake,
            "the new walk is not older than the wake"
        );
    }
}
