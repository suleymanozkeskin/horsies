//! The walk over the orders of a pair: a depth-first search over the choices
//! of the explorer. The walk keeps no database state: each order starts on a
//! fresh copy of the pair's database, replays the moves of its prefix, then
//! chooses by the default rule ([`default_move`]).
//!
//! Bounds:
//! - A release of a session other than the one released last, while that one
//!   waits at its next gate, is a preemption. An order has at most
//!   [`WalkBounds::preemptions`] of them. A switch after the last released
//!   session waits for a lock or ended is free.
//! - A freeze keeps a session at its gate, inside its open transaction, for
//!   the rest of the order. An order has at most one freeze when
//!   [`FreezeMoves::AtMostOnePerOrder`] is set, and none otherwise.
//! - Each release that the preemption bound leaves out is counted
//!   ([`Walk::moves_cut`]): a walk that cut none ran every order of the pair
//!   (with at most the allowed freezes).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_db::db::step_gate::SessionIndex;

/// What the explorer does at a choice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Move {
    /// Sends the statement that the session waits to send.
    Release(SessionIndex),
    /// Keeps the session at its gate, inside its open transaction, for the
    /// rest of the order.
    Freeze(SessionIndex),
}

impl Move {
    pub(super) const fn session(self) -> SessionIndex {
        match self {
            Self::Release(session) | Self::Freeze(session) => session,
        }
    }
}

/// The session that the order released last, as a choice sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Previous {
    /// No session was released yet in this order.
    NoRelease,
    /// The session released last waits at its next gate: releasing another
    /// one preempts it.
    Waiting(SessionIndex),
    /// The session released last waits for a lock, ended, or is frozen: any
    /// release is free.
    NotWaiting,
}

/// One session at its gate at a choice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct AtGate {
    pub(super) session: SessionIndex,
    /// The static name of the statement that it waits to send.
    pub(super) statement: &'static str,
    /// Its connection has an open transaction: only then is a freeze a move.
    pub(super) in_transaction: bool,
}

/// One choice of an order: the sessions at their gates, in session order,
/// and the move that the order made.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Choice {
    pub(super) at_gates: Vec<AtGate>,
    pub(super) previous: Previous,
    pub(super) chosen: Move,
}

/// Whether the walk may freeze a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FreezeMoves {
    Off,
    AtMostOnePerOrder,
}

/// The bounds of one walk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct WalkBounds {
    pub(super) preemptions: u32,
    pub(super) freezes: FreezeMoves,
}

/// The move of the default rule: the session released last when it waits at
/// its gate (no preemption), else the first session at its gate. `None` when
/// no session waits at its gate. Pure.
pub(super) fn default_move(at_gates: &[AtGate], previous: Previous) -> Option<Move> {
    let continues = match previous {
        Previous::Waiting(session) => at_gates
            .iter()
            .find(|gate| gate.session == session)
            .map(|gate| gate.session),
        Previous::NoRelease | Previous::NotWaiting => None,
    };
    continues
        .or_else(|| at_gates.first().map(|gate| gate.session))
        .map(Move::Release)
}

/// Whether `chosen` preempts the session released last. Pure.
pub(super) fn is_preemption(previous: Previous, chosen: Move) -> bool {
    match (previous, chosen) {
        (Previous::Waiting(last), Move::Release(session)) => last != session,
        (Previous::Waiting(_) | Previous::NoRelease | Previous::NotWaiting, Move::Freeze(_))
        | (Previous::NoRelease | Previous::NotWaiting, Move::Release(_)) => false,
    }
}

/// The moves of an order before its choice `index`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Spent {
    preemptions: u32,
    freezes: u32,
}

impl Spent {
    const NONE: Spent = Spent {
        preemptions: 0,
        freezes: 0,
    };

    /// The moves spent after `chosen` at a choice with `previous`. Pure.
    fn after(self, previous: Previous, chosen: Move) -> Spent {
        Spent {
            preemptions: self.preemptions + u32::from(is_preemption(previous, chosen)),
            freezes: self.freezes + u32::from(matches!(chosen, Move::Freeze(_))),
        }
    }
}

/// One choice of the last order with the moves not walked from it yet.
#[derive(Debug)]
struct Frame {
    choice: Choice,
    spent_before: Spent,
    untried: Vec<Move>,
}

/// Why an order did not replay its prefix.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ReplayDiverged {
    /// The index of the first choice that differs.
    pub(super) at_choice: usize,
    pub(super) expected: Choice,
    /// The choice that the order saw there, or none when it had fewer.
    pub(super) found: Option<Choice>,
}

/// The next order of a walk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum NextOrder {
    /// The choices that the order replays, with the moves to make there;
    /// after them the order chooses by the default rule.
    Replay(Vec<Choice>),
    /// Every order within the bounds ran.
    Done,
}

/// The state of a depth-first walk over the orders of one pair.
#[derive(Debug)]
pub(super) struct Walk {
    bounds: WalkBounds,
    stack: Vec<Frame>,
    started: bool,
    moves_cut: u64,
}

impl Walk {
    pub(super) fn new(bounds: WalkBounds) -> Self {
        Self {
            bounds,
            stack: Vec::new(),
            started: false,
            moves_cut: 0,
        }
    }

    /// The releases that the preemption bound left out so far.
    pub(super) const fn moves_cut(&self) -> u64 {
        self.moves_cut
    }

    /// The next order: the first order replays nothing; each later one takes
    /// the deepest choice with a move not walked yet.
    pub(super) fn next_order(&mut self) -> NextOrder {
        if !self.started {
            self.started = true;
            return NextOrder::Replay(Vec::new());
        }
        while let Some(frame) = self.stack.last_mut() {
            if let Some(next) = frame.untried.pop() {
                frame.choice.chosen = next;
                return NextOrder::Replay(self.stack.iter().map(|f| f.choice.clone()).collect());
            }
            let _done = self.stack.pop();
        }
        NextOrder::Done
    }

    /// Records the choices of the order that ran. The first ones must be
    /// the replayed choices; each later one becomes a frame with the moves
    /// that the bounds allow.
    ///
    /// Errors: [`ReplayDiverged`] when the order did not see the replayed
    /// choices; the walk then has no consistent tree and must stop.
    pub(super) fn record(&mut self, choices: &[Choice]) -> Result<(), ReplayDiverged> {
        for (index, frame) in self.stack.iter().enumerate() {
            match choices.get(index) {
                Some(found) if *found == frame.choice => {}
                found => {
                    return Err(ReplayDiverged {
                        at_choice: index,
                        expected: frame.choice.clone(),
                        found: found.cloned(),
                    })
                }
            }
        }
        let mut spent = self.spent_after_stack();
        for choice in choices.iter().skip(self.stack.len()) {
            let untried = self.alternatives(choice, spent);
            let spent_before = spent;
            spent = spent.after(choice.previous, choice.chosen);
            self.stack.push(Frame {
                choice: choice.clone(),
                spent_before,
                untried,
            });
        }
        Ok(())
    }

    /// The moves spent by the choices of the stack.
    fn spent_after_stack(&self) -> Spent {
        self.stack.last().map_or(Spent::NONE, |frame| {
            frame
                .spent_before
                .after(frame.choice.previous, frame.choice.chosen)
        })
    }

    /// The moves of `choice` other than the one made, within the bounds;
    /// each move left out by a bound is counted.
    fn alternatives(&mut self, choice: &Choice, spent: Spent) -> Vec<Move> {
        let mut moves = Vec::new();
        for gate in &choice.at_gates {
            let release = Move::Release(gate.session);
            let freeze = Move::Freeze(gate.session);
            if release != choice.chosen {
                self.keep_if_within(&mut moves, release, choice.previous, spent);
            }
            if gate.in_transaction && freeze != choice.chosen {
                self.keep_if_within(&mut moves, freeze, choice.previous, spent);
            }
        }
        // Popped from the end: the walk takes the moves in session order.
        moves.reverse();
        moves
    }

    fn keep_if_within(
        &mut self,
        moves: &mut Vec<Move>,
        next: Move,
        previous: Previous,
        spent: Spent,
    ) {
        let after = spent.after(previous, next);
        let freezes_allowed = match self.bounds.freezes {
            FreezeMoves::Off => 0,
            FreezeMoves::AtMostOnePerOrder => 1,
        };
        match next {
            // The freeze bound defines the space of the walk: a freeze past
            // it is not a cut order.
            Move::Freeze(_) if after.freezes <= freezes_allowed => moves.push(next),
            Move::Freeze(_) => {}
            Move::Release(_) if after.preemptions <= self.bounds.preemptions => moves.push(next),
            Move::Release(_) => self.moves_cut += 1,
        }
    }
}

#[cfg(test)]
mod tests;
