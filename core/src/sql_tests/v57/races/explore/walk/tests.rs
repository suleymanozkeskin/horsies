//! The walk over a model of sessions with no database: each session is a list
//! of statements, none waits for a lock, and a frozen session never runs again.

use super::*;

/// One statement of a modelled session.
#[derive(Clone, Copy)]
struct Step {
    statement: &'static str,
    in_transaction: bool,
}

const fn step(statement: &'static str) -> Step {
    Step {
        statement,
        in_transaction: false,
    }
}

const fn in_tx(statement: &'static str) -> Step {
    Step {
        statement,
        in_transaction: true,
    }
}

/// Runs one order of `sessions`: the replayed choices, then the default rule.
fn run_model(sessions: &[Vec<Step>], replay: &[Choice]) -> Vec<Choice> {
    let mut next_step = vec![0_usize; sessions.len()];
    let mut frozen = vec![false; sessions.len()];
    let mut last: Option<SessionIndex> = None;
    let mut choices = Vec::new();
    loop {
        let at_gates: Vec<AtGate> = (0..sessions.len())
            .filter(|&index| !frozen[index] && next_step[index] < sessions[index].len())
            .map(|index| AtGate {
                session: SessionIndex(index),
                statement: sessions[index][next_step[index]].statement,
                in_transaction: sessions[index][next_step[index]].in_transaction,
            })
            .collect();
        let previous = match last {
            None => Previous::NoRelease,
            Some(session) if at_gates.iter().any(|gate| gate.session == session) => {
                Previous::Waiting(session)
            }
            Some(_) => Previous::NotWaiting,
        };
        let chosen = match replay.get(choices.len()) {
            Some(replayed) => replayed.chosen,
            None => match default_move(&at_gates, previous) {
                Some(chosen) => chosen,
                None => return choices,
            },
        };
        match chosen {
            Move::Release(SessionIndex(index)) => {
                next_step[index] += 1;
                last = Some(SessionIndex(index));
            }
            Move::Freeze(SessionIndex(index)) => frozen[index] = true,
        }
        choices.push(Choice {
            at_gates,
            previous,
            chosen,
        });
    }
}

/// Walks every order of `sessions` within `bounds`; returns the orders, each
/// as its moves, and the cut releases.
fn walk_model(sessions: &[Vec<Step>], bounds: WalkBounds) -> (Vec<Vec<Move>>, u64) {
    let mut walk = Walk::new(bounds);
    let mut orders = Vec::new();
    while let NextOrder::Replay(replay) = walk.next_order() {
        let choices = run_model(sessions, &replay);
        walk.record(&choices).expect("the model replays its prefix");
        orders.push(choices.iter().map(|choice| choice.chosen).collect());
    }
    (orders, walk.moves_cut())
}

fn two_by_two() -> Vec<Vec<Step>> {
    vec![vec![step("a1"), step("a2")], vec![step("b1"), step("b2")]]
}

const fn releases_only(preemptions: u32) -> WalkBounds {
    WalkBounds {
        preemptions,
        freezes: FreezeMoves::Off,
    }
}

/// Two sessions of two steps have six orders; no preemption keeps the two
/// that run each session to its end, one preemption adds the two that cut
/// one session once, two preemptions reach all six.
#[test]
fn the_preemption_bound_keeps_the_orders_with_at_most_that_many_preemptions() {
    let (orders, cut) = walk_model(&two_by_two(), releases_only(0));
    assert_eq!((orders.len(), cut > 0), (2, true));
    let (orders, cut) = walk_model(&two_by_two(), releases_only(1));
    assert_eq!((orders.len(), cut > 0), (4, true));
    let (orders, cut) = walk_model(&two_by_two(), releases_only(2));
    assert_eq!((orders.len(), cut), (6, 0));
    let mut distinct = orders.clone();
    distinct.sort_by_key(|moves| format!("{moves:?}"));
    distinct.dedup();
    assert_eq!(distinct.len(), 6, "each order runs once");
}

/// Three sessions of two steps each have 90 orders (6! / 2! / 2! / 2!).
#[test]
fn a_walk_with_a_bound_above_every_preemption_runs_all_orders_of_three_sessions() {
    let sessions = vec![
        vec![step("a1"), step("a2")],
        vec![step("b1"), step("b2")],
        vec![step("c1"), step("c2")],
    ];
    let (orders, cut) = walk_model(&sessions, releases_only(5));
    assert_eq!((orders.len(), cut), (90, 0));
}

/// A freeze is offered only inside a transaction, once per order; the
/// frozen session sends nothing after it.
#[test]
fn a_freeze_is_a_move_only_inside_a_transaction_and_at_most_once_per_order() {
    let sessions = vec![
        vec![step("begin"), in_tx("update"), in_tx("commit")],
        vec![step("read")],
    ];
    let bounds = WalkBounds {
        preemptions: 0,
        freezes: FreezeMoves::AtMostOnePerOrder,
    };
    let (orders, _cut) = walk_model(&sessions, bounds);
    let freezes: Vec<&Vec<Move>> = orders
        .iter()
        .filter(|moves| moves.iter().any(|chosen| matches!(chosen, Move::Freeze(_))))
        .collect();
    assert_eq!(
        freezes.len(),
        4,
        "freeze before update or commit, read first or last: {orders:?}"
    );
    for moves in &freezes {
        let frozen = moves
            .iter()
            .filter(|chosen| matches!(chosen, Move::Freeze(_)))
            .count();
        assert_eq!(frozen, 1);
        let after_freeze = moves
            .iter()
            .skip_while(|chosen| !matches!(chosen, Move::Freeze(_)))
            .skip(1);
        assert!(
            after_freeze
                .clone()
                .all(|chosen| *chosen == Move::Release(SessionIndex(1))),
            "only the other session moves after the freeze: {moves:?}"
        );
    }
}

/// An order that does not see the replayed choices stops the walk with the
/// first choice that differs.
#[test]
fn an_order_that_sees_other_statements_than_its_prefix_diverges() {
    let mut walk = Walk::new(releases_only(1));
    let NextOrder::Replay(first) = walk.next_order() else {
        panic!("the first order replays nothing");
    };
    assert!(first.is_empty());
    let choices = run_model(&two_by_two(), &first);
    walk.record(&choices).expect("the first order");
    let NextOrder::Replay(second) = walk.next_order() else {
        panic!("a second order exists");
    };
    let other = vec![
        vec![step("a1"), step("a2-changed")],
        vec![step("b1"), step("b2")],
    ];
    let seen = run_model(&other, &second);
    let diverged = walk.record(&seen).expect_err("the statements differ");
    assert_eq!(diverged.found.as_ref().map(|c| c.at_gates.len()), Some(2));
    assert!(diverged.at_choice < second.len());
}
