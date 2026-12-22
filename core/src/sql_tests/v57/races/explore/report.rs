//! The report of one walk: the steps of each session alone, the orders
//! walked, the coverage, and the findings grouped by what they found.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt::Write as _;

use super::order::{OrderFinding, Released, Waiter};
use super::walk::{AtGate, Previous};

/// How much of the order space a walk ran.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Coverage {
    /// Every order of the pair (with the allowed freezes).
    AllOrders,
    /// Every order with at most this many preemptions; the bound left out
    /// `releases_cut` releases.
    PreemptionBounded { preemptions: u32, releases_cut: u64 },
    /// The walk stopped at its order limit before it ended.
    OrderLimitReached { limit: u64 },
    /// An order did not see a replayed choice: the walk stopped there.
    StoppedAtDivergence,
    /// The walk was asked to stop at its first finding, and found one.
    StoppedAtFirstFinding,
}

/// What one finding found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum FindingKind {
    /// A wait cycle: each session with the statement that it waits in.
    WaitCycle(Vec<(&'static str, &'static str)>),
    /// No change within the blocked bound: each waiting session.
    Stuck(Vec<StuckWaiter>),
    /// A running session passed the step bound.
    StepBoundPassed {
        session: &'static str,
        after: String,
    },
    /// A session's path panicked.
    SessionPanicked { session: &'static str, text: String },
    /// A pair check failed after the order.
    CheckFailed(String),
    /// The path of a session alone did not end by itself.
    AloneDidNotEnd { session: &'static str, end: String },
    /// An order did not see the replayed choice.
    ReplayDiverged {
        at_choice: usize,
        expected: String,
        found: String,
    },
}

/// A session that waited for a lock when an order was stuck.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StuckWaiter {
    pub(super) session: &'static str,
    /// The statement that it waited in.
    pub(super) waits_in: &'static str,
    /// The sessions that held the lock or waited for it ahead of it.
    pub(super) behind_sessions: Vec<&'static str>,
    /// How many blocking processes belong to no session of the order.
    pub(super) behind_other_processes: usize,
}

/// One finding and the first order that showed it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Finding {
    pub(super) kind: FindingKind,
    /// The orders (counted from 1) that showed it.
    pub(super) orders: Vec<u64>,
    /// The statements released before it in its first order, as
    /// `session:statement`.
    pub(super) first_releases: Vec<String>,
}

/// The report of one walk.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct PairReport {
    pub(super) pair: &'static str,
    /// The statements of each session alone, by session name.
    pub(super) steps_alone: Vec<(&'static str, Vec<&'static str>)>,
    pub(super) orders: u64,
    pub(super) coverage: Coverage,
    pub(super) findings: Vec<Finding>,
    pub(super) seconds: f64,
}

impl PairReport {
    /// Adds `kind` from order `order`: a new finding, or one more order of
    /// an equal one.
    pub(super) fn add(&mut self, kind: FindingKind, order: u64, releases: &[String]) {
        match self
            .findings
            .iter_mut()
            .find(|finding| finding.kind == kind)
        {
            Some(finding) => finding.orders.push(order),
            None => self.findings.push(Finding {
                kind,
                orders: vec![order],
                first_releases: releases.to_vec(),
            }),
        }
    }

    /// The report as text.
    pub(super) fn text(&self) -> String {
        let mut out = String::new();
        let _w = writeln!(out, "== interleaving explorer: {}", self.pair);
        for (session, steps) in &self.steps_alone {
            let _w = writeln!(
                out,
                "session {session}: {} steps alone: {}",
                steps.len(),
                steps.join(" ")
            );
        }
        let _w = writeln!(
            out,
            "orders walked: {}; coverage: {:?}; {:.1} s",
            self.orders, self.coverage, self.seconds
        );
        let _w = writeln!(out, "findings: {}", self.findings.len());
        for finding in &self.findings {
            let _w = writeln!(
                out,
                "- {:?}\n  in {} orders, first order {}: {}",
                finding.kind,
                finding.orders.len(),
                finding.orders.first().copied().unwrap_or_default(),
                finding.first_releases.join(" ")
            );
        }
        out
    }
}

/// A finding of an order in the report's form, with the session names.
pub(super) fn finding_kind(finding: &OrderFinding, names: &[&'static str]) -> FindingKind {
    match finding {
        OrderFinding::WaitCycle(cycle) => FindingKind::WaitCycle(
            cycle
                .iter()
                .map(|(session, statement)| (names[session.0], *statement))
                .collect(),
        ),
        OrderFinding::Stuck(waiters) => FindingKind::Stuck(
            waiters
                .iter()
                .map(|waiter| stuck_waiter(waiter, names))
                .collect(),
        ),
        OrderFinding::StepBoundPassed { session, released } => FindingKind::StepBoundPassed {
            session: names[session.0],
            after: released_text(*released),
        },
    }
}

fn stuck_waiter(waiter: &Waiter, names: &[&'static str]) -> StuckWaiter {
    StuckWaiter {
        session: names[waiter.session.0],
        waits_in: match waiter.released {
            Released::Statement { statement, .. } => statement,
            Released::NotYet => panic!("a session waits for a lock before its first statement"),
        },
        behind_sessions: waiter
            .behind_sessions
            .iter()
            .map(|session| names[session.0])
            .collect(),
        behind_other_processes: waiter.behind_others.len(),
    }
}

fn released_text(released: Released) -> String {
    match released {
        Released::NotYet => "its start, before its first statement".to_owned(),
        Released::Statement { statement, .. } => format!("`{statement}`"),
    }
}

/// The gates and previous release of a choice, with session names.
pub(super) fn choice_text(
    at_gates: &[AtGate],
    previous: Previous,
    names: &[&'static str],
) -> String {
    let gates: Vec<String> = at_gates
        .iter()
        .map(|gate| {
            format!(
                "{}:{}{}",
                names[gate.session.0],
                gate.statement,
                if gate.in_transaction {
                    " (in transaction)"
                } else {
                    ""
                }
            )
        })
        .collect();
    let previous = match previous {
        Previous::NoRelease => "no release yet".to_owned(),
        Previous::Waiting(session) => format!("{} waits at its gate", names[session.0]),
        Previous::NotWaiting => "the last released session does not wait at a gate".to_owned(),
    };
    format!("gates [{}], {previous}", gates.join(", "))
}
