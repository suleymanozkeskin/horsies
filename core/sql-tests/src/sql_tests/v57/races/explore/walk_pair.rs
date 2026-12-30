//! The walk of one pair: each session alone first (its steps), then the
//! orders of the walk, each on a fresh copy of the template, each ended by
//! the pair's checks.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio::time::Instant;

use super::database::{IdleTransactionTimeout, WalkTemplate};
use super::order::{run_order, OrderBounds, OrderRun, OrderStop, SessionEnd, Sessions};
use super::report::{choice_text, finding_kind, Coverage, FindingKind, PairReport};
use super::walk::{Choice, Move, NextOrder, Walk, WalkBounds};
use super::{Pair, Release};
use perennial_core_db::db::step_gate::SessionIndex;

/// The order number of a run of one session alone in a report.
const ALONE_RUN: u64 = 0;

/// Where a walk ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WalkEnd {
    /// After every order within the bounds.
    AllOrders,
    /// After the first order with a finding: a walk that shows that a known
    /// defect is found.
    FirstFinding,
}

/// How one pair is walked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct WalkPlan {
    pub(super) bounds: WalkBounds,
    pub(super) timeout: IdleTransactionTimeout,
    pub(super) order_bounds: OrderBounds,
    /// The most orders of the walk; the walk stops there and says so.
    pub(super) order_limit: u64,
    pub(super) end: WalkEnd,
}

/// Whether the walk goes on after an order.
enum AfterOrder {
    Next,
    StopDiverged,
}

/// Walks `pair` from `template` within `plan`; `name` names the pair in the
/// report.
pub(super) async fn walk_pair<P: Pair>(
    name: &'static str,
    pair: &P,
    template: &WalkTemplate,
    plan: WalkPlan,
) -> PairReport {
    let started = Instant::now();
    let mut report = PairReport {
        pair: name,
        steps_alone: Vec::new(),
        orders: 0,
        coverage: Coverage::AllOrders,
        findings: Vec::new(),
        seconds: 0.0,
    };
    run_each_alone(pair, template, plan, &mut report).await;
    let mut walk = Walk::new(plan.bounds);
    report.coverage = loop {
        if report.orders >= plan.order_limit {
            break Coverage::OrderLimitReached {
                limit: plan.order_limit,
            };
        }
        let NextOrder::Replay(replay) = walk.next_order() else {
            break match walk.moves_cut() {
                0 => Coverage::AllOrders,
                releases_cut => Coverage::PreemptionBounded {
                    preemptions: plan.bounds.preemptions,
                    releases_cut,
                },
            };
        };
        report.orders += 1;
        match run_one_order(pair, template, plan, &replay, &mut walk, &mut report).await {
            AfterOrder::Next => {}
            AfterOrder::StopDiverged => break Coverage::StoppedAtDivergence,
        }
        match plan.end {
            WalkEnd::FirstFinding if !report.findings.is_empty() => {
                break Coverage::StoppedAtFirstFinding;
            }
            WalkEnd::FirstFinding | WalkEnd::AllOrders => {}
        }
    };
    report.seconds = started.elapsed().as_secs_f64();
    report
}

/// Runs each session alone on its own copy: its statements are its steps.
async fn run_each_alone<P: Pair>(
    pair: &P,
    template: &WalkTemplate,
    plan: WalkPlan,
    report: &mut PairReport,
) {
    let names = pair.session_names();
    for (index, name) in names.iter().enumerate() {
        let session = SessionIndex(index);
        let database = template.copy(plan.timeout).await;
        let run = run_order(
            pair,
            database.url(),
            database.observer(),
            Sessions::Alone(session),
            &[],
            plan.order_bounds,
        )
        .await;
        let releases = release_texts(&run, names);
        add_order_findings(&run, names, ALONE_RUN, &releases, report);
        match &run.ends[index] {
            SessionEnd::Returned(_) => {}
            other @ (SessionEnd::Panicked(_) | SessionEnd::Stopped(_) | SessionEnd::NotRun) => {
                report.add(
                    FindingKind::AloneDidNotEnd {
                        session: name,
                        end: format!("{other:?}"),
                    },
                    ALONE_RUN,
                    &releases,
                );
            }
        }
        report.steps_alone.push((name, run.steps[index].clone()));
        database.drop().await;
    }
}

/// Runs the next order of the walk on a fresh copy and records it.
async fn run_one_order<P: Pair>(
    pair: &P,
    template: &WalkTemplate,
    plan: WalkPlan,
    replay: &[Choice],
    walk: &mut Walk,
    report: &mut PairReport,
) -> AfterOrder {
    let names = pair.session_names();
    let order = report.orders;
    let database = template.copy(plan.timeout).await;
    let run = run_order(
        pair,
        database.url(),
        database.observer(),
        Sessions::All,
        replay,
        plan.order_bounds,
    )
    .await;
    let releases = release_texts(&run, names);
    let released = released_statements(&run);
    add_order_findings(&run, names, order, &releases, report);
    let after = match &run.stop {
        OrderStop::Diverged {
            at_choice,
            at_gates,
            previous,
        } => {
            let expected = &replay[*at_choice];
            let kind = FindingKind::ReplayDiverged {
                at_choice: *at_choice,
                expected: choice_text(&expected.at_gates, expected.previous, names),
                found: choice_text(at_gates, *previous, names),
            };
            report.add(kind, order, &releases);
            AfterOrder::StopDiverged
        }
        OrderStop::Settled => {
            for failure in pair.check(database.observer(), &run.ends, &released).await {
                report.add(FindingKind::CheckFailed(failure), order, &releases);
            }
            record(walk, &run, names, order, &releases, report)
        }
        OrderStop::AtFinding => record(walk, &run, names, order, &releases, report),
    };
    database.drop().await;
    after
}

fn record<O>(
    walk: &mut Walk,
    run: &OrderRun<O>,
    names: &[&'static str],
    order: u64,
    releases: &[String],
    report: &mut PairReport,
) -> AfterOrder {
    match walk.record(&run.choices) {
        Ok(()) => AfterOrder::Next,
        Err(diverged) => {
            let found = diverged.found.as_ref().map_or_else(
                || "no choice: the order ended before it".to_owned(),
                |found| choice_text(&found.at_gates, found.previous, names),
            );
            let kind = FindingKind::ReplayDiverged {
                at_choice: diverged.at_choice,
                expected: choice_text(
                    &diverged.expected.at_gates,
                    diverged.expected.previous,
                    names,
                ),
                found,
            };
            report.add(kind, order, releases);
            AfterOrder::StopDiverged
        }
    }
}

/// The order's findings and its panicked sessions, into the report.
fn add_order_findings<O>(
    run: &OrderRun<O>,
    names: &[&'static str],
    order: u64,
    releases: &[String],
    report: &mut PairReport,
) {
    for finding in &run.findings {
        report.add(finding_kind(finding, names), order, releases);
    }
    for (index, end) in run.ends.iter().enumerate() {
        match end {
            SessionEnd::Panicked(text) => report.add(
                FindingKind::SessionPanicked {
                    session: names[index],
                    text: text.clone(),
                },
                order,
                releases,
            ),
            SessionEnd::Returned(_) | SessionEnd::Stopped(_) | SessionEnd::NotRun => {}
        }
    }
}

/// The released statements of an order, in release order: a freeze is no
/// release.
fn released_statements<O>(run: &OrderRun<O>) -> Vec<Release> {
    run.choices
        .iter()
        .filter_map(|choice| match choice.chosen {
            Move::Release(session) => {
                let statement = choice
                    .at_gates
                    .iter()
                    .find(|gate| gate.session == session)
                    .map(|gate| gate.statement)
                    .expect("the chosen session waits at its gate");
                Some(Release { session, statement })
            }
            Move::Freeze(_) => None,
        })
        .collect()
}

/// The moves of an order as `session:statement`, a freeze as
/// `session:FREEZE before statement`.
fn release_texts<O>(run: &OrderRun<O>, names: &[&'static str]) -> Vec<String> {
    run.choices
        .iter()
        .map(|choice| {
            let session = choice.chosen.session();
            let statement = choice
                .at_gates
                .iter()
                .find(|gate| gate.session == session)
                .map(|gate| gate.statement)
                .expect("the chosen session waits at its gate");
            match choice.chosen {
                Move::Release(_) => format!("{}:{statement}", names[session.0]),
                Move::Freeze(_) => format!("{}:FREEZE before {statement}", names[session.0]),
            }
        })
        .collect()
}
