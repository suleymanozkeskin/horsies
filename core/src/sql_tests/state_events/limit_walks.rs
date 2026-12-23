//! The walk over every pair of a run at its run limit, and which combinations of
//! its table never happen.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::limit_machine::LimitMachine;
use super::limit_table::{
    limit_events, limit_starts, limit_table, Deadline, Holder, LimitState, LimitedRun,
    ParentCancel, Place,
};
use super::standing::{Ending, EndsAs, PausedBy, RunningSteps, Standing};
use super::walk::{reached, walk, Share};

const PLACES: [Place; 5] = [
    Place::StartsLater,
    Place::Arrives,
    Place::InLine,
    Place::Due,
    Place::Claimed,
];

fn every_limited_run() -> Vec<LimitedRun> {
    let mut standings = vec![Standing::Active, Standing::Paused(PausedBy::Itself)];
    for to in [EndsAs::Failed, EndsAs::Cancelled] {
        for running_steps in [RunningSteps::Finish, RunningSteps::Stop] {
            standings.push(Standing::Ending(Ending { to, running_steps }));
        }
    }
    let mut all = Vec::new();
    for standing in standings {
        for place in PLACES {
            for holder in [Holder::HasThePlace, Holder::HasEnded] {
                for deadline in [Deadline::NotSet, Deadline::Ahead, Deadline::Passed] {
                    for parent_cancel in [ParentCancel::Nothing, ParentCancel::Waits] {
                        all.push(LimitedRun {
                            standing,
                            place,
                            holder,
                            deadline,
                            parent_cancel,
                        });
                    }
                }
            }
        }
    }
    all
}

/// Why no run is ever in this combination. `None`: a run can be in it.
fn why_never(run: LimitedRun) -> Option<&'static str> {
    let ending = match run.standing {
        Standing::Ending(ending) | Standing::QuarantinedWhileEnding(ending) => Some(ending),
        Standing::Active
        | Standing::Paused(_)
        | Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_) => None,
    };
    let goes_to_its_end = ending.is_some() || run.parent_cancel == ParentCancel::Waits;
    let is_at_its_limit = matches!(
        run.place,
        Place::StartsLater | Place::Arrives | Place::InLine
    );
    if goes_to_its_end && is_at_its_limit {
        return Some("a run that ends needs no place");
    }
    if ending.is_some() && run.deadline != Deadline::NotSet {
        return Some("an ending has no deadline");
    }
    if run.parent_cancel == ParentCancel::Waits
        && ending.is_some_and(|ending| ending.running_steps == RunningSteps::Stop)
    {
        return Some("this ending does what the cancel asks");
    }
    match (run.place, run.holder, run.deadline) {
        (Place::InLine, Holder::HasEnded, _) => Some("a free place goes to the line"),
        (Place::Due | Place::Claimed, Holder::HasThePlace, _) if !goes_to_its_end => {
            Some("a run goes on only with the place")
        }
        (Place::StartsLater, _, Deadline::Passed) => Some("the deadline comes after the start"),
        (Place::Arrives, _, Deadline::Ahead) => {
            Some("the hour that brings the start passes the deadline")
        }
        (_, _, _) => None,
    }
}

/// The table reaches a combination exactly when no reason stands against it.
#[test]
fn every_state_at_the_limit_is_reached_or_says_why_it_never_happens() {
    let next = |state, event| limit_table(state, event).next;
    let found = reached(&limit_starts(), &limit_events(), next);
    println!("{} states, {} events", found.len(), limit_events().len());
    let mut wrong = Vec::new();
    for run in every_limited_run() {
        match (found.contains_key(&LimitState::Open(run)), why_never(run)) {
            (true, None) | (false, Some(_)) => {}
            (true, Some(reason)) => wrong.push(format!("reached, although {reason}: {run:?}")),
            (false, None) => wrong.push(format!("never reached, with no reason: {run:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
}

async fn walk_share(share: Share) {
    let machine = LimitMachine::new().await;
    let report = walk(&machine, share).await;
    println!("run limit, {share:?}: {}", report.counts());
    machine.teardown().await;
    report.expect_no_finding();
}

#[tokio::test]
async fn every_pair_of_a_run_at_its_run_limit_is_as_its_table_says_first_half() {
    walk_share(Share { index: 0, of: 2 }).await;
}

#[tokio::test]
async fn every_pair_of_a_run_at_its_run_limit_is_as_its_table_says_second_half() {
    walk_share(Share { index: 1, of: 2 }).await;
}
