//! The walk over every pair of a parent run and its child run, and what holds in each
//! state of its table.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::family_machine::{FamilyMachine, ParentStartedItsChild};
use super::family_table::{
    family_table, Family, Parent, ParentWakeUp, FAMILY_EVENTS, FAMILY_START,
};
use super::run_table::{RunState, Told};
use super::standing::Standing;
use super::walk::{reached, walk, Share};

/// The walk is divided over this many databases, which run at the same time.
const SHARES: usize = 4;

fn every_family() -> Vec<Family> {
    let next = |family, event| family_table(family, event).next;
    let found = reached(
        &[(ParentStartedItsChild, FAMILY_START)],
        &FAMILY_EVENTS,
        next,
    );
    println!("{} states, {} events", found.len(), FAMILY_EVENTS.len());
    found.into_keys().collect()
}

/// Whether the child ends without a command of its own: it is told of the cancel, or it
/// is in its ending.
const fn goes_to_its_end(child: RunState) -> bool {
    match child {
        RunState::Ended(_) => true,
        RunState::Open(child) => match child.standing {
            Standing::Ending(_) | Standing::QuarantinedWhileEnding(_) => true,
            Standing::Active
            | Standing::Paused(_)
            | Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_) => match child.told {
                Told::Cancel => true,
                Told::Nothing | Told::Pause | Told::Resume => false,
            },
        },
    }
}

/// D16p, R32p: no parent ends before its child, and an ending that sleeps waits for a
/// child that goes to its end.
#[test]
fn a_parent_ends_after_its_child_and_an_ending_waits_only_for_a_cancelled_child() {
    let mut wrong = Vec::new();
    for family in every_family() {
        match (family.parent, family.child) {
            (Parent::Ended(_), RunState::Open(_)) => {
                wrong.push(format!("the parent ended first: {family:?}"));
            }
            (Parent::Ended(_), RunState::Ended(_)) => {}
            (Parent::Open(parent), child) => {
                let ends = match parent.standing {
                    Standing::Ending(_) => true,
                    Standing::Active
                    | Standing::Paused(_)
                    | Standing::Quarantined
                    | Standing::QuarantinedWhilePaused(_)
                    | Standing::QuarantinedWhileEnding(_) => false,
                };
                let sleeps = parent.wake_up == ParentWakeUp::NotArmed;
                if ends && sleeps && !goes_to_its_end(child) {
                    wrong.push(format!("the ending waits for ever: {family:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
}

async fn walk_share(index: usize) {
    let share = Share { index, of: SHARES };
    let machine = FamilyMachine::new().await;
    let report = walk(&machine, share).await;
    println!("parent and child, {share:?}: {}", report.counts());
    machine.teardown().await;
    report.expect_no_finding();
}

#[tokio::test]
async fn every_pair_of_a_parent_and_its_child_is_as_its_table_says_share_1() {
    walk_share(0).await;
}

#[tokio::test]
async fn every_pair_of_a_parent_and_its_child_is_as_its_table_says_share_2() {
    walk_share(1).await;
}

#[tokio::test]
async fn every_pair_of_a_parent_and_its_child_is_as_its_table_says_share_3() {
    walk_share(2).await;
}

#[tokio::test]
async fn every_pair_of_a_parent_and_its_child_is_as_its_table_says_share_4() {
    walk_share(3).await;
}
