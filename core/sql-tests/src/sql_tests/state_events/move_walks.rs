//! The walk over every pair of a run that moves to another version, and which
//! combinations of its table never happen.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::limit_table::Deadline;
use super::move_machine::MoveMachine;
use super::move_table::{
    move_starts, move_table, Move, MoveEntry, MoveState, MovingRun, Record, MOVE_EVENTS,
};
use super::standing::{Ending, EndsAs, PausedBy, RunningSteps, Standing};
use super::walk::{reached, walk, Share};

/// The walk is divided over this many databases, which run at the same time.
const SHARES: usize = 4;

/// The endings of the walk: its cancel, and its deadline.
const fn ending_to(to: EndsAs) -> Ending {
    Ending {
        to,
        running_steps: RunningSteps::Stop,
    }
}

const STANDINGS: [Standing; 8] = [
    Standing::Active,
    Standing::Paused(PausedBy::Itself),
    Standing::Quarantined,
    Standing::QuarantinedWhilePaused(PausedBy::Itself),
    Standing::Ending(ending_to(EndsAs::Cancelled)),
    Standing::Ending(ending_to(EndsAs::Expired)),
    Standing::QuarantinedWhileEnding(ending_to(EndsAs::Cancelled)),
    Standing::QuarantinedWhileEnding(ending_to(EndsAs::Expired)),
];

const ENTRIES: [MoveEntry; 8] = [
    MoveEntry::Absent,
    MoveEntry::Due,
    MoveEntry::Later,
    MoveEntry::ClaimedForItsVersion,
    MoveEntry::ClaimedForAnotherVersion,
    MoveEntry::RunsItsCode,
    MoveEntry::ReplaysTheOtherCode,
    MoveEntry::BegunBeforeTheEnding,
];

fn every_moving_run() -> Vec<MovingRun> {
    let mut all = Vec::new();
    for standing in STANDINGS {
        for entry in ENTRIES {
            for to_other in [Move::NotAsked, Move::Pending] {
                for record in [Record::Empty, Record::OpenWait, Record::Answered] {
                    for deadline in [Deadline::NotSet, Deadline::Ahead, Deadline::Passed] {
                        all.push(MovingRun {
                            standing,
                            entry,
                            to_other,
                            record,
                            deadline,
                        });
                    }
                }
            }
        }
    }
    all
}

/// Why no run is ever in this combination. `None`: a run can be in it.
fn why_never(run: MovingRun) -> Option<&'static str> {
    match run.standing {
        Standing::Ending(_) | Standing::QuarantinedWhileEnding(_)
            if run.to_other == Move::Pending =>
        {
            Some("an ending clears the move")
        }
        Standing::Ending(_) | Standing::QuarantinedWhileEnding(_)
            if run.deadline != Deadline::NotSet =>
        {
            Some("an ending has no deadline")
        }
        Standing::Ending(ending) => why_never_ending(ending, run.entry),
        Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_)
        | Standing::QuarantinedWhileEnding(_) => why_never_quarantined(run),
        Standing::Active | Standing::Paused(_) => why_never_open(run),
    }
}

const fn why_never_ending(ending: Ending, entry: MoveEntry) -> Option<&'static str> {
    match (entry, ending.to) {
        (MoveEntry::Absent | MoveEntry::Later, _) => Some("nothing holds this ending up"),
        (MoveEntry::ClaimedForAnotherVersion, EndsAs::Expired) => {
            Some("a deadline ends the run at a begin, where no claim waits")
        }
        (MoveEntry::BegunBeforeTheEnding, EndsAs::Expired) => {
            Some("a deadline ends the run at a begin, so the wake-up began in the ending")
        }
        (
            MoveEntry::ClaimedForAnotherVersion | MoveEntry::BegunBeforeTheEnding,
            EndsAs::Completed | EndsAs::Cancelled | EndsAs::Failed,
        )
        | (
            MoveEntry::Due
            | MoveEntry::ClaimedForItsVersion
            | MoveEntry::RunsItsCode
            | MoveEntry::ReplaysTheOtherCode,
            _,
        ) => None,
    }
}

/// A quarantined run waits for nothing but its deadline.
const fn why_never_quarantined(run: MovingRun) -> Option<&'static str> {
    match (run.entry, run.deadline) {
        (MoveEntry::Absent, Deadline::NotSet)
        | (MoveEntry::Later, Deadline::Ahead)
        | (
            MoveEntry::Due | MoveEntry::ClaimedForItsVersion | MoveEntry::ClaimedForAnotherVersion,
            Deadline::Passed,
        ) => None,
        (
            MoveEntry::RunsItsCode
            | MoveEntry::ReplaysTheOtherCode
            | MoveEntry::BegunBeforeTheEnding,
            _,
        ) => Some("a quarantine takes the wake-up away"),
        (MoveEntry::Absent, Deadline::Ahead | Deadline::Passed)
        | (MoveEntry::Later, Deadline::NotSet | Deadline::Passed)
        | (
            MoveEntry::Due | MoveEntry::ClaimedForItsVersion | MoveEntry::ClaimedForAnotherVersion,
            Deadline::NotSet | Deadline::Ahead,
        ) => Some("a quarantined run has the entry of its deadline"),
    }
}

const fn why_never_open(run: MovingRun) -> Option<&'static str> {
    match run.entry {
        MoveEntry::Due
        | MoveEntry::ClaimedForItsVersion
        | MoveEntry::ClaimedForAnotherVersion
        | MoveEntry::RunsItsCode
        | MoveEntry::ReplaysTheOtherCode => return None,
        MoveEntry::BegunBeforeTheEnding => return Some("the run did not enter its ending"),
        MoveEntry::Absent | MoveEntry::Later => {}
    }
    match (run.entry, run.deadline, run.record) {
        (MoveEntry::Absent, Deadline::Ahead | Deadline::Passed, _)
        | (MoveEntry::Absent, Deadline::NotSet, Record::OpenWait) => {
            return Some("a time limit has an entry")
        }
        (MoveEntry::Later, Deadline::Passed, _)
        | (MoveEntry::Later, Deadline::NotSet, Record::Empty | Record::Answered) => {
            return Some("no time limit is ahead")
        }
        (_, _, _) => {}
    }
    match (run.standing, run.record, run.to_other) {
        (Standing::Active, Record::Empty | Record::Answered, _) => {
            Some("an active run that waits for nothing goes on")
        }
        (Standing::Active, Record::OpenWait, Move::Pending) => Some("a move wakes an active run"),
        (_, _, _) => None,
    }
}

/// The table reaches a combination exactly when no reason stands against it.
#[test]
fn every_state_of_a_run_that_moves_is_reached_or_says_why_it_never_happens() {
    let next = |state, event| move_table(state, event).next;
    let found = reached(&move_starts(), &MOVE_EVENTS, next);
    println!("{} states, {} events", found.len(), MOVE_EVENTS.len());
    let mut wrong = Vec::new();
    for run in every_moving_run() {
        match (found.contains_key(&MoveState::Open(run)), why_never(run)) {
            (true, None) | (false, Some(_)) => {}
            (true, Some(reason)) => wrong.push(format!("reached, although {reason}: {run:?}")),
            (false, None) => wrong.push(format!("never reached, with no reason: {run:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
}

async fn walk_share(index: usize) {
    let share = Share { index, of: SHARES };
    let machine = MoveMachine::new().await;
    let report = walk(&machine, share).await;
    println!("version move, {share:?}: {}", report.counts());
    machine.teardown().await;
    report.expect_no_finding();
}

#[tokio::test]
async fn every_pair_of_a_run_that_moves_to_another_version_is_as_its_table_says_share_1() {
    walk_share(0).await;
}

#[tokio::test]
async fn every_pair_of_a_run_that_moves_to_another_version_is_as_its_table_says_share_2() {
    walk_share(1).await;
}

#[tokio::test]
async fn every_pair_of_a_run_that_moves_to_another_version_is_as_its_table_says_share_3() {
    walk_share(2).await;
}

#[tokio::test]
async fn every_pair_of_a_run_that_moves_to_another_version_is_as_its_table_says_share_4() {
    walk_share(3).await;
}
