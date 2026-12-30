//! Which states of the task table a run can be in, and why the others never
//! happen.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use super::task_table::{
    task_events, task_table, Attempt, Deadline, HowEnded, LimitOfTask, OtherRun, Place, Stop,
    TaskAt, TaskState,
};
use super::task_world::task_starts;
use super::walk::reached;

const PLACES: [Place; 7] = [
    Place::Due,
    Place::DueLater,
    Place::Claimed,
    Place::ClaimExpired,
    Place::InLine,
    Place::ArrivesLater,
    Place::Arrives,
];

const DEADLINES: [Deadline; 4] = [
    Deadline::NotSet,
    Deadline::Ahead,
    Deadline::Passed,
    Deadline::Cleared,
];

const ENDS: [HowEnded; 8] = [
    HowEnded::Completed,
    HowEnded::Failed,
    HowEnded::LostWithWorker,
    HowEnded::CancelledUnbegun,
    HowEnded::CancelledAfterStop,
    HowEnded::CancelledAfterLoss,
    HowEnded::ExpiredBeforeAttempt,
    HowEnded::ExpiredInLine,
];

const ATTEMPTS: [Attempt; 3] = [
    Attempt::First,
    Attempt::LastAfterFailure,
    Attempt::LastAfterLoss,
];

/// Every state that the types allow for a task with `limit`.
fn every_state(limit: LimitOfTask) -> Vec<TaskState> {
    let others: &[OtherRun] = match limit {
        LimitOfTask::NoLimit => &[OtherRun::NoLimit],
        LimitOfTask::OnePlace => &[OtherRun::HoldsThePlace, OtherRun::HasEnded],
    };
    let mut stands: Vec<TaskAt> = Vec::new();
    for deadline in DEADLINES {
        stands.extend(PLACES.map(|place| TaskAt::Waits { place, deadline }));
        stands.extend(
            [Stop::NotRequested, Stop::Requested].map(|stop| TaskAt::Runs { stop, deadline }),
        );
    }
    stands.extend(ENDS.map(TaskAt::Ended));
    let mut all = Vec::new();
    for &other in others {
        for attempt in ATTEMPTS {
            all.extend(stands.iter().map(|&at| TaskState { at, attempt, other }));
        }
    }
    all
}

/// Why no run is ever in this state. `None`: a run can be in it.
fn why_never(state: TaskState) -> Option<&'static str> {
    let by_kind = match state.at {
        TaskAt::Waits { place, deadline } => why_never_with_the_deadline(state.attempt, deadline)
            .or_else(|| why_never_at_the_place(state, place, deadline)),
        TaskAt::Runs { stop: _, deadline } => why_never_with_the_deadline(state.attempt, deadline),
        TaskAt::Ended(how) => why_never_ends(state, how),
    };
    by_kind.or_else(|| why_never_without_the_place(state))
}

fn why_never_with_the_deadline(attempt: Attempt, deadline: Deadline) -> Option<&'static str> {
    match (attempt, deadline) {
        (
            Attempt::LastAfterFailure | Attempt::LastAfterLoss,
            Deadline::Ahead | Deadline::Passed | Deadline::Cleared,
        ) => Some("the deadline is only before the first attempt"),
        (Attempt::First, _) | (_, Deadline::NotSet) => None,
    }
}

fn why_never_at_the_place(
    state: TaskState,
    place: Place,
    deadline: Deadline,
) -> Option<&'static str> {
    match place {
        Place::Due | Place::DueLater | Place::Claimed | Place::ClaimExpired => return None,
        Place::InLine | Place::ArrivesLater | Place::Arrives => {}
    }
    match (state.other, state.attempt, deadline) {
        (OtherRun::NoLimit, _, _) => Some("only a run with a limit waits for a place"),
        (_, Attempt::LastAfterFailure | Attempt::LastAfterLoss, _) | (_, _, Deadline::Cleared) => {
            Some("a run that had an attempt keeps its place")
        }
        (OtherRun::HasEnded, Attempt::First, _) if place == Place::InLine => {
            Some("the end of the holder gives the place to the run in the line")
        }
        (_, Attempt::First, Deadline::Passed) if place == Place::ArrivesLater => {
            Some("the deadline of a send is after its due time")
        }
        (_, _, _) => None,
    }
}

fn why_never_ends(state: TaskState, how: HowEnded) -> Option<&'static str> {
    match (how, state.attempt, state.other) {
        (
            HowEnded::ExpiredBeforeAttempt | HowEnded::ExpiredInLine,
            Attempt::LastAfterFailure | Attempt::LastAfterLoss,
            _,
        ) => Some("the deadline is only before the first attempt"),
        (HowEnded::ExpiredInLine, Attempt::First, OtherRun::NoLimit) => {
            Some("only a run with a limit waits in a line")
        }
        (HowEnded::LostWithWorker, Attempt::First, _) => {
            Some("a first attempt that is lost has its retry")
        }
        (_, _, _) => None,
    }
}

/// A run that had a claim or an attempt holds the one place of its limit, so
/// the other run has ended.
fn why_never_without_the_place(state: TaskState) -> Option<&'static str> {
    let has_no_place = match (state.at, state.attempt) {
        (
            TaskAt::Waits {
                place: Place::InLine | Place::ArrivesLater | Place::Arrives,
                deadline: _,
            },
            _,
        )
        | (
            TaskAt::Ended(
                HowEnded::CancelledUnbegun
                | HowEnded::ExpiredBeforeAttempt
                | HowEnded::ExpiredInLine,
            ),
            Attempt::First,
        ) => true,
        (_, _) => false,
    };
    match state.other {
        OtherRun::HoldsThePlace if !has_no_place => Some("the limit has one place"),
        OtherRun::HoldsThePlace | OtherRun::HasEnded | OtherRun::NoLimit => None,
    }
}

/// The table reaches a state exactly when no reason stands against it.
fn every_state_is_reached_or_never_happens(limit: LimitOfTask) {
    let events = task_events(limit);
    let found: BTreeSet<TaskState> = reached(&task_starts(limit), &events, |state, event| {
        task_table(state, event).next
    })
    .into_keys()
    .collect();
    let mut wrong = Vec::new();
    for state in every_state(limit) {
        match (found.contains(&state), why_never(state)) {
            (true, None) | (false, Some(_)) => {}
            (true, Some(reason)) => wrong.push(format!("reached, although {reason}: {state:?}")),
            (false, None) => wrong.push(format!("never reached, with no reason: {state:?}")),
        }
    }
    println!("{limit:?}: {} states, {} events", found.len(), events.len());
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
}

#[test]
fn every_state_of_a_task_run_is_reached_or_says_why_it_never_happens() {
    every_state_is_reached_or_never_happens(LimitOfTask::NoLimit);
}

#[test]
fn every_state_of_a_limited_task_run_is_reached_or_says_why_it_never_happens() {
    every_state_is_reached_or_never_happens(LimitOfTask::OnePlace);
}
