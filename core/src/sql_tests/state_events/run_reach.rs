//! Which combinations of the run table a run can be in, and why the others
//! never happen.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use super::run_starts::RunWalk;
use super::run_table::{
    run_table, Body, Entry, OpenRun, OwnStep, RunState, StepAttempt, Timer, Told,
};
use super::standing::{Ending, EndsAs, PausedBy, RunningSteps, Standing};
use super::walk::reached;

const ENTRIES: [Entry; 6] = [
    Entry::Absent,
    Entry::Due,
    Entry::Later,
    Entry::Claimed,
    Entry::Begun,
    Entry::BegunBeforeTheEnding,
];

const BODIES: [Body; 12] = [
    Body::GoesOn,
    Body::StartsLater,
    Body::WaitsForSignal,
    Body::WaitsForTime,
    Body::WaitsForRetry(OwnStep::Inline),
    Body::WaitsForRetry(OwnStep::Database),
    Body::WaitsForStep(StepAttempt::Queued),
    Body::WaitsForStep(StepAttempt::RetriesLater),
    Body::WaitsForStep(StepAttempt::Running),
    Body::WaitsForStep(StepAttempt::Parked),
    Body::WaitsForStep(StepAttempt::ParkedRetriesLater),
    Body::WaitsForStep(StepAttempt::StopRequested),
];

/// Every way in which a run with no timer stands.
fn standings() -> Vec<Standing> {
    let mut all = vec![
        Standing::Active,
        Standing::Paused(PausedBy::Itself),
        Standing::Quarantined,
        Standing::QuarantinedWhilePaused(PausedBy::Itself),
    ];
    for to in [EndsAs::Failed, EndsAs::Cancelled] {
        for running_steps in [RunningSteps::Finish, RunningSteps::Stop] {
            let ending = Ending { to, running_steps };
            all.push(Standing::Ending(ending));
            all.push(Standing::QuarantinedWhileEnding(ending));
        }
    }
    all
}

fn every_open_run() -> Vec<OpenRun> {
    let mut all = Vec::new();
    for standing in standings() {
        for entry in ENTRIES {
            for body in BODIES {
                all.push(OpenRun {
                    standing,
                    entry,
                    body,
                    timer: Timer::NotSet,
                    told: Told::Nothing,
                });
            }
        }
    }
    all
}

/// Why no run with no timer is ever in this combination. `None`: a run can be
/// in it.
fn why_never(run: OpenRun) -> Option<&'static str> {
    let by_entry = match (run.standing, run.entry) {
        (
            Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_)
            | Standing::QuarantinedWhileEnding(_),
            Entry::Due | Entry::Later | Entry::Claimed | Entry::Begun | Entry::BegunBeforeTheEnding,
        ) => Some("a quarantined run with no timer has no wake-up"),
        (Standing::Ending(_), Entry::Later) => Some("an ending waits for no time"),
        (Standing::Active | Standing::Paused(_), Entry::BegunBeforeTheEnding) => {
            Some("the run did not enter its ending")
        }
        (
            Standing::Ending(_),
            Entry::Absent
            | Entry::Due
            | Entry::Claimed
            | Entry::Begun
            | Entry::BegunBeforeTheEnding,
        )
        | (
            Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_)
            | Standing::QuarantinedWhileEnding(_),
            Entry::Absent,
        )
        | (
            Standing::Active | Standing::Paused(_),
            Entry::Absent | Entry::Due | Entry::Later | Entry::Claimed | Entry::Begun,
        ) => None,
    };
    by_entry.or_else(|| match run.body {
        Body::GoesOn => why_never_goes_on(run),
        Body::StartsLater => why_never_starts_later(run),
        Body::WaitsForSignal | Body::WaitsForTime => why_never_waits(run),
        Body::WaitsForRetry(_) => why_never_waits_for_a_retry(run),
        Body::WaitsForStep(attempt) => why_never_waits_for_a_step(run, attempt),
    })
}

fn why_never_goes_on(run: OpenRun) -> Option<&'static str> {
    match (run.standing, run.entry) {
        (Standing::Active, Entry::Absent) => Some("an active run that can go on has a wake-up"),
        (Standing::Ending(_), Entry::Absent) => Some("an ending with no open step ends"),
        (_, Entry::Later) => Some("a run that can go on does not wait for a time"),
        (
            _,
            Entry::Absent
            | Entry::Due
            | Entry::Claimed
            | Entry::Begun
            | Entry::BegunBeforeTheEnding,
        ) => None,
    }
}

fn why_never_starts_later(run: OpenRun) -> Option<&'static str> {
    match (run.standing, run.entry) {
        (Standing::Active | Standing::Paused(_), Entry::Later) => None,
        (Standing::Active | Standing::Paused(_), _) => {
            Some("a run that starts later has the wake-up of its start")
        }
        (Standing::Ending(_), _) => Some("an ending does not wait for the start"),
        (
            Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_)
            | Standing::QuarantinedWhileEnding(_),
            _,
        ) => Some("no code of the run ran, so nothing quarantined it"),
    }
}

fn why_never_waits(run: OpenRun) -> Option<&'static str> {
    match (run.standing, run.entry) {
        (Standing::Active | Standing::Paused(_), Entry::Absent) => {
            Some("a wait with a time limit has a wake-up")
        }
        (Standing::Ending(_), Entry::Absent) => Some("an ending with no open step ends"),
        (_, _) => None,
    }
}

fn why_never_waits_for_a_retry(run: OpenRun) -> Option<&'static str> {
    match (run.standing, run.entry) {
        (Standing::Active, Entry::Absent) => Some("the time of the retry wakes an active run"),
        (Standing::Paused(_), Entry::Later) => Some("a paused run runs no retry of its code"),
        (Standing::Ending(_), Entry::Absent) => Some("an ending with no open step ends"),
        (_, _) => None,
    }
}

fn why_never_waits_for_a_step(run: OpenRun, attempt: StepAttempt) -> Option<&'static str> {
    if run.entry == Entry::Later {
        return Some("a wait for a step has no time limit");
    }
    match attempt {
        StepAttempt::Queued | StepAttempt::RetriesLater => match (run.standing, run.entry) {
            (Standing::Paused(_), Entry::Absent) => Some("the wake-up of a pause parks the step"),
            (Standing::Ending(_), Entry::Absent) => Some("an ending cancels what does not run"),
            (_, _) => None,
        },
        StepAttempt::Parked | StepAttempt::ParkedRetriesLater => match (run.standing, run.entry) {
            (Standing::Active, Entry::Absent) => {
                Some("the wake-up of a resume gives the step back to the workers")
            }
            (Standing::Ending(_), Entry::Absent) => Some("an ending cancels what does not run"),
            (_, _) => None,
        },
        StepAttempt::Running => match (run.standing, run.entry) {
            (Standing::Ending(ending), Entry::Absent)
                if ending.running_steps == RunningSteps::Stop =>
            {
                Some("this ending asks a running step to stop")
            }
            (_, _) => None,
        },
        StepAttempt::StopRequested => why_never_waits_for_a_stopped_step(run),
    }
}

fn why_never_waits_for_a_stopped_step(run: OpenRun) -> Option<&'static str> {
    match (run.standing, run.entry) {
        (
            Standing::Active
            | Standing::Paused(_)
            | Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_),
            _,
        ) => Some("only an ending asks a step of the walk to stop"),
        (Standing::Ending(ending), Entry::Absent) => match ending.running_steps {
            RunningSteps::Finish => Some("this ending lets a running step finish"),
            RunningSteps::Stop => None,
        },
        (Standing::Ending(_) | Standing::QuarantinedWhileEnding(_), _) => {
            Some("only the end of the step wakes an ending that asked it to stop")
        }
    }
}

fn states_of(walk: RunWalk) -> BTreeSet<RunState> {
    let next = |state, event| run_table(state, event).next;
    let found = reached(&walk.starts(), &walk.events(), next);
    println!(
        "{walk:?}: {} states, {} events",
        found.len(),
        walk.events().len()
    );
    found.into_keys().collect()
}

/// The table reaches a combination exactly when no reason stands against it.
#[test]
fn every_state_is_reached_or_says_why_it_never_happens() {
    let found = states_of(RunWalk::NoTimer);
    let mut wrong = Vec::new();
    for run in every_open_run() {
        match (found.contains(&RunState::Open(run)), why_never(run)) {
            (true, None) | (false, Some(_)) => {}
            (true, Some(reason)) => wrong.push(format!("reached, although {reason}: {run:?}")),
            (false, None) => wrong.push(format!("never reached, with no reason: {run:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
}

/// The entry of a run with a timer is never gone, and it is due when the time of
/// the timer has come: else nothing would end the run.
#[test]
fn a_run_with_a_timer_always_has_a_wake_up() {
    for walk in [RunWalk::Deadline, RunWalk::EndRequest] {
        for state in states_of(walk) {
            let RunState::Open(run) = state else {
                continue;
            };
            let wakes_up = match run.timer {
                Timer::NotSet => true,
                Timer::Ahead(_) => run.entry != Entry::Absent,
                Timer::Passed(_) => run.entry != Entry::Absent && run.entry != Entry::Later,
            };
            assert!(wakes_up, "{walk:?}: {run:?}");
        }
    }
}

/// A run that its parent cancelled never sleeps before it applied the cancel:
/// its parent waits for its end.
#[test]
fn a_run_that_its_parent_cancelled_always_has_a_wake_up() {
    for state in states_of(RunWalk::Parent) {
        let RunState::Open(run) = state else {
            continue;
        };
        let waits_for_an_operator = matches!(run.standing, Standing::QuarantinedWhileEnding(_));
        if run.told == Told::Cancel && !waits_for_an_operator {
            let wakes_up = run.entry != Entry::Absent && run.entry != Entry::Later;
            assert!(wakes_up, "{run:?}");
        }
    }
}
