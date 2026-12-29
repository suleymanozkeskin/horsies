//! Which states of the step table a step and its owner can be in, and why the
//! others never happen.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use super::standing::{End, Ending, EndsAs, PausedBy, RunningSteps, Standing};
use super::step_table::{
    step_table, HowStepEnded, Owner, OwnerWakeUp, StepAt, StepPlace, StepState, StepStop, StepTry,
    StepWalk,
};
use super::step_world::step_starts;
use super::walk::reached;

const fn cancelled(running_steps: RunningSteps) -> Ending {
    Ending {
        to: EndsAs::Cancelled,
        running_steps,
    }
}

/// The walk ends an owner with a cancel, so it has no ending to another end.
const STANDINGS: [Standing; 8] = [
    Standing::Active,
    Standing::Paused(PausedBy::Itself),
    Standing::Quarantined,
    Standing::QuarantinedWhilePaused(PausedBy::Itself),
    Standing::Ending(cancelled(RunningSteps::Finish)),
    Standing::Ending(cancelled(RunningSteps::Stop)),
    Standing::QuarantinedWhileEnding(cancelled(RunningSteps::Finish)),
    Standing::QuarantinedWhileEnding(cancelled(RunningSteps::Stop)),
];

const PLACES: [StepPlace; 5] = [
    StepPlace::Due,
    StepPlace::DueLater,
    StepPlace::Claimed,
    StepPlace::Parked,
    StepPlace::ParkedDueLater,
];

const STOPS: [StepStop; 3] = [
    StepStop::NotRequested,
    StepStop::ByTheEnding,
    StepStop::ByTheCode,
];

const ENDS: [HowStepEnded; 5] = [
    HowStepEnded::Completed,
    HowStepEnded::Failed,
    HowStepEnded::LostWithWorker,
    HowStepEnded::StoppedByTheEnding,
    HowStepEnded::StoppedByTheCode,
];

fn every_state() -> Vec<StepState> {
    let mut owners: Vec<Owner> = [End::Completed, End::Failed, End::Cancelled, End::Expired]
        .map(Owner::Ended)
        .to_vec();
    for wake_up in [OwnerWakeUp::NotArmed, OwnerWakeUp::Due] {
        owners.extend(STANDINGS.map(|standing| Owner::Open { standing, wake_up }));
    }
    let mut steps: Vec<StepAt> = ENDS.map(StepAt::Ended).to_vec();
    for attempt in [StepTry::First, StepTry::Last] {
        steps.extend(PLACES.map(|place| StepAt::Waits { place, attempt }));
        steps.extend(STOPS.map(|stop| StepAt::Runs { stop, attempt }));
    }
    let mut all = Vec::new();
    for &owner in &owners {
        all.extend(steps.iter().map(|&step| StepState { owner, step }));
    }
    all
}

/// Why no step is ever in this state with its owner. `None`: a step can be in it.
fn why_never(state: StepState) -> Option<&'static str> {
    if let StepAt::Waits {
        place: StepPlace::DueLater | StepPlace::ParkedDueLater,
        attempt: StepTry::First,
    } = state.step
    {
        return Some("only a retry has a delay");
    }
    match state.owner {
        Owner::Ended(end) => why_never_after(end, state.step),
        Owner::Open { standing, wake_up } => {
            why_never_woken(standing, wake_up).or_else(|| match state.step {
                StepAt::Ended(how) => why_never_ended(standing, wake_up, how),
                StepAt::Runs { stop, attempt: _ } => why_never_runs(standing, wake_up, stop),
                StepAt::Waits { place, attempt: _ } => why_never_waits(standing, wake_up, place),
            })
        }
    }
}

fn why_never_after(end: End, step: StepAt) -> Option<&'static str> {
    match (end, step) {
        (End::Failed | End::Expired, _) => Some("the owner of the walk returns or is cancelled"),
        (_, StepAt::Waits { .. } | StepAt::Runs { .. }) => Some("a run ends after its steps"),
        (End::Completed, StepAt::Ended(HowStepEnded::StoppedByTheEnding)) => {
            Some("only a cancelled owner ends its step in this way")
        }
        (End::Completed | End::Cancelled, StepAt::Ended(_)) => None,
    }
}

fn why_never_woken(standing: Standing, wake_up: OwnerWakeUp) -> Option<&'static str> {
    match (standing, wake_up) {
        (
            Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_)
            | Standing::QuarantinedWhileEnding(_),
            OwnerWakeUp::Due,
        ) => Some("a quarantined run has no wake-up"),
        (_, OwnerWakeUp::Due | OwnerWakeUp::NotArmed) => None,
    }
}

fn why_never_ended(
    standing: Standing,
    wake_up: OwnerWakeUp,
    how: HowStepEnded,
) -> Option<&'static str> {
    match (standing, wake_up, how) {
        (Standing::Active | Standing::Ending(_), OwnerWakeUp::NotArmed, _) => {
            Some("the end of the step wakes its owner")
        }
        (
            Standing::Active
            | Standing::Paused(_)
            | Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_),
            _,
            HowStepEnded::StoppedByTheEnding,
        ) => Some("the owner is not ending"),
        (_, _, _) => None,
    }
}

fn why_never_runs(
    standing: Standing,
    wake_up: OwnerWakeUp,
    stop: StepStop,
) -> Option<&'static str> {
    match (standing, stop) {
        (
            Standing::Ending(Ending {
                to: _,
                running_steps: RunningSteps::Stop,
            }),
            StepStop::NotRequested,
        ) if wake_up == OwnerWakeUp::NotArmed => Some("the drain of this ending asked for a stop"),
        (
            Standing::Ending(Ending {
                to: _,
                running_steps: RunningSteps::Stop,
            }),
            StepStop::ByTheEnding,
        ) if wake_up == OwnerWakeUp::Due => {
            Some("after the drain only the end of the step wakes the owner")
        }
        (
            Standing::QuarantinedWhileEnding(Ending {
                to: _,
                running_steps: RunningSteps::Stop,
            }),
            StepStop::ByTheEnding,
        ) => Some("after the drain no wake-up can crash before the end of the step"),
        (
            Standing::Active
            | Standing::Paused(_)
            | Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_)
            | Standing::Ending(Ending {
                to: _,
                running_steps: RunningSteps::Finish,
            })
            | Standing::QuarantinedWhileEnding(Ending {
                to: _,
                running_steps: RunningSteps::Finish,
            }),
            StepStop::ByTheEnding,
        ) => Some("no ending asked for a stop"),
        (_, StepStop::NotRequested | StepStop::ByTheEnding | StepStop::ByTheCode) => None,
    }
}

/// An attempt can wait beside an owner whose wake-up looked at it before: a
/// worker held it then, and gave it back later.
fn why_never_waits(
    standing: Standing,
    wake_up: OwnerWakeUp,
    place: StepPlace,
) -> Option<&'static str> {
    if wake_up == OwnerWakeUp::Due {
        return None;
    }
    match (standing, place) {
        (Standing::Active, StepPlace::Parked | StepPlace::ParkedDueLater) => {
            Some("the wake-up of an active owner gives a parked attempt back")
        }
        (Standing::Paused(_), StepPlace::DueLater) => {
            Some("the wake-up of the pause parked the retry")
        }
        (
            Standing::Ending(_),
            StepPlace::DueLater | StepPlace::Parked | StepPlace::ParkedDueLater,
        ) => Some("the drain ended an attempt that waited, and an ending gives no retry"),
        (
            Standing::Ending(Ending {
                to: _,
                running_steps: RunningSteps::Stop,
            }),
            StepPlace::Due | StepPlace::Claimed,
        ) => Some("an attempt that was asked to stop does not go back"),
        (_, _) => None,
    }
}

/// The table reaches a state exactly when no reason stands against it.
#[test]
fn every_state_of_a_step_is_reached_or_says_why_it_never_happens() {
    let events = StepWalk::Alone.events();
    let found: BTreeSet<StepState> = reached(&step_starts(), &events, |state, event| {
        step_table(state, event).next
    })
    .into_keys()
    .collect();
    let mut wrong = Vec::new();
    for state in every_state() {
        match (found.contains(&state), why_never(state)) {
            (true, None) | (false, Some(_)) => {}
            (true, Some(reason)) => wrong.push(format!("reached, although {reason}: {state:?}")),
            (false, None) => wrong.push(format!("never reached, with no reason: {state:?}")),
        }
    }
    println!("{} states, {} events", found.len(), events.len());
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
}

/// The walk with a sibling sends fewer events, so it reaches a part of the
/// states of the walk alone.
#[test]
fn a_step_with_a_waiting_sibling_reaches_no_other_state() {
    let reach = |walk: StepWalk| -> BTreeSet<StepState> {
        let next = |state, event| step_table(state, event).next;
        reached(&step_starts(), &walk.events(), next)
            .into_keys()
            .collect()
    };
    let with_a_sibling = reach(StepWalk::WithAWaitingSibling);
    println!("{} states", with_a_sibling.len());
    assert!(with_a_sibling.is_subset(&reach(StepWalk::Alone)));
}
