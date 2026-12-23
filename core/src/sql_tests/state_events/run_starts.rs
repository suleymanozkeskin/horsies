//! How the runs of a walk start, and which events the walk sends to them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::run_table::{
    Body, Does, Entry, OpenRun, ParentCommand, RunEvent, RunState, TimedEnd, Timer, Told, DOES,
};
use super::standing::{Command, RunningSteps, Standing, COMMANDS};

/// How a run of a walk starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RunStart {
    Now,
    InAWhile,
    /// The deadline passes within the hour, after the start.
    NowWithADeadline,
    InAWhileWithADeadline,
}

impl RunStart {
    /// The state of a run after this start.
    pub(super) const fn open_run(self) -> OpenRun {
        let (entry, body, timer) = match self {
            Self::Now => (Entry::Due, Body::GoesOn, Timer::NotSet),
            Self::InAWhile => (Entry::Later, Body::StartsLater, Timer::NotSet),
            Self::NowWithADeadline => (Entry::Due, Body::GoesOn, Timer::Ahead(TimedEnd::Deadline)),
            Self::InAWhileWithADeadline => (
                Entry::Later,
                Body::StartsLater,
                Timer::Ahead(TimedEnd::Deadline),
            ),
        };
        OpenRun {
            standing: Standing::Active,
            entry,
            body,
            timer,
            told: Told::Nothing,
        }
    }
}

/// A walk over the runs of one kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RunWalk {
    /// Runs that no time ends.
    NoTimer,
    /// Runs with a deadline.
    Deadline,
    /// Runs that can get an end request.
    EndRequest,
    /// Runs that can get the commands of a parent run.
    Parent,
}

impl RunWalk {
    /// Each way in which a run of the walk starts, with its state after the start.
    pub(super) fn starts(self) -> Vec<(RunStart, RunState)> {
        let starts = match self {
            Self::NoTimer | Self::EndRequest | Self::Parent => [RunStart::Now, RunStart::InAWhile],
            Self::Deadline => [RunStart::NowWithADeadline, RunStart::InAWhileWithADeadline],
        };
        starts
            .map(|start| (start, RunState::Open(start.open_run())))
            .to_vec()
    }

    /// The events that the walk sends in each state.
    pub(super) fn events(self) -> Vec<RunEvent> {
        match self {
            Self::NoTimer => events_of_a_run_with_no_timer(),
            Self::Deadline => TIMED_EVENTS.to_vec(),
            Self::EndRequest => {
                let mut events = TIMED_EVENTS.to_vec();
                events.push(RunEvent::EndRequest);
                events
            }
            Self::Parent => PARENT_EVENTS.to_vec(),
        }
    }
}

/// The events whose rule a timer can change: what makes a wake-up due or takes it
/// away, and what brings a run into each state.
const TIMED_EVENTS: [RunEvent; 16] = [
    RunEvent::Command(Command::Pause),
    RunEvent::Command(Command::Resume),
    RunEvent::Command(Command::Cancel(RunningSteps::Stop)),
    RunEvent::Command(Command::Unblock),
    RunEvent::Signal,
    RunEvent::Claim,
    RunEvent::Begin,
    RunEvent::Turn(Does::WaitForSignal),
    RunEvent::Turn(Does::Sleep),
    RunEvent::Turn(Does::RunStep),
    RunEvent::Turn(Does::Return),
    RunEvent::Turn(Does::Raise),
    RunEvent::CrashAtLimit,
    RunEvent::StepBegins,
    RunEvent::StepEnds,
    RunEvent::HourPasses,
];

/// The commands of a parent, and the events that bring a run into each state in
/// which such a command can reach it.
const PARENT_EVENTS: [RunEvent; 17] = [
    RunEvent::FromParent(ParentCommand::Pause),
    RunEvent::FromParent(ParentCommand::Resume),
    RunEvent::FromParent(ParentCommand::Cancel),
    RunEvent::Command(Command::Pause),
    RunEvent::Command(Command::Resume),
    RunEvent::Command(Command::Cancel(RunningSteps::Finish)),
    RunEvent::Command(Command::Unblock),
    RunEvent::Signal,
    RunEvent::Claim,
    RunEvent::Begin,
    RunEvent::Turn(Does::WaitForSignal),
    RunEvent::Turn(Does::RunStep),
    RunEvent::Turn(Does::Return),
    RunEvent::CrashAtLimit,
    RunEvent::StepBegins,
    RunEvent::StepEnds,
    RunEvent::HourPasses,
];

/// Every event but the ones that a run of another walk gets.
fn events_of_a_run_with_no_timer() -> Vec<RunEvent> {
    let mut events: Vec<RunEvent> = COMMANDS.into_iter().map(RunEvent::Command).collect();
    events.extend(DOES.into_iter().map(RunEvent::Turn));
    for command in [Command::Pause, Command::Cancel(RunningSteps::Stop)] {
        events.extend(
            DOES.into_iter()
                .map(|does| RunEvent::TurnMeets(command, does)),
        );
    }
    events.extend([
        RunEvent::Signal,
        RunEvent::Claim,
        RunEvent::Begin,
        RunEvent::LateBegin,
        RunEvent::LateTurn,
        RunEvent::Crash,
        RunEvent::CrashAtLimit,
        RunEvent::NoChildProcess,
        RunEvent::DatabaseFails,
        RunEvent::EngineStops,
        RunEvent::EngineStopsAtLimit,
        RunEvent::WorkerLost,
        RunEvent::StepBegins,
        RunEvent::StepEnds,
        RunEvent::StepFails,
        RunEvent::HourPasses,
    ]);
    events
}
