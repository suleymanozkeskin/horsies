//! The table of a run with a run limit, from its start up to its first wake-up.
//!
//! The limit lets one run in at a time and makes the others wait. When a run of
//! the walk starts, another run of the same workflow, the holder, has the one
//! place. From its first wake-up on, a run with a limit does what the table of a
//! durable function run says, and gives its place back at its end: the settle of
//! each pair shows that.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::standing::{
    commanded, Command, Commanded, End, NothingChanged, RunningSteps, Standing, COMMANDS,
};
use super::walk::Gives;

// ---------------------------------------------------------------------------
// The states
// ---------------------------------------------------------------------------

/// Where the run is on its way to its first wake-up
/// (`horsies_wake_up_queue.state` 7, 6, 1 and 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Place {
    /// State 7, and its start time has not come. It holds nothing of the limit.
    StartsLater,
    /// State 7, and its start time has come: the next arrival pass brings it to
    /// the limit.
    Arrives,
    /// State 6: it waits in the line of the limit.
    InLine,
    /// State 1: a worker can claim its wake-up.
    Due,
    /// State 2: a worker holds its wake-up.
    Claimed,
}

/// The other run of the limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Holder {
    HasThePlace,
    HasEnded,
}

/// The deadline of the run. A run in its ending has none: it ends already.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Deadline {
    NoDeadline,
    Ahead,
    Passed,
}

/// The cancel of its parent in the inbox of the run, for its first wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ParentCancel {
    /// None came, or the ending of the run does as much already.
    Nothing,
    /// It asks the running steps to stop.
    Waits,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct LimitedRun {
    pub(super) standing: Standing,
    pub(super) place: Place,
    pub(super) holder: Holder,
    pub(super) deadline: Deadline,
    pub(super) parent_cancel: ParentCancel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum LimitState {
    Open(LimitedRun),
    Ended(End),
}

/// How a run of the walk starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LimitStart {
    Now,
    InAWhile,
    NowWithADeadline,
    InAWhileWithADeadline,
}

// ---------------------------------------------------------------------------
// The events and their answers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LimitEvent {
    Command(Command),
    /// A wake-up of the parent delivers its cancel.
    ParentCancels,
    /// A signal that the workflow declares.
    Signal,
    Claim,
    /// The body of the holder returns, so the holder gives its place back.
    HolderEnds,
    /// A worker runs the pass that brings delayed runs to their limit.
    ArrivalPass,
    /// A worker runs the pass that ends the waiting runs whose deadline passed.
    DeadlinePass,
    /// An hour passes, longer than each delay and each deadline of the walk.
    HourPasses,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LimitAnswer {
    CommandApplied,
    CommandRefused(NothingChanged),
    /// The parent gets no answer.
    ParentServed,
    SignalBuffered,
    SignalRunEnding,
    SignalRunEnded,
    Claimed,
    NothingDue,
    HolderEnded,
    HolderEndedBefore,
    /// The pass moved, or ended, this many runs.
    PassTook(usize),
    HourPassed,
}

pub(super) type Row = Gives<LimitState, LimitAnswer>;

/// Each way in which a run of the walk starts, with its state after the start.
pub(super) fn limit_starts() -> Vec<(LimitStart, LimitState)> {
    let state = |place, deadline| {
        LimitState::Open(LimitedRun {
            standing: Standing::Active,
            place,
            holder: Holder::HasThePlace,
            deadline,
            parent_cancel: ParentCancel::Nothing,
        })
    };
    vec![
        (LimitStart::Now, state(Place::InLine, Deadline::NoDeadline)),
        (
            LimitStart::InAWhile,
            state(Place::StartsLater, Deadline::NoDeadline),
        ),
        (
            LimitStart::NowWithADeadline,
            state(Place::InLine, Deadline::Ahead),
        ),
        (
            LimitStart::InAWhileWithADeadline,
            state(Place::StartsLater, Deadline::Ahead),
        ),
    ]
}

/// Every event of the machine.
pub(super) fn limit_events() -> Vec<LimitEvent> {
    let mut events: Vec<LimitEvent> = COMMANDS.into_iter().map(LimitEvent::Command).collect();
    events.extend([
        LimitEvent::ParentCancels,
        LimitEvent::Signal,
        LimitEvent::Claim,
        LimitEvent::HolderEnds,
        LimitEvent::ArrivalPass,
        LimitEvent::DeadlinePass,
        LimitEvent::HourPasses,
    ]);
    events
}

// ---------------------------------------------------------------------------
// The table
// ---------------------------------------------------------------------------

/// What `event` gives in `state`. Pure.
pub(super) fn limit_table(state: LimitState, event: LimitEvent) -> Row {
    match state {
        LimitState::Open(run) => open_run(run, event),
        // The walk goes no further than the end of the run: its holder can still
        // end, and nothing else of the limit is left.
        LimitState::Ended(_) => Gives {
            answer: ended_run(event),
            next: state,
        },
    }
}

/// The answers of an ended run. Only the deadline pass ends a run in this walk, and
/// the holder still has the place then.
const fn ended_run(event: LimitEvent) -> LimitAnswer {
    match event {
        LimitEvent::Command(_) => LimitAnswer::CommandRefused(NothingChanged::RunAlreadyEnded),
        LimitEvent::ParentCancels => LimitAnswer::ParentServed,
        LimitEvent::Signal => LimitAnswer::SignalRunEnded,
        LimitEvent::Claim => LimitAnswer::NothingDue,
        LimitEvent::HolderEnds => LimitAnswer::HolderEnded,
        LimitEvent::ArrivalPass | LimitEvent::DeadlinePass => LimitAnswer::PassTook(0),
        LimitEvent::HourPasses => LimitAnswer::HourPassed,
    }
}

fn open_run(run: LimitedRun, event: LimitEvent) -> Row {
    match event {
        LimitEvent::Command(command) => match commanded(run.standing, command) {
            Commanded::Applied(to) => gives(LimitAnswer::CommandApplied, run.now_stands(to)),
            Commanded::Refused(answer) => gives(LimitAnswer::CommandRefused(answer), run),
        },
        LimitEvent::ParentCancels => gives(LimitAnswer::ParentServed, run.cancelled_by_parent()),
        // The signal waits in the buffer. A run at its limit keeps its place in line.
        LimitEvent::Signal => match run.standing {
            Standing::Active
            | Standing::Paused
            | Standing::Quarantined
            | Standing::QuarantinedWhilePaused => gives(LimitAnswer::SignalBuffered, run),
            Standing::Ending(_) | Standing::QuarantinedWhileEnding(_) => {
                gives(LimitAnswer::SignalRunEnding, run)
            }
        },
        LimitEvent::Claim => match run.place {
            Place::Due => gives(LimitAnswer::Claimed, run.at(Place::Claimed)),
            Place::StartsLater | Place::Arrives | Place::InLine | Place::Claimed => {
                gives(LimitAnswer::NothingDue, run)
            }
        },
        LimitEvent::HolderEnds => match run.holder {
            Holder::HasThePlace => gives(LimitAnswer::HolderEnded, after_the_holder(run)),
            Holder::HasEnded => gives(LimitAnswer::HolderEndedBefore, run),
        },
        LimitEvent::ArrivalPass => match (run.place, run.holder) {
            (Place::Arrives, Holder::HasThePlace) => {
                gives(LimitAnswer::PassTook(1), run.at(Place::InLine))
            }
            (Place::Arrives, Holder::HasEnded) => {
                gives(LimitAnswer::PassTook(1), run.at(Place::Due))
            }
            (
                Place::StartsLater | Place::InLine | Place::Due | Place::Claimed,
                Holder::HasThePlace | Holder::HasEnded,
            ) => gives(LimitAnswer::PassTook(0), run),
        },
        LimitEvent::DeadlinePass => deadline_pass(run),
        LimitEvent::HourPasses => gives(LimitAnswer::HourPassed, after_an_hour(run)),
    }
}

const fn gives(answer: LimitAnswer, next: LimitedRun) -> Row {
    Gives {
        answer,
        next: LimitState::Open(next),
    }
}

impl LimitedRun {
    const fn at(self, place: Place) -> Self {
        Self { place, ..self }
    }

    /// The run on its way to an end. It needs no place: it leaves the line, or its
    /// start time, and is due at once.
    const fn past_its_limit(self) -> Self {
        let place = match self.place {
            Place::StartsLater | Place::Arrives | Place::InLine | Place::Due => Place::Due,
            Place::Claimed => Place::Claimed,
        };
        self.at(place)
    }

    /// The run after a command. A pause and a resume change nothing of its way to
    /// the limit.
    const fn now_stands(self, standing: Standing) -> Self {
        match standing {
            Standing::Ending(ending) => Self {
                standing,
                deadline: Deadline::NoDeadline,
                parent_cancel: match (self.parent_cancel, ending.running_steps) {
                    (ParentCancel::Waits, RunningSteps::Finish) => ParentCancel::Waits,
                    (ParentCancel::Waits, RunningSteps::Stop)
                    | (ParentCancel::Nothing, RunningSteps::Finish | RunningSteps::Stop) => {
                        ParentCancel::Nothing
                    }
                },
                ..self
            }
            .past_its_limit(),
            Standing::Active
            | Standing::Paused
            | Standing::Quarantined
            | Standing::QuarantinedWhilePaused
            | Standing::QuarantinedWhileEnding(_) => Self { standing, ..self },
        }
    }

    /// The first wake-up of the run applies the cancel, so the run gets that
    /// wake-up at once.
    const fn cancelled_by_parent(self) -> Self {
        let told = Self {
            parent_cancel: ParentCancel::Waits,
            ..self
        };
        match self.standing {
            Standing::Ending(ending) | Standing::QuarantinedWhileEnding(ending) => {
                match ending.running_steps {
                    RunningSteps::Finish => told,
                    RunningSteps::Stop => self,
                }
            }
            Standing::Active
            | Standing::Paused
            | Standing::Quarantined
            | Standing::QuarantinedWhilePaused => told.past_its_limit(),
        }
    }
}

/// The place goes to the first run in the line.
const fn after_the_holder(run: LimitedRun) -> LimitedRun {
    let place = match run.place {
        Place::InLine | Place::Due => Place::Due,
        place @ (Place::StartsLater | Place::Arrives | Place::Claimed) => place,
    };
    LimitedRun {
        place,
        holder: Holder::HasEnded,
        ..run
    }
}

/// Only a run in the line waits for no wake-up of its own, so the pass ends it.
/// Every other run ends at its next wake-up.
const fn deadline_pass(run: LimitedRun) -> Row {
    match (run.place, run.deadline) {
        (Place::InLine, Deadline::Passed) => Gives {
            answer: LimitAnswer::PassTook(1),
            next: LimitState::Ended(End::Expired),
        },
        (Place::InLine, Deadline::NoDeadline | Deadline::Ahead)
        | (
            Place::StartsLater | Place::Arrives | Place::Due | Place::Claimed,
            Deadline::NoDeadline | Deadline::Ahead | Deadline::Passed,
        ) => gives(LimitAnswer::PassTook(0), run),
    }
}

const fn after_an_hour(run: LimitedRun) -> LimitedRun {
    let place = match run.place {
        Place::StartsLater | Place::Arrives => Place::Arrives,
        place @ (Place::InLine | Place::Due | Place::Claimed) => place,
    };
    let deadline = match run.deadline {
        Deadline::Ahead | Deadline::Passed => Deadline::Passed,
        Deadline::NoDeadline => Deadline::NoDeadline,
    };
    LimitedRun {
        place,
        deadline,
        ..run
    }
}
