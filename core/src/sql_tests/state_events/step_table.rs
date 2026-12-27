//! The table of a step of a durable function: where the attempt of the step
//! stands, how the run that owns it stands, and what each event gives in each
//! state.
//!
//! The code of the owner starts the step and waits for it, or stops it first.
//! The step has two attempts. `task_table` has the rules of an attempt alone;
//! here is what the owner changes in them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::standing::{
    commanded, Command, Commanded, End, Ending, PausedBy, RunningSteps, Standing,
};
use super::task_table::{EndOfBody, TaskAnswer};
use super::walk::Gives;

/// The next wake-up of the owner. The walk claims, begins and runs a wake-up as
/// one event, so none is claimed between two events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum OwnerWakeUp {
    NotArmed,
    Due,
}

/// The durable function run that owns the step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Owner {
    Open {
        standing: Standing,
        wake_up: OwnerWakeUp,
    },
    Ended(End),
}

/// The attempt that the step waits for or runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum StepTry {
    First,
    /// The retry. A failure of it ends the step.
    Last,
}

/// Where the step stands while no attempt of it runs. The numbers are the states
/// of `perennial_attempt_queue`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum StepPlace {
    /// Waiting (1), and due.
    Due,
    /// Waiting (1): a retry whose delay runs.
    DueLater,
    /// Claimed (2).
    Claimed,
    /// Parked (4) until its owner goes on.
    Parked,
    /// Parked (4): a retry whose delay runs.
    ParkedDueLater,
}

/// Who asked the attempt that runs to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum StepStop {
    /// Nobody: begun (3).
    NotRequested,
    /// Stop requested (5) by the ending of the owner.
    ByTheEnding,
    /// Stop requested (5) by the code of the owner.
    ByTheCode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum HowStepEnded {
    Completed,
    Failed,
    /// The worker died with the last attempt.
    LostWithWorker,
    /// Cancelled, with or without an attempt.
    StoppedByTheEnding,
    /// Cancelled, with or without an attempt.
    StoppedByTheCode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum StepAt {
    Waits { place: StepPlace, attempt: StepTry },
    Runs { stop: StepStop, attempt: StepTry },
    Ended(HowStepEnded),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct StepState {
    pub(super) owner: Owner,
    pub(super) step: StepAt,
}

/// What the code of the owner does when it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OwnerCode {
    AwaitsTheStep,
    /// It calls `stop_steps` for the step, then awaits it. Once the journal holds
    /// the call, each later turn makes it again.
    StopsTheStep,
}

/// The commands on the owner that change what its step may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OwnerCommand {
    Pause,
    Resume,
    Cancel(RunningSteps),
    Unblock,
}

impl OwnerCommand {
    const fn command(self) -> Command {
        match self {
            Self::Pause => Command::Pause,
            Self::Resume => Command::Resume,
            Self::Cancel(running_steps) => Command::Cancel(running_steps),
            Self::Unblock => Command::Unblock,
        }
    }
}

/// What reaches the step. An event of a worker uses the claim that the worker
/// holds, or the one that it lost last.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StepEvent {
    Claim,
    Begin,
    End(EndOfBody),
    /// No child process took the attempt, and it goes back.
    ReleaseUnreached,
    /// The body returned at the drain of the worker, and the attempt goes back.
    ReleaseAtDrain,
    WorkerDies,
    /// A begin with a claim that the worker lost before.
    LateBegin,
    /// An end with a claim that the worker lost before.
    LateEnd,
    /// An operator cancels the task run of the step itself.
    CancelOfTheStep,
    Command(OwnerCommand),
    /// The next wake-up of the owner runs.
    OwnerTurn(OwnerCode),
    /// The process of the next wake-up of the owner dies, and the crash limit is
    /// reached.
    OwnerCrashes,
    /// Longer than the delay of a retry.
    TwentyMinutesPass,
}

/// A walk over the steps of one kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StepWalk {
    /// The step has no run limit.
    Alone,
    /// The step holds the one place of a limit, and another step of its owner
    /// waits in the line for it. The table is the same one: the walk looks for
    /// what the two leave behind when one transaction ends both.
    WithAWaitingSibling,
}

impl StepWalk {
    /// The events that the walk sends in each state. Pure.
    pub(super) fn events(self) -> Vec<StepEvent> {
        let mut events = vec![
            StepEvent::Claim,
            StepEvent::Begin,
            StepEvent::End(EndOfBody::Completes),
            StepEvent::End(EndOfBody::FailsForNow),
            StepEvent::WorkerDies,
            StepEvent::Command(OwnerCommand::Pause),
            StepEvent::Command(OwnerCommand::Resume),
            StepEvent::Command(OwnerCommand::Cancel(RunningSteps::Finish)),
            StepEvent::Command(OwnerCommand::Cancel(RunningSteps::Stop)),
            StepEvent::OwnerTurn(OwnerCode::AwaitsTheStep),
            StepEvent::OwnerTurn(OwnerCode::StopsTheStep),
            StepEvent::TwentyMinutesPass,
        ];
        match self {
            Self::Alone => events.extend([
                StepEvent::End(EndOfBody::Fails),
                StepEvent::ReleaseUnreached,
                StepEvent::ReleaseAtDrain,
                StepEvent::LateBegin,
                StepEvent::LateEnd,
                StepEvent::CancelOfTheStep,
                StepEvent::Command(OwnerCommand::Unblock),
                StepEvent::OwnerCrashes,
            ]),
            Self::WithAWaitingSibling => {}
        }
        events
    }
}

/// What an event answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StepAnswer {
    /// The answer of a call for the task run of the step.
    Task(TaskAnswer),
    CommandApplied,
    /// The command changes nothing.
    CommandRefused,
    /// No wake-up of the owner is due.
    OwnerSleeps,
    /// The wake-up ended, and the owner waits for its step or for a command.
    OwnerWaits,
    /// The owner is ending, and its step still runs.
    OwnerDrains,
    /// The owner ended in this turn, and its state says how.
    OwnerEnds,
    OwnerIsQuarantined,
    TimePassed,
}

pub(super) type Row = Gives<StepState, StepAnswer>;

/// What the owner lets its step do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnerLets {
    Run,
    WaitForAResume,
    WaitForAnUnblock,
    /// The owner is ending or has ended: no attempt of the step starts.
    Stop,
}

impl Owner {
    const fn lets(self) -> OwnerLets {
        match self {
            Self::Open {
                standing,
                wake_up: _,
            } => match standing {
                Standing::Active => OwnerLets::Run,
                Standing::Paused(_) => OwnerLets::WaitForAResume,
                Standing::Quarantined | Standing::QuarantinedWhilePaused(_) => {
                    OwnerLets::WaitForAnUnblock
                }
                Standing::Ending(_) | Standing::QuarantinedWhileEnding(_) => OwnerLets::Stop,
            },
            Self::Ended(_) => OwnerLets::Stop,
        }
    }

    /// The owner after something that it must look at: a command, or the end of
    /// its step. A quarantined run looks at it after the command that lifts the
    /// quarantine.
    const fn woken(self) -> Self {
        match self {
            Self::Open {
                standing: standing @ (Standing::Active | Standing::Paused(_) | Standing::Ending(_)),
                wake_up: _,
            } => Self::Open {
                standing,
                wake_up: OwnerWakeUp::Due,
            },
            Self::Open {
                standing:
                    Standing::Quarantined
                    | Standing::QuarantinedWhilePaused(_)
                    | Standing::QuarantinedWhileEnding(_),
                wake_up: _,
            }
            | Self::Ended(_) => self,
        }
    }

    /// The owner after a wake-up that did not end it.
    const fn asleep(standing: Standing) -> Self {
        Self::Open {
            standing,
            wake_up: OwnerWakeUp::NotArmed,
        }
    }
}

impl StepState {
    const fn stays(self, answer: TaskAnswer) -> Row {
        self.goes_to(answer, self.step)
    }

    const fn goes_to(self, answer: TaskAnswer, step: StepAt) -> Row {
        Row {
            answer: StepAnswer::Task(answer),
            next: Self { step, ..self },
        }
    }

    const fn waits_at(self, answer: TaskAnswer, place: StepPlace, attempt: StepTry) -> Row {
        self.goes_to(answer, StepAt::Waits { place, attempt })
    }

    /// The step ends, and its owner looks at the end.
    const fn step_ends(self, answer: TaskAnswer, how: HowStepEnded) -> Row {
        Row {
            answer: StepAnswer::Task(answer),
            next: Self {
                owner: self.owner.woken(),
                step: StepAt::Ended(how),
            },
        }
    }

    /// The state after something that is not a call for the step.
    const fn owner_gives(self, answer: StepAnswer, owner: Owner, step: StepAt) -> Row {
        Row {
            answer,
            next: Self { owner, step },
        }
    }
}

/// What `event` gives in `state`. Pure.
pub(super) fn step_table(state: StepState, event: StepEvent) -> Row {
    match event {
        StepEvent::Claim => claim(state),
        StepEvent::Begin => begin(state),
        StepEvent::End(body) => end(state, body),
        StepEvent::ReleaseUnreached => release_unreached(state),
        StepEvent::ReleaseAtDrain => release_at_drain(state),
        StepEvent::WorkerDies => worker_dies(state),
        StepEvent::LateBegin => late_begin(state),
        StepEvent::LateEnd => state.stays(TaskAnswer::LostClaim),
        StepEvent::CancelOfTheStep => cancel_of_the_step(state),
        StepEvent::Command(command) => command_on_the_owner(state, command),
        StepEvent::OwnerTurn(code) => owner_turn(state, code),
        StepEvent::OwnerCrashes => owner_crashes(state),
        StepEvent::TwentyMinutesPass => twenty_minutes_pass(state),
    }
}

// --- the worker of the step --------------------------------------------------

/// C3: a claim does not look at the owner; the begin does.
fn claim(state: StepState) -> Row {
    match state.step {
        StepAt::Waits {
            place: StepPlace::Due,
            attempt,
        } => state.waits_at(TaskAnswer::Claimed, StepPlace::Claimed, attempt),
        StepAt::Waits {
            place:
                StepPlace::DueLater | StepPlace::Claimed | StepPlace::Parked | StepPlace::ParkedDueLater,
            attempt: _,
        }
        | StepAt::Runs { .. }
        | StepAt::Ended(_) => state.stays(TaskAnswer::NothingDue),
    }
}

/// C7, R35p: an attempt begins only while its owner is active. The attempt of a
/// stopped owner is parked with its claim cleared, and the one of an ending owner
/// ends the step.
fn begin(state: StepState) -> Row {
    match state.step {
        StepAt::Waits {
            place: StepPlace::Claimed,
            attempt,
        } => match state.owner.lets() {
            OwnerLets::Run => state.goes_to(
                TaskAnswer::Begun,
                StepAt::Runs {
                    stop: StepStop::NotRequested,
                    attempt,
                },
            ),
            OwnerLets::WaitForAResume => {
                state.waits_at(TaskAnswer::OwnerIsPaused, StepPlace::Parked, attempt)
            }
            OwnerLets::WaitForAnUnblock => {
                state.waits_at(TaskAnswer::OwnerIsQuarantined, StepPlace::Parked, attempt)
            }
            OwnerLets::Stop => {
                state.step_ends(TaskAnswer::OwnerIsEnding, HowStepEnded::StoppedByTheEnding)
            }
        },
        StepAt::Waits {
            place:
                StepPlace::Due | StepPlace::DueLater | StepPlace::Parked | StepPlace::ParkedDueLater,
            attempt: _,
        } => state.stays(TaskAnswer::LostClaim),
        StepAt::Runs {
            stop: StepStop::NotRequested,
            attempt: _,
        } => state.stays(TaskAnswer::AlreadyBegun),
        StepAt::Runs {
            stop: StepStop::ByTheEnding | StepStop::ByTheCode,
            attempt: _,
        } => state.stays(TaskAnswer::AlreadyBegunAndStopping),
        StepAt::Ended(_) => state.stays(TaskAnswer::AlreadyEnded),
    }
}

/// C9, C20: a claim that was lost begins nothing.
fn late_begin(state: StepState) -> Row {
    match state.step {
        StepAt::Waits { .. } | StepAt::Runs { .. } => state.stays(TaskAnswer::LostClaim),
        StepAt::Ended(_) => state.stays(TaskAnswer::AlreadyEnded),
    }
}

/// C16: an attempt that was asked to stop ends its step cancelled, whatever the
/// body gives, and the end names who asked.
fn end(state: StepState, body: EndOfBody) -> Row {
    match state.step {
        StepAt::Runs {
            stop: StepStop::NotRequested,
            attempt,
        } => match body {
            EndOfBody::Completes => state.step_ends(TaskAnswer::Applied, HowStepEnded::Completed),
            EndOfBody::Fails => state.step_ends(TaskAnswer::Applied, HowStepEnded::Failed),
            EndOfBody::FailsForNow => match retry_place(state.owner, attempt) {
                Some(place) => state.waits_at(TaskAnswer::AppliedWithRetry, place, StepTry::Last),
                None => state.step_ends(TaskAnswer::Applied, HowStepEnded::Failed),
            },
        },
        StepAt::Runs {
            stop: StepStop::ByTheEnding,
            attempt: _,
        } => state.step_ends(TaskAnswer::Applied, HowStepEnded::StoppedByTheEnding),
        StepAt::Runs {
            stop: StepStop::ByTheCode,
            attempt: _,
        } => state.step_ends(TaskAnswer::Applied, HowStepEnded::StoppedByTheCode),
        StepAt::Waits {
            place: StepPlace::Claimed,
            attempt: _,
        } => state.stays(TaskAnswer::StateConflict),
        StepAt::Waits {
            place:
                StepPlace::Due | StepPlace::DueLater | StepPlace::Parked | StepPlace::ParkedDueLater,
            attempt: _,
        }
        | StepAt::Ended(_) => state.stays(TaskAnswer::LostClaim),
    }
}

/// Where the retry of a failed or lost attempt waits. `None`: the step gets no
/// retry, because no attempt is left (R1), or because its owner is ending and
/// starts no attempt any more (`perennial_end_task_run_batch`).
const fn retry_place(owner: Owner, attempt: StepTry) -> Option<StepPlace> {
    match (attempt, owner.lets()) {
        (StepTry::First, OwnerLets::Run) => Some(StepPlace::DueLater),
        (StepTry::First, OwnerLets::WaitForAResume | OwnerLets::WaitForAnUnblock) => {
            Some(StepPlace::ParkedDueLater)
        }
        (StepTry::First, OwnerLets::Stop) | (StepTry::Last, _) => None,
    }
}

/// `perennial_release_unreached_attempt`: the attempt waits again, whatever its
/// owner does. A worker claims it, and its begin looks at the owner.
fn release_unreached(state: StepState) -> Row {
    match state.step {
        StepAt::Waits {
            place: StepPlace::Claimed,
            attempt,
        }
        | StepAt::Runs {
            stop: StepStop::NotRequested,
            attempt,
        } => state.waits_at(TaskAnswer::Released, StepPlace::Due, attempt),
        StepAt::Runs {
            stop: StepStop::ByTheEnding | StepStop::ByTheCode,
            attempt: _,
        } => state.stays(TaskAnswer::StopIsRequested),
        StepAt::Waits {
            place:
                StepPlace::Due | StepPlace::DueLater | StepPlace::Parked | StepPlace::ParkedDueLater,
            attempt: _,
        } => state.stays(TaskAnswer::LostClaim),
        StepAt::Ended(_) => state.stays(TaskAnswer::TaskAbsent),
    }
}

/// `perennial_release_begun_attempt`: as [`release_unreached`], for a running
/// attempt only.
fn release_at_drain(state: StepState) -> Row {
    match state.step {
        StepAt::Waits {
            place: StepPlace::Claimed,
            attempt: _,
        } => state.stays(TaskAnswer::StateConflict),
        StepAt::Waits { .. } | StepAt::Runs { .. } | StepAt::Ended(_) => release_unreached(state),
    }
}

/// R7: a claimed attempt of a dead worker waits again. A running one is lost with
/// its worker, and its retry policy names that code.
fn worker_dies(state: StepState) -> Row {
    match state.step {
        StepAt::Waits {
            place: StepPlace::Claimed,
            attempt,
        } => state.waits_at(TaskAnswer::ReapedAClaim, StepPlace::Due, attempt),
        StepAt::Runs {
            stop: StepStop::NotRequested,
            attempt,
        } => match retry_place(state.owner, attempt) {
            Some(place) => state.waits_at(TaskAnswer::ReapedAnAttempt, place, StepTry::Last),
            None => state.step_ends(TaskAnswer::ReapedAnAttempt, HowStepEnded::LostWithWorker),
        },
        StepAt::Runs {
            stop: StepStop::ByTheEnding,
            attempt: _,
        } => state.step_ends(
            TaskAnswer::ReapedAnAttempt,
            HowStepEnded::StoppedByTheEnding,
        ),
        StepAt::Runs {
            stop: StepStop::ByTheCode,
            attempt: _,
        } => state.step_ends(TaskAnswer::ReapedAnAttempt, HowStepEnded::StoppedByTheCode),
        StepAt::Waits {
            place:
                StepPlace::Due | StepPlace::DueLater | StepPlace::Parked | StepPlace::ParkedDueLater,
            attempt: _,
        }
        | StepAt::Ended(_) => state.stays(TaskAnswer::ReapedNothing),
    }
}

/// C18: a cancel of the task run of a step is refused. Only its run stops it.
fn cancel_of_the_step(state: StepState) -> Row {
    match state.step {
        StepAt::Waits { .. } | StepAt::Runs { .. } => state.stays(TaskAnswer::StepOfAWorkflowRun),
        StepAt::Ended(_) => state.stays(TaskAnswer::AlreadyEnded),
    }
}

/// The clock ends the delay of a retry, also of a parked one.
fn twenty_minutes_pass(state: StepState) -> Row {
    let step = match state.step {
        StepAt::Waits { place, attempt } => {
            let place = match place {
                StepPlace::Due | StepPlace::DueLater => StepPlace::Due,
                StepPlace::Parked | StepPlace::ParkedDueLater => StepPlace::Parked,
                StepPlace::Claimed => StepPlace::Claimed,
            };
            StepAt::Waits { place, attempt }
        }
        StepAt::Runs { .. } | StepAt::Ended(_) => state.step,
    };
    state.owner_gives(StepAnswer::TimePassed, state.owner, step)
}

// --- the owner ---------------------------------------------------------------

/// A command changes how the owner stands at once. The step sees it at its next
/// begin, or at the next wake-up of the owner.
fn command_on_the_owner(state: StepState, command: OwnerCommand) -> Row {
    let refused = state.owner_gives(StepAnswer::CommandRefused, state.owner, state.step);
    let (standing, wake_up) = match state.owner {
        Owner::Open { standing, wake_up } => (standing, wake_up),
        Owner::Ended(_) => return refused,
    };
    match commanded(standing, command.command()) {
        Commanded::Applied(standing) => {
            let owner = Owner::Open { standing, wake_up }.woken();
            state.owner_gives(StepAnswer::CommandApplied, owner, state.step)
        }
        Commanded::Refused(_) => refused,
    }
}

fn owner_turn(state: StepState, code: OwnerCode) -> Row {
    let sleeps = state.owner_gives(StepAnswer::OwnerSleeps, state.owner, state.step);
    match state.owner {
        Owner::Open {
            standing,
            wake_up: OwnerWakeUp::Due,
        } => match standing {
            Standing::Active => active_turn(state, code),
            Standing::Paused(_) => paused_turn(state),
            Standing::Ending(ending) => drain(state, ending),
            Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_)
            | Standing::QuarantinedWhileEnding(_) => sleeps,
        },
        Owner::Open {
            standing: _,
            wake_up: OwnerWakeUp::NotArmed,
        }
        | Owner::Ended(_) => sleeps,
    }
}

/// R35p: an active owner gives a parked step back to the workers, then runs its
/// code. The code that stops a step ends an attempt that does not run, and goes
/// on at once; it asks a running one to stop, and waits for its end.
fn active_turn(state: StepState, code: OwnerCode) -> Row {
    let waits = |step| {
        let owner = Owner::asleep(Standing::Active);
        state.owner_gives(StepAnswer::OwnerWaits, owner, step)
    };
    let completes = |how| {
        let owner = Owner::Ended(End::Completed);
        state.owner_gives(StepAnswer::OwnerEnds, owner, StepAt::Ended(how))
    };
    match (state.step, code) {
        (StepAt::Ended(how), _) => completes(how),
        (StepAt::Waits { .. }, OwnerCode::StopsTheStep) => {
            completes(HowStepEnded::StoppedByTheCode)
        }
        (StepAt::Waits { place, attempt }, OwnerCode::AwaitsTheStep) => {
            let place = match place {
                StepPlace::Due | StepPlace::Parked => StepPlace::Due,
                StepPlace::DueLater | StepPlace::ParkedDueLater => StepPlace::DueLater,
                StepPlace::Claimed => StepPlace::Claimed,
            };
            waits(StepAt::Waits { place, attempt })
        }
        (
            StepAt::Runs {
                stop: StepStop::NotRequested,
                attempt,
            },
            OwnerCode::StopsTheStep,
        ) => waits(StepAt::Runs {
            stop: StepStop::ByTheCode,
            attempt,
        }),
        (
            StepAt::Runs {
                stop: StepStop::NotRequested,
                attempt: _,
            },
            OwnerCode::AwaitsTheStep,
        )
        | (
            StepAt::Runs {
                stop: StepStop::ByTheCode | StepStop::ByTheEnding,
                attempt: _,
            },
            OwnerCode::AwaitsTheStep | OwnerCode::StopsTheStep,
        ) => waits(state.step),
    }
}

/// R35p: the wake-up of a paused owner parks an attempt that no worker has, and
/// runs no code.
fn paused_turn(state: StepState) -> Row {
    let step = match state.step {
        StepAt::Waits { place, attempt } => {
            let place = match place {
                StepPlace::Due | StepPlace::Parked => StepPlace::Parked,
                StepPlace::DueLater | StepPlace::ParkedDueLater => StepPlace::ParkedDueLater,
                StepPlace::Claimed => StepPlace::Claimed,
            };
            StepAt::Waits { place, attempt }
        }
        StepAt::Runs { .. } | StepAt::Ended(_) => state.step,
    };
    let owner = Owner::asleep(Standing::Paused(PausedBy::Itself));
    state.owner_gives(StepAnswer::OwnerWaits, owner, step)
}

/// R31p: an ending cancels an attempt that does not run, also a claimed and a
/// parked one, and ends the run. It leaves a running attempt to its end, or asks
/// it to stop.
fn drain(state: StepState, ending: Ending) -> Row {
    let ends = |how| {
        let owner = Owner::Ended(ending.to.end());
        state.owner_gives(StepAnswer::OwnerEnds, owner, StepAt::Ended(how))
    };
    match state.step {
        StepAt::Ended(how) => ends(how),
        StepAt::Waits { .. } => ends(HowStepEnded::StoppedByTheEnding),
        StepAt::Runs { stop, attempt } => {
            let stop = match (stop, ending.running_steps) {
                (StepStop::NotRequested, RunningSteps::Stop) => StepStop::ByTheEnding,
                (StepStop::NotRequested, RunningSteps::Finish)
                | (StepStop::ByTheEnding | StepStop::ByTheCode, _) => stop,
            };
            let owner = Owner::asleep(Standing::Ending(ending));
            let step = StepAt::Runs { stop, attempt };
            state.owner_gives(StepAnswer::OwnerDrains, owner, step)
        }
    }
}

/// The crash limit quarantines the owner. What the wake-up had to look at stays
/// for the wake-up after the quarantine, and the step keeps its place.
fn owner_crashes(state: StepState) -> Row {
    let to = match state.owner {
        Owner::Open {
            standing,
            wake_up: OwnerWakeUp::Due,
        } => match standing {
            Standing::Active => Standing::Quarantined,
            Standing::Paused(by) => Standing::QuarantinedWhilePaused(by),
            Standing::Ending(ending) => Standing::QuarantinedWhileEnding(ending),
            stopped @ (Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_)
            | Standing::QuarantinedWhileEnding(_)) => stopped,
        },
        Owner::Open {
            standing: _,
            wake_up: OwnerWakeUp::NotArmed,
        }
        | Owner::Ended(_) => {
            return state.owner_gives(StepAnswer::OwnerSleeps, state.owner, state.step)
        }
    };
    state.owner_gives(
        StepAnswer::OwnerIsQuarantined,
        Owner::asleep(to),
        state.step,
    )
}
