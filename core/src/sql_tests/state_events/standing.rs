//! How a workflow run stands, and what a command gives it: one rule for every
//! machine whose subject is a workflow run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// What an ending does with a step whose attempt runs (`ending_task_policy`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum RunningSteps {
    Finish,
    Stop,
}

/// The end that an ending run is to reach (`intended_end`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum EndsAs {
    /// The code of the run returned while a step was open.
    Completed,
    Failed,
    Cancelled,
    Expired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Ending {
    pub(super) to: EndsAs,
    pub(super) running_steps: RunningSteps,
}

/// Who paused a run (`pause_reason`). A resume of the parent ends a pause of the
/// parent only; a resume of the run itself ends both.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum PausedBy {
    /// A command on the run.
    Itself,
    /// The pause of the parent, which the run applied at a wake-up.
    Parent,
}

/// The state of an open run (`perennial_workflow_runs.state` 1 to 6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Standing {
    Active,
    Paused(PausedBy),
    Quarantined,
    QuarantinedWhilePaused(PausedBy),
    Ending(Ending),
    QuarantinedWhileEnding(Ending),
}

/// The state of an ended run (`perennial_workflow_runs.state` 7 to 10).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum End {
    Completed,
    Failed,
    Cancelled,
    Expired,
}

impl EndsAs {
    /// The end that a run in this ending reaches.
    pub(super) const fn end(self) -> End {
        match self {
            Self::Completed => End::Completed,
            Self::Failed => End::Failed,
            Self::Cancelled => End::Cancelled,
            Self::Expired => End::Expired,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Command {
    Pause,
    Resume,
    Cancel(RunningSteps),
    Fail(RunningSteps),
    /// Names the current quarantine of the run, when it has one.
    Unblock,
    /// Names a quarantine that the run does not have.
    UnblockOfAnother,
    /// Names the version that the run has.
    MoveToOwnVersion,
}

/// The commands of a walk.
pub(super) const COMMANDS: [Command; 9] = [
    Command::Pause,
    Command::Resume,
    Command::Cancel(RunningSteps::Finish),
    Command::Cancel(RunningSteps::Stop),
    Command::Fail(RunningSteps::Finish),
    Command::Fail(RunningSteps::Stop),
    Command::Unblock,
    Command::UnblockOfAnother,
    Command::MoveToOwnVersion,
];

/// The answer of a command that changes nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NothingChanged {
    AlreadyInTargetState,
    NotAllowedInState,
    NotQuarantined,
    QuarantineNotCurrent,
    /// Every command on an ended run (R31p, W3): the answer names the end, and
    /// never says "already in the target state".
    RunAlreadyEnded,
}

/// What a command does to an open run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Commanded {
    /// The run stands in this way from now on, and must look at it.
    Applied(Standing),
    Refused(NothingChanged),
}

/// What `command` gives for a run that stands as `standing` (R31p, R33p, R42p,
/// W3; `lifecycle::decide`). Pure.
pub(super) const fn commanded(standing: Standing, command: Command) -> Commanded {
    match command {
        Command::Pause => paused(standing),
        Command::Resume => resumed(standing),
        Command::Cancel(running_steps) => cancelled(standing, running_steps),
        Command::Fail(running_steps) => failed(standing, running_steps),
        Command::Unblock => unblocked(standing),
        Command::UnblockOfAnother => match standing {
            Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_)
            | Standing::QuarantinedWhileEnding(_) => {
                Commanded::Refused(NothingChanged::QuarantineNotCurrent)
            }
            Standing::Active | Standing::Paused(_) | Standing::Ending(_) => {
                Commanded::Refused(NothingChanged::NotQuarantined)
            }
        },
        Command::MoveToOwnVersion => match standing {
            Standing::Active
            | Standing::Paused(_)
            | Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_) => {
                Commanded::Refused(NothingChanged::AlreadyInTargetState)
            }
            Standing::Ending(_) | Standing::QuarantinedWhileEnding(_) => {
                Commanded::Refused(NothingChanged::NotAllowedInState)
            }
        },
    }
}

const fn paused(standing: Standing) -> Commanded {
    match standing {
        Standing::Active => Commanded::Applied(Standing::Paused(PausedBy::Itself)),
        Standing::Paused(_) => Commanded::Refused(NothingChanged::AlreadyInTargetState),
        Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_)
        | Standing::Ending(_)
        | Standing::QuarantinedWhileEnding(_) => {
            Commanded::Refused(NothingChanged::NotAllowedInState)
        }
    }
}

const fn resumed(standing: Standing) -> Commanded {
    match standing {
        Standing::Paused(_) => Commanded::Applied(Standing::Active),
        Standing::QuarantinedWhilePaused(_) => Commanded::Applied(Standing::Quarantined),
        Standing::Active => Commanded::Refused(NothingChanged::AlreadyInTargetState),
        Standing::Quarantined | Standing::Ending(_) | Standing::QuarantinedWhileEnding(_) => {
            Commanded::Refused(NothingChanged::NotAllowedInState)
        }
    }
}

const fn failed(standing: Standing, running_steps: RunningSteps) -> Commanded {
    match standing {
        Standing::Active
        | Standing::Paused(_)
        | Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_) => Commanded::Applied(Standing::Ending(Ending {
            to: EndsAs::Failed,
            running_steps,
        })),
        Standing::Ending(_) | Standing::QuarantinedWhileEnding(_) => {
            Commanded::Refused(NothingChanged::NotAllowedInState)
        }
    }
}

const fn unblocked(standing: Standing) -> Commanded {
    match standing {
        Standing::Quarantined => Commanded::Applied(Standing::Active),
        Standing::QuarantinedWhilePaused(by) => Commanded::Applied(Standing::Paused(by)),
        Standing::QuarantinedWhileEnding(ending) => Commanded::Applied(Standing::Ending(ending)),
        Standing::Active | Standing::Paused(_) | Standing::Ending(_) => {
            Commanded::Refused(NothingChanged::NotQuarantined)
        }
    }
}

/// A cancel applies in every open state. In an ending it can only widen what
/// happens with the running steps, and it lifts a quarantine.
const fn cancelled(standing: Standing, asked: RunningSteps) -> Commanded {
    match standing {
        Standing::Active
        | Standing::Paused(_)
        | Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_) => Commanded::Applied(Standing::Ending(Ending {
            to: EndsAs::Cancelled,
            running_steps: asked,
        })),
        Standing::Ending(ending) => match (ending.running_steps, asked) {
            (RunningSteps::Finish, RunningSteps::Stop) => {
                Commanded::Applied(Standing::Ending(widest(ending, asked)))
            }
            (RunningSteps::Finish, RunningSteps::Finish)
            | (RunningSteps::Stop, RunningSteps::Finish | RunningSteps::Stop) => {
                Commanded::Refused(NothingChanged::AlreadyInTargetState)
            }
        },
        Standing::QuarantinedWhileEnding(ending) => {
            Commanded::Applied(Standing::Ending(widest(ending, asked)))
        }
    }
}

/// `ending` with the wider of its own rule and `asked` for the running steps.
const fn widest(ending: Ending, asked: RunningSteps) -> Ending {
    let running_steps = match (ending.running_steps, asked) {
        (RunningSteps::Finish, RunningSteps::Finish) => RunningSteps::Finish,
        (RunningSteps::Finish | RunningSteps::Stop, RunningSteps::Stop)
        | (RunningSteps::Stop, RunningSteps::Finish) => RunningSteps::Stop,
    };
    Ending {
        running_steps,
        ..ending
    }
}
