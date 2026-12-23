//! The table of a parent run and its one child run.
//!
//! Both are durable function runs. The child has the rules of `run_table`; the code of
//! the parent starts it and waits for it. This table has what goes from one run to the
//! other: the pause, the resume and the cancel of the parent, and the end of the child.
//! The child ends with its parent (`ChildAtParentEnd.CANCEL`).
//!
//! An event is a command on one of the two runs, or a whole wake-up of one of them: its
//! claim, its begin and its turn.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::run_table::{
    run_table, Body, Does, Entry, OpenRun, ParentCommand, RunAnswer, RunEvent, RunState, Timer,
    Told,
};
use super::standing::{
    commanded, Command, Commanded, End, Ending, EndsAs, NothingChanged, RunningSteps, Standing,
};
use super::walk::Gives;

// ---------------------------------------------------------------------------
// The states
// ---------------------------------------------------------------------------

/// The entry of the parent. The parent waits for no time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ParentWakeUp {
    NotArmed,
    Due,
}

/// The pause or the resume of the parent that no wake-up of it looked at yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ToPassOn {
    Nothing,
    /// The next wake-up tells the child how the parent stands then.
    HowItStands,
}

/// What the record of the parent says about the child.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ChildStep {
    Open,
    /// A wake-up of the parent recorded the end of the child.
    HasEnded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct OpenParent {
    pub(super) standing: Standing,
    pub(super) wake_up: ParentWakeUp,
    pub(super) to_pass_on: ToPassOn,
    pub(super) child_step: ChildStep,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Parent {
    Open(OpenParent),
    Ended(End),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Family {
    pub(super) parent: Parent,
    pub(super) child: RunState,
}

// ---------------------------------------------------------------------------
// The events
// ---------------------------------------------------------------------------

/// What the code of the parent does after it started the child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ParentCode {
    /// It waits for the child, and returns when the child has ended.
    AwaitsTheChild,
    /// It returns, also while the child is open.
    Returns,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FamilyEvent {
    OnParent(Command),
    ParentTurn(ParentCode),
    /// The next wake-up of the parent begins, and its process dies at the crash limit.
    ParentCrashes,
    OnChild(Command),
    ChildTurn(Does),
    ChildCrashes,
}

pub(super) type Row = Gives<Family, RunAnswer>;

/// Every event of the machine.
pub(super) const FAMILY_EVENTS: [FamilyEvent; 14] = [
    FamilyEvent::OnParent(Command::Pause),
    FamilyEvent::OnParent(Command::Resume),
    FamilyEvent::OnParent(Command::Cancel(RunningSteps::Stop)),
    FamilyEvent::OnParent(Command::Unblock),
    FamilyEvent::ParentTurn(ParentCode::AwaitsTheChild),
    FamilyEvent::ParentTurn(ParentCode::Returns),
    FamilyEvent::ParentCrashes,
    FamilyEvent::OnChild(Command::Pause),
    FamilyEvent::OnChild(Command::Resume),
    FamilyEvent::OnChild(Command::Cancel(RunningSteps::Stop)),
    FamilyEvent::OnChild(Command::Unblock),
    FamilyEvent::ChildTurn(Does::WaitForSignal),
    FamilyEvent::ChildTurn(Does::Return),
    FamilyEvent::ChildCrashes,
];

/// The one start of the walk: the first turn of the parent started the child.
pub(super) const FAMILY_START: Family = Family {
    parent: Parent::Open(OpenParent {
        standing: Standing::Active,
        wake_up: ParentWakeUp::NotArmed,
        to_pass_on: ToPassOn::Nothing,
        child_step: ChildStep::Open,
    }),
    child: RunState::Open(OpenRun {
        standing: Standing::Active,
        entry: Entry::Due,
        body: Body::GoesOn,
        timer: Timer::NotSet,
        told: Told::Nothing,
    }),
};

// ---------------------------------------------------------------------------
// The table
// ---------------------------------------------------------------------------

/// What `event` gives in `family`. Pure.
pub(super) fn family_table(family: Family, event: FamilyEvent) -> Row {
    match event {
        FamilyEvent::OnParent(command) => on_the_parent(family, command),
        FamilyEvent::ParentTurn(code) => parent_turn(family, code),
        FamilyEvent::ParentCrashes => parent_crashes(family),
        FamilyEvent::OnChild(command) => child_takes(family, &[RunEvent::Command(command)]),
        FamilyEvent::ChildTurn(does) => child_takes(
            family,
            &[RunEvent::Claim, RunEvent::Begin, RunEvent::Turn(does)],
        ),
        FamilyEvent::ChildCrashes => child_takes(
            family,
            &[RunEvent::Claim, RunEvent::Begin, RunEvent::CrashAtLimit],
        ),
    }
}

const fn unchanged(family: Family, answer: RunAnswer) -> Row {
    Gives {
        answer,
        next: family,
    }
}

const fn gives(answer: RunAnswer, parent: OpenParent, child: RunState) -> Row {
    Gives {
        answer,
        next: Family {
            parent: Parent::Open(parent),
            child,
        },
    }
}

impl OpenParent {
    /// An ending passes no pause and no resume on: the child gets the cancel.
    const fn with_standing(self, standing: Standing) -> Self {
        let to_pass_on = match standing {
            Standing::Active
            | Standing::Paused(_)
            | Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_) => self.to_pass_on,
            Standing::Ending(_) | Standing::QuarantinedWhileEnding(_) => ToPassOn::Nothing,
        };
        Self {
            standing,
            to_pass_on,
            ..self
        }
    }

    /// The parent after something that it must look at. A quarantined run waits for
    /// the command that lifts the quarantine.
    const fn woken(self) -> Self {
        let wake_up = match self.standing {
            Standing::Active | Standing::Paused(_) | Standing::Ending(_) => ParentWakeUp::Due,
            Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_)
            | Standing::QuarantinedWhileEnding(_) => self.wake_up,
        };
        Self { wake_up, ..self }
    }
}

// --- the child -------------------------------------------------------------

/// Sends `events` to the child, up to a claim that finds nothing due.
fn child_takes(family: Family, events: &[RunEvent]) -> Row {
    let mut taken = Gives {
        answer: RunAnswer::NothingDue,
        next: family.child,
    };
    for &event in events {
        taken = run_table(taken.next, event);
        if taken.answer == RunAnswer::NothingDue {
            break;
        }
    }
    Gives {
        answer: taken.answer,
        next: Family {
            parent: parent_of(family, taken.next),
            child: taken.next,
        },
    }
}

/// The parent after an event of the child. The end of the child wakes an open parent.
const fn parent_of(before: Family, child: RunState) -> Parent {
    match (before.parent, before.child, child) {
        (Parent::Open(parent), RunState::Open(_), RunState::Ended(_)) => {
            Parent::Open(parent.woken())
        }
        (parent, _, _) => parent,
    }
}

/// The child after a wake-up of its parent sent `command` (`child_cascade`).
fn told(child: RunState, command: ParentCommand) -> RunState {
    run_table(child, RunEvent::FromParent(command)).next
}

// --- the parent ------------------------------------------------------------

fn on_the_parent(family: Family, command: Command) -> Row {
    let parent = match family.parent {
        Parent::Open(parent) => parent,
        Parent::Ended(_) => {
            let refused = NothingChanged::RunAlreadyEnded;
            return unchanged(family, RunAnswer::CommandRefused(refused));
        }
    };
    let standing = match commanded(parent.standing, command) {
        Commanded::Applied(standing) => standing,
        Commanded::Refused(answer) => {
            return unchanged(family, RunAnswer::CommandRefused(answer));
        }
    };
    let to_pass_on = match command {
        Command::Pause | Command::Resume => ToPassOn::HowItStands,
        Command::Cancel(_)
        | Command::Fail(_)
        | Command::Unblock
        | Command::UnblockOfAnother
        | Command::MoveToOwnVersion => parent.to_pass_on,
    };
    let parent = OpenParent {
        to_pass_on,
        ..parent
    };
    let next = parent.with_standing(standing).woken();
    gives(RunAnswer::CommandApplied, next, family.child)
}

fn parent_crashes(family: Family) -> Row {
    let Some(parent) = due_parent(family) else {
        return unchanged(family, RunAnswer::NothingDue);
    };
    let standing = match parent.standing {
        Standing::Active => Standing::Quarantined,
        Standing::Paused(by) => Standing::QuarantinedWhilePaused(by),
        Standing::Ending(ending) => Standing::QuarantinedWhileEnding(ending),
        stopped @ (Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_)
        | Standing::QuarantinedWhileEnding(_)) => stopped,
    };
    let parent = OpenParent {
        wake_up: ParentWakeUp::NotArmed,
        ..parent
    };
    let next = parent.with_standing(standing);
    gives(RunAnswer::ReleaseQuarantined, next, family.child)
}

/// The parent, when a wake-up of it is due.
const fn due_parent(family: Family) -> Option<OpenParent> {
    match family.parent {
        Parent::Open(parent) => match parent.wake_up {
            ParentWakeUp::Due => Some(parent),
            ParentWakeUp::NotArmed => None,
        },
        Parent::Ended(_) => None,
    }
}

/// A whole wake-up of the parent. It first records the end of the child, or tells an
/// open child how the parent stands. Then the parent does what its standing says.
fn parent_turn(family: Family, code: ParentCode) -> Row {
    let Some(before) = due_parent(family) else {
        return unchanged(family, RunAnswer::NothingDue);
    };
    let child_step = match family.child {
        RunState::Open(_) => before.child_step,
        RunState::Ended(_) => ChildStep::HasEnded,
    };
    let child = match (before.to_pass_on, before.standing, child_step) {
        (ToPassOn::HowItStands, Standing::Active, ChildStep::Open) => {
            told(family.child, ParentCommand::Resume)
        }
        (ToPassOn::HowItStands, Standing::Paused(_), ChildStep::Open) => {
            told(family.child, ParentCommand::Pause)
        }
        (ToPassOn::Nothing | ToPassOn::HowItStands, _, ChildStep::Open | ChildStep::HasEnded) => {
            family.child
        }
    };
    let parent = OpenParent {
        wake_up: ParentWakeUp::NotArmed,
        to_pass_on: ToPassOn::Nothing,
        child_step,
        ..before
    };
    match parent.standing {
        Standing::Active => code_of_the_parent(parent, child, code),
        Standing::Paused(_) => gives(RunAnswer::Suspended, parent, child),
        Standing::Ending(ending) => drain(parent, child, ending),
        // No wake-up of such a parent is due.
        Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_)
        | Standing::QuarantinedWhileEnding(_) => unchanged(family, RunAnswer::NothingDue),
    }
}

/// D16p, X05p: a return with an open child cancels the child first, and the run ends
/// completed when the child has ended.
fn code_of_the_parent(parent: OpenParent, child: RunState, code: ParentCode) -> Row {
    match (parent.child_step, code) {
        (ChildStep::Open, ParentCode::AwaitsTheChild) => gives(RunAnswer::Suspended, parent, child),
        (ChildStep::Open, ParentCode::Returns) => {
            let ending = Ending {
                to: EndsAs::Completed,
                running_steps: RunningSteps::Stop,
            };
            let returned = parent.with_standing(Standing::Ending(ending));
            drain(returned, child, ending)
        }
        (ChildStep::HasEnded, ParentCode::AwaitsTheChild | ParentCode::Returns) => {
            ends(End::Completed, child)
        }
    }
}

/// R32p: each wake-up of an ending sends the cancel to the open child, and the run ends
/// when the child has ended.
fn drain(parent: OpenParent, child: RunState, ending: Ending) -> Row {
    match parent.child_step {
        ChildStep::Open => gives(
            RunAnswer::Draining,
            parent,
            told(child, ParentCommand::Cancel),
        ),
        ChildStep::HasEnded => ends(ending.to.end(), child),
    }
}

const fn ends(end: End, child: RunState) -> Row {
    let answer = match end {
        End::Completed => RunAnswer::ReturnedCompleted,
        End::Failed | End::Expired => RunAnswer::ReturnedFailed,
        End::Cancelled => RunAnswer::ReturnedCancelled,
    };
    Gives {
        answer,
        next: Family {
            parent: Parent::Ended(end),
            child,
        },
    }
}
