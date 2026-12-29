//! The table of a run that moves to another version of its workflow
//! (`move_to_version`).
//!
//! A move is a request: the next wake-up that runs the code replays the record with
//! the code of the new version, and then the run has that version. So a wake-up is
//! for one version, and a move that comes after its claim or its begin changes the
//! version that the run needs. The other tables have no such state.
//!
//! The workflow of the walk has two versions. A move names the one that the run does
//! not have, or the one that it has. A run with a deadline keeps an entry while it is
//! quarantined, and that entry goes with the move too.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::limit_table::Deadline;
use super::run_starts::RunStart;
use super::run_table::RunAnswer;
use super::standing::{
    commanded, Command, Commanded, End, Ending, EndsAs, NothingChanged, RunningSteps, Standing,
};
use super::walk::Gives;

// ---------------------------------------------------------------------------
// The states
// ---------------------------------------------------------------------------

/// `perennial_workflow_runs.pending_version_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Move {
    NotAsked,
    /// The run is to move to the other version.
    Pending,
}

/// The entry of the run, and the version of the code that a held wake-up runs: the
/// one of the route on which it was claimed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum MoveEntry {
    Absent,
    Due,
    /// At the time limit of the open wait, or at the deadline when that comes first.
    Later,
    /// Claimed for the version that the run needs next.
    ClaimedForItsVersion,
    /// Claimed, and a move changed the version that the run needs since.
    ClaimedForAnotherVersion,
    /// Begun, with the code of the version that the run has.
    RunsItsCode,
    /// Begun, with the code of the version that the run was to move to.
    ReplaysTheOtherCode,
    /// Begun when the run entered its ending. It ran code of the run, so its crash does
    /// not count against the ending.
    BegunBeforeTheEnding,
}

/// The calls that the run recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Record {
    Empty,
    /// The last call is a wait for a signal, and it has no answer.
    OpenWait,
    /// Every call has its answer.
    Answered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct MovingRun {
    pub(super) standing: Standing,
    pub(super) entry: MoveEntry,
    pub(super) to_other: Move,
    pub(super) record: Record,
    pub(super) deadline: Deadline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum MoveState {
    Open(MovingRun),
    Ended(End),
}

// ---------------------------------------------------------------------------
// The events
// ---------------------------------------------------------------------------

/// The code of a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Code {
    /// It makes the recorded calls, then a new wait for a signal.
    WaitsAgain,
    /// It makes the recorded calls and returns.
    Returns,
    /// Its first call is not the recorded one. With an empty record it returns.
    Differs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MoveEvent {
    MoveToTheOtherVersion,
    MoveToItsOwnVersion,
    Command(Command),
    Signal,
    Claim,
    Begin,
    Turn(Code),
    Crash,
    CrashAtLimit,
    /// The deadline passes. The time limit of an open wait is still ahead.
    HourPasses,
}

pub(super) type Row = Gives<MoveState, RunAnswer>;

/// Every event of the machine.
pub(super) const MOVE_EVENTS: [MoveEvent; 15] = [
    MoveEvent::MoveToTheOtherVersion,
    MoveEvent::MoveToItsOwnVersion,
    MoveEvent::Command(Command::Pause),
    MoveEvent::Command(Command::Resume),
    MoveEvent::Command(Command::Unblock),
    MoveEvent::Command(Command::Cancel(RunningSteps::Stop)),
    MoveEvent::Signal,
    MoveEvent::Claim,
    MoveEvent::Begin,
    MoveEvent::Turn(Code::WaitsAgain),
    MoveEvent::Turn(Code::Returns),
    MoveEvent::Turn(Code::Differs),
    MoveEvent::Crash,
    MoveEvent::CrashAtLimit,
    MoveEvent::HourPasses,
];

/// How a run of the walk starts, with the state after the start.
pub(super) fn move_starts() -> Vec<(RunStart, MoveState)> {
    let started = |deadline| {
        MoveState::Open(MovingRun {
            standing: Standing::Active,
            entry: MoveEntry::Due,
            to_other: Move::NotAsked,
            record: Record::Empty,
            deadline,
        })
    };
    vec![
        (RunStart::Now, started(Deadline::NotSet)),
        (RunStart::NowWithADeadline, started(Deadline::Ahead)),
    ]
}

// ---------------------------------------------------------------------------
// The table
// ---------------------------------------------------------------------------

/// What `event` gives in `state`. Pure.
pub(super) fn move_table(state: MoveState, event: MoveEvent) -> Row {
    match state {
        MoveState::Open(run) => open_run(run, event),
        MoveState::Ended(_) => Gives {
            answer: ended_run(event),
            next: state,
        },
    }
}

const fn ended_run(event: MoveEvent) -> RunAnswer {
    match event {
        MoveEvent::MoveToTheOtherVersion
        | MoveEvent::MoveToItsOwnVersion
        | MoveEvent::Command(_) => RunAnswer::CommandRefused(NothingChanged::RunAlreadyEnded),
        MoveEvent::Signal => RunAnswer::SignalRunEnded,
        MoveEvent::Claim => RunAnswer::NothingDue,
        MoveEvent::Begin | MoveEvent::Turn(_) => RunAnswer::LostClaim,
        MoveEvent::Crash | MoveEvent::CrashAtLimit => RunAnswer::NothingToRelease,
        MoveEvent::HourPasses => RunAnswer::HourPassed,
    }
}

fn open_run(run: MovingRun, event: MoveEvent) -> Row {
    match event {
        MoveEvent::MoveToTheOtherVersion => asked_to_move(run, Move::Pending),
        MoveEvent::MoveToItsOwnVersion => asked_to_move(run, Move::NotAsked),
        MoveEvent::Command(command) => match commanded(run.standing, command) {
            Commanded::Applied(to) => {
                gives(RunAnswer::CommandApplied, run.with_standing(to).woken())
            }
            Commanded::Refused(answer) => gives(RunAnswer::CommandRefused(answer), run),
        },
        MoveEvent::Signal => given_signal(run),
        MoveEvent::Claim => match run.entry {
            MoveEntry::Due => gives(
                RunAnswer::Claimed,
                run.with_entry(MoveEntry::ClaimedForItsVersion),
            ),
            MoveEntry::Absent
            | MoveEntry::Later
            | MoveEntry::ClaimedForItsVersion
            | MoveEntry::ClaimedForAnotherVersion
            | MoveEntry::RunsItsCode
            | MoveEntry::ReplaysTheOtherCode
            | MoveEntry::BegunBeforeTheEnding => gives(RunAnswer::NothingDue, run),
        },
        MoveEvent::Begin => begin(run),
        MoveEvent::Turn(code) => match run.entry {
            MoveEntry::RunsItsCode
            | MoveEntry::ReplaysTheOtherCode
            | MoveEntry::BegunBeforeTheEnding => turn(run, code),
            MoveEntry::Absent
            | MoveEntry::Due
            | MoveEntry::Later
            | MoveEntry::ClaimedForItsVersion
            | MoveEntry::ClaimedForAnotherVersion => gives(RunAnswer::LostClaim, run),
        },
        MoveEvent::Crash => crash(run, CrashLimit::NotReached),
        MoveEvent::CrashAtLimit => crash(run, CrashLimit::Reached),
        MoveEvent::HourPasses => gives(RunAnswer::HourPassed, after_an_hour(run)),
    }
}

const fn gives(answer: RunAnswer, next: MovingRun) -> Row {
    Gives {
        answer,
        next: MoveState::Open(next),
    }
}

const fn ends(answer: RunAnswer, end: End) -> Row {
    Gives {
        answer,
        next: MoveState::Ended(end),
    }
}

impl MovingRun {
    const fn with_entry(self, entry: MoveEntry) -> Self {
        Self { entry, ..self }
    }

    const fn with_record(self, record: Record) -> Self {
        Self { record, ..self }
    }

    /// The run with the move `to_other`. A claim for the version that the run needed
    /// before is one for another version now, and the reverse.
    const fn with_move(self, to_other: Move) -> Self {
        let entry = match (self.to_other, to_other) {
            (Move::NotAsked, Move::NotAsked) | (Move::Pending, Move::Pending) => self.entry,
            (Move::NotAsked, Move::Pending) | (Move::Pending, Move::NotAsked) => match self.entry {
                MoveEntry::ClaimedForItsVersion => MoveEntry::ClaimedForAnotherVersion,
                MoveEntry::ClaimedForAnotherVersion => MoveEntry::ClaimedForItsVersion,
                entry @ (MoveEntry::Absent
                | MoveEntry::Due
                | MoveEntry::Later
                | MoveEntry::RunsItsCode
                | MoveEntry::ReplaysTheOtherCode
                | MoveEntry::BegunBeforeTheEnding) => entry,
            },
        };
        Self {
            entry,
            to_other,
            ..self
        }
    }

    /// An ending clears a move, because the run runs no code any more. It has no
    /// deadline: the run ends already. The wake-up that the run has then began before
    /// the ending.
    const fn with_standing(self, standing: Standing) -> Self {
        let entry = match (self.standing, standing, self.entry) {
            (
                Standing::Active
                | Standing::Paused(_)
                | Standing::Quarantined
                | Standing::QuarantinedWhilePaused(_),
                Standing::Ending(_),
                MoveEntry::RunsItsCode | MoveEntry::ReplaysTheOtherCode,
            ) => MoveEntry::BegunBeforeTheEnding,
            (_, _, entry) => entry,
        };
        let run = Self {
            standing,
            entry,
            ..self
        };
        match standing {
            Standing::Active
            | Standing::Paused(_)
            | Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_) => run,
            Standing::Ending(_) | Standing::QuarantinedWhileEnding(_) => Self {
                deadline: Deadline::NotSet,
                ..run
            }
            .with_move(Move::NotAsked),
        }
    }

    /// The run in the quarantine `standing`. It waits for nothing but its deadline.
    const fn quarantined(self, standing: Standing) -> Self {
        let run = self.with_standing(standing);
        let entry = match run.deadline {
            Deadline::NotSet => MoveEntry::Absent,
            Deadline::Ahead => MoveEntry::Later,
            Deadline::Passed => MoveEntry::Due,
        };
        run.with_entry(entry)
    }

    /// The run when a wake-up of it begins. A deadline that has passed ends it, also
    /// when it is quarantined.
    const fn at_its_deadline(self) -> Self {
        match self.deadline {
            Deadline::NotSet | Deadline::Ahead => self,
            Deadline::Passed => self.with_standing(Standing::Ending(Ending {
                to: EndsAs::Expired,
                running_steps: RunningSteps::Stop,
            })),
        }
    }

    /// The run after something that it must look at. A quarantined run waits for the
    /// command that lifts the quarantine.
    const fn woken(self) -> Self {
        match self.standing {
            Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_)
            | Standing::QuarantinedWhileEnding(_) => self,
            Standing::Active | Standing::Paused(_) | Standing::Ending(_) => match self.entry {
                MoveEntry::Absent | MoveEntry::Due | MoveEntry::Later => {
                    self.with_entry(MoveEntry::Due)
                }
                MoveEntry::ClaimedForItsVersion
                | MoveEntry::ClaimedForAnotherVersion
                | MoveEntry::RunsItsCode
                | MoveEntry::ReplaysTheOtherCode
                | MoveEntry::BegunBeforeTheEnding => self,
            },
        }
    }

    /// The run with the entry of a run that waits: at its deadline or at the time limit
    /// of its open wait. With neither it has none.
    const fn sleeps(self) -> Self {
        let entry = match (self.deadline, self.record) {
            (Deadline::Passed, _) => MoveEntry::Due,
            (Deadline::Ahead, _) | (Deadline::NotSet, Record::OpenWait) => MoveEntry::Later,
            (Deadline::NotSet, Record::Empty | Record::Answered) => MoveEntry::Absent,
        };
        self.with_entry(entry)
    }
}

/// A run takes a move until it ends, also while it is paused or quarantined. A move to
/// the version that the run has takes a pending one back.
fn asked_to_move(run: MovingRun, to_other: Move) -> Row {
    match run.standing {
        Standing::Active
        | Standing::Paused(_)
        | Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_) => {
            if run.to_other == to_other {
                let refused = NothingChanged::AlreadyInTargetState;
                return gives(RunAnswer::CommandRefused(refused), run);
            }
            let answer = match to_other {
                Move::Pending => RunAnswer::MoveRecorded,
                Move::NotAsked => RunAnswer::CommandApplied,
            };
            gives(answer, run.with_move(to_other).woken())
        }
        Standing::Ending(_) | Standing::QuarantinedWhileEnding(_) => gives(
            RunAnswer::CommandRefused(NothingChanged::NotAllowedInState),
            run,
        ),
    }
}

fn given_signal(run: MovingRun) -> Row {
    match run.standing {
        Standing::Active
        | Standing::Paused(_)
        | Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_) => match run.record {
            Record::OpenWait => gives(
                RunAnswer::SignalDelivered,
                run.with_record(Record::Answered).woken(),
            ),
            Record::Empty | Record::Answered => gives(RunAnswer::SignalBuffered, run.woken()),
        },
        Standing::Ending(_) | Standing::QuarantinedWhileEnding(_) => {
            gives(RunAnswer::SignalRunEnding, run)
        }
    }
}

/// A begun wake-up runs the code of the version for which it was claimed.
///
/// The claim of an active or a paused run for another version goes back to the workers
/// of the version that the run needs. In the other standings no code of the run runs,
/// so any claim begins.
fn begin(run: MovingRun) -> Row {
    let runs = match (run.entry, run.to_other) {
        (MoveEntry::Absent | MoveEntry::Due | MoveEntry::Later, _) => {
            return gives(RunAnswer::LostClaim, run)
        }
        (
            MoveEntry::RunsItsCode
            | MoveEntry::ReplaysTheOtherCode
            | MoveEntry::BegunBeforeTheEnding,
            _,
        ) => return gives(RunAnswer::AlreadyBegun, run),
        (MoveEntry::ClaimedForItsVersion, Move::Pending)
        | (MoveEntry::ClaimedForAnotherVersion, Move::NotAsked) => MoveEntry::ReplaysTheOtherCode,
        (MoveEntry::ClaimedForItsVersion, Move::NotAsked)
        | (MoveEntry::ClaimedForAnotherVersion, Move::Pending) => MoveEntry::RunsItsCode,
    };
    let is_for_another_version = run.entry == MoveEntry::ClaimedForAnotherVersion;
    match run.standing {
        Standing::Active | Standing::Paused(_) if is_for_another_version => gives(
            RunAnswer::ReleasedToItsVersion,
            run.with_entry(MoveEntry::Due),
        ),
        Standing::Active
        | Standing::Paused(_)
        | Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_)
        | Standing::Ending(_)
        | Standing::QuarantinedWhileEnding(_) => {
            gives(RunAnswer::Begun, run.at_its_deadline().with_entry(runs))
        }
    }
}

// --- the turn of a begun wake-up -------------------------------------------

fn turn(run: MovingRun, code: Code) -> Row {
    match run.standing {
        Standing::Active => match (run.entry, run.to_other) {
            (MoveEntry::ReplaysTheOtherCode, Move::Pending) => replay(run, code),
            // The move that the wake-up replays was taken back.
            (MoveEntry::ReplaysTheOtherCode, Move::NotAsked) => {
                gives(RunAnswer::MoveSuperseded, run.with_entry(MoveEntry::Due))
            }
            (
                MoveEntry::Absent
                | MoveEntry::Due
                | MoveEntry::Later
                | MoveEntry::ClaimedForItsVersion
                | MoveEntry::ClaimedForAnotherVersion
                | MoveEntry::RunsItsCode
                | MoveEntry::BegunBeforeTheEnding,
                Move::Pending | Move::NotAsked,
            ) => own_code(run, code),
        },
        // R34p: a paused run runs no code, so a move waits for the resume.
        Standing::Paused(_) => gives(RunAnswer::Suspended, run.sleeps()),
        Standing::Ending(ending) => {
            let answer = match ending.to.end() {
                End::Completed => RunAnswer::ReturnedCompleted,
                End::Failed | End::Expired => RunAnswer::ReturnedFailed,
                End::Cancelled => RunAnswer::ReturnedCancelled,
            };
            ends(answer, ending.to.end())
        }
        // The quarantine took the claim of its wake-up away.
        Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_)
        | Standing::QuarantinedWhileEnding(_) => gives(RunAnswer::LostClaim, run),
    }
}

/// The code of the version that the run has. A move that was recorded after the
/// begin makes the next wake-up due at once.
fn own_code(run: MovingRun, code: Code) -> Row {
    match (code, run.record) {
        (Code::WaitsAgain, _) | (Code::Returns, Record::OpenWait) => {
            gives(RunAnswer::Suspended, suspended(run))
        }
        (Code::Returns, Record::Empty | Record::Answered) | (Code::Differs, Record::Empty) => {
            ends(RunAnswer::ReturnedCompleted, End::Completed)
        }
        // X12p: the code of the run does not fit its record.
        (Code::Differs, Record::OpenWait | Record::Answered) => gives(
            RunAnswer::TurnQuarantined,
            run.quarantined(Standing::Quarantined),
        ),
    }
}

/// The run whose code stands at an open wait. A run whose deadline has passed starts
/// no wait any more: the next wake-up ends it.
fn suspended(run: MovingRun) -> MovingRun {
    match (run.deadline, run.to_other) {
        (Deadline::Passed, _) => run.with_entry(MoveEntry::Due),
        (Deadline::NotSet | Deadline::Ahead, Move::NotAsked) => {
            run.with_record(Record::OpenWait).sleeps()
        }
        (Deadline::NotSet | Deadline::Ahead, Move::Pending) => {
            run.with_record(Record::OpenWait).with_entry(MoveEntry::Due)
        }
    }
}

/// The code of the other version. When it fits the record, the run has that version
/// from then on, and the turn goes on with it. Else the run keeps its version and
/// its code runs next (P8-10).
fn replay(run: MovingRun, code: Code) -> Row {
    match (code, run.record) {
        (Code::Differs, Record::OpenWait | Record::Answered) => gives(
            RunAnswer::MoveRefused,
            run.with_move(Move::NotAsked).with_entry(MoveEntry::Due),
        ),
        (Code::WaitsAgain | Code::Returns, _) | (Code::Differs, Record::Empty) => {
            own_code(run.with_move(Move::NotAsked), code)
        }
    }
}

// --- the loss of a wake-up -------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CrashLimit {
    NotReached,
    Reached,
}

fn crash(run: MovingRun, limit: CrashLimit) -> Row {
    match (run.entry, limit) {
        (MoveEntry::Absent, _) => gives(RunAnswer::NothingToRelease, run),
        (MoveEntry::Due | MoveEntry::Later, _) => gives(RunAnswer::LostClaim, run),
        (
            MoveEntry::ClaimedForItsVersion
            | MoveEntry::ClaimedForAnotherVersion
            | MoveEntry::BegunBeforeTheEnding,
            _,
        )
        | (MoveEntry::RunsItsCode | MoveEntry::ReplaysTheOtherCode, CrashLimit::NotReached) => {
            gives(RunAnswer::Released, run.with_entry(MoveEntry::Due))
        }
        (MoveEntry::RunsItsCode | MoveEntry::ReplaysTheOtherCode, CrashLimit::Reached) => {
            let standing = match run.standing {
                Standing::Active => Standing::Quarantined,
                Standing::Paused(by) => Standing::QuarantinedWhilePaused(by),
                Standing::Ending(ending) => Standing::QuarantinedWhileEnding(ending),
                stopped @ (Standing::Quarantined
                | Standing::QuarantinedWhilePaused(_)
                | Standing::QuarantinedWhileEnding(_)) => stopped,
            };
            gives(RunAnswer::ReleaseQuarantined, run.quarantined(standing))
        }
    }
}

// --- the time --------------------------------------------------------------

const fn after_an_hour(run: MovingRun) -> MovingRun {
    match run.deadline {
        Deadline::NotSet | Deadline::Passed => run,
        Deadline::Ahead => {
            let entry = match run.entry {
                MoveEntry::Later => MoveEntry::Due,
                entry @ (MoveEntry::Absent
                | MoveEntry::Due
                | MoveEntry::ClaimedForItsVersion
                | MoveEntry::ClaimedForAnotherVersion
                | MoveEntry::RunsItsCode
                | MoveEntry::ReplaysTheOtherCode
                | MoveEntry::BegunBeforeTheEnding) => entry,
            };
            MovingRun {
                entry,
                deadline: Deadline::Passed,
                ..run
            }
        }
    }
}
