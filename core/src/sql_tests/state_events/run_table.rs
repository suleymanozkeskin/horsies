//! The table of a durable function run: what each event gives in each state.
//!
//! A state has five facts: how the run stands, its entry in the wake-up queue,
//! what its body stands at, the time at which the engine ends it, and the command
//! of its parent that it did not apply yet. The findings that made this table
//! were in the combinations, so a rule that needs only one of them still names
//! the others.
//!
//! The body of a run in the walk does one call at a time ([`Does`]). It replays
//! the calls that it made before, and stops at the first one that has no answer.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::standing::{
    commanded, Command, Commanded, End, Ending, EndsAs, NothingChanged, PausedBy, RunningSteps,
    Standing,
};
use super::walk::Gives;

// ---------------------------------------------------------------------------
// The states
// ---------------------------------------------------------------------------

/// The entry of the run in `perennial_wake_up_queue`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Entry {
    /// The run has none.
    Absent,
    /// State 1, and its due time has come.
    Due,
    /// State 1, and its due time has not come.
    Later,
    /// State 2, and the wake-up has not begun.
    Claimed,
    /// State 2, and the wake-up has begun. When the run is ending, the wake-up
    /// began in the ending.
    Begun,
    /// State 2, and the wake-up had begun when the run entered its ending. It ran
    /// code of the run, so its crash does not count against the ending.
    BegunBeforeTheEnding,
}

/// The attempt of the step that the body waits for
/// (`perennial_attempt_queue.state` 1 to 5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum StepAttempt {
    /// A worker can claim it.
    Queued,
    /// It is the retry of a failed attempt, and its time has not come.
    RetriesLater,
    Running,
    /// Its run was stopped before it began. It is due when the run goes on.
    Parked,
    /// The same for a retry whose time has not come.
    ParkedRetriesLater,
    StopRequested,
}

/// What the body of the run stands at.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Body {
    /// Nothing holds it: the next turn goes on with the code.
    GoesOn,
    /// The run was started for a later time and had no wake-up yet.
    StartsLater,
    /// The time limit of the wait is far away: longer than each walk.
    WaitsForSignal,
    WaitsForTime,
    /// The first attempt of a step that the wake-up runs itself failed, and the time
    /// of its retry has not come.
    WaitsForRetry(OwnStep),
    /// A wait for a queued step has no time limit.
    WaitsForStep(StepAttempt),
}

/// What ends a run at a time, whatever its code does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum TimedEnd {
    /// The deadline of the run: it expires.
    Deadline,
    /// The end of the window that an end request gave: the run is cancelled.
    EndWindow,
}

/// When the engine ends the run. A run in its ending has none: it ends already.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Timer {
    /// No time ends the run.
    NotSet,
    Ahead(TimedEnd),
    /// Its time has come. The next wake-up that begins ends the run.
    Passed(TimedEnd),
}

/// The command of its parent that waits in the inbox of the run. The next turn of
/// the run applies it first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Told {
    Nothing,
    /// The last of its pauses and resumes is a pause.
    Pause,
    /// The last of its pauses and resumes is a resume.
    Resume,
    /// A cancel that asks the running steps to stop. It covers the others.
    Cancel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct OpenRun {
    pub(super) standing: Standing,
    pub(super) entry: Entry,
    pub(super) body: Body,
    pub(super) timer: Timer,
    pub(super) told: Told,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum RunState {
    Open(OpenRun),
    Ended(End),
}

// ---------------------------------------------------------------------------
// The events and their answers
// ---------------------------------------------------------------------------

/// A step that the wake-up runs itself. No worker claims it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum OwnStep {
    Inline,
    /// A step in a transaction of the database of Perennial.
    Database,
}

/// What the code of the body does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Does {
    WaitForSignal,
    Sleep,
    RunStep,
    /// Runs a step whose first attempt fails and whose second one, half an hour
    /// later, completes.
    RunFlakyStep(OwnStep),
    /// Starts the next segment of the record of the run.
    NewSegment,
    Yield,
    Return,
    ReturnError,
    Raise,
    /// Meets a stored record that it cannot read. This stops a paused and an ending
    /// run too.
    MeetsAnUnreadableRecord,
}

/// What a parent run sends to its open children.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ParentCommand {
    Pause,
    Resume,
    /// It asks the running steps to stop.
    Cancel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RunEvent {
    Command(Command),
    /// A wake-up of the parent delivers its command.
    FromParent(ParentCommand),
    /// `request_end` with a window that is shorter than an hour.
    EndRequest,
    /// A signal for the open wait of the body. When no wait is open, a signal
    /// that no wait of the body takes.
    Signal,
    Claim,
    /// The worker of the claim begins the wake-up.
    Begin,
    /// A worker whose claim is gone begins the wake-up.
    LateBegin,
    /// The begun wake-up runs the body.
    Turn(Does),
    /// The command comes while the body runs, before what the body does next.
    TurnMeets(Command, Does),
    /// A worker whose claim is gone runs the body and wants to return.
    LateTurn,
    /// The process of the wake-up dies, below the crash limit.
    Crash,
    /// The process of the wake-up dies, and the crash limit is reached.
    CrashAtLimit,
    /// No child process took the wake-up, so its worker gives it back.
    NoChildProcess,
    /// The engine of the begun wake-up stops at a database call that failed for a cause
    /// that can clear. The delay of the next try passes.
    DatabaseFails,
    /// The engine of the begun wake-up stops at a cause that stays, below the crash
    /// limit. The delay of the next try passes.
    EngineStops,
    /// The same at the crash limit.
    EngineStopsAtLimit,
    /// The worker that holds the wake-up and the running step is lost, and
    /// another worker takes its work back.
    WorkerLost,
    /// A worker claims the task of the step and begins it.
    StepBegins,
    /// The running attempt of the step completes.
    StepEnds,
    /// The running attempt of the step fails, and its policy names a retry half
    /// an hour later.
    StepFails,
    /// An hour passes, longer than each sleep, delay and timer of the walk.
    HourPasses,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RunAnswer {
    CommandApplied,
    CommandRefused(NothingChanged),
    EndRequestRecorded,
    EndRequestedBefore,
    /// The parent gets no answer.
    ParentServed,
    // The signals.
    SignalDelivered,
    SignalBuffered,
    SignalRunEnding,
    SignalRunEnded,
    // The claim and the begin.
    Claimed,
    NothingDue,
    Begun,
    AlreadyBegun,
    // A fence that no longer holds, for the begin and for the turn.
    LostClaim,
    /// The turn of a graph run that has ended names the end.
    FoundItEnded,
    // The move to another version (`move_table`).
    MoveRecorded,
    /// The code of the new version does not fit the record.
    MoveRefused,
    /// The move that a turn replayed was taken back.
    MoveSuperseded,
    /// The begin of a wake-up that was claimed for another version.
    ReleasedToItsVersion,
    // The turn.
    Suspended,
    Yielded,
    PausedAtCall,
    SegmentBegun,
    PausedAtNewSegment,
    Draining,
    ReturnedCompleted,
    /// The run ended failed or expired.
    ReturnedFailed,
    ReturnedCancelled,
    TurnQuarantined,
    // The release after a crash.
    Released,
    ReleaseQuarantined,
    NothingToRelease,
    /// The engine that stopped wrote the end of its wake-up, or found its claim gone.
    EngineSettled,
    WorkerReaped,
    // The step.
    StepBegun,
    StepParked,
    StepCancelled,
    StepEnded,
    StepRetries,
    StepLostClaim,
    NoStepDue,
    HourPassed,
}

pub(super) type Row = Gives<RunState, RunAnswer>;

/// What a body of the walk does.
pub(super) const DOES: [Does; 11] = [
    Does::WaitForSignal,
    Does::Sleep,
    Does::RunStep,
    Does::RunFlakyStep(OwnStep::Inline),
    Does::RunFlakyStep(OwnStep::Database),
    Does::NewSegment,
    Does::Yield,
    Does::Return,
    Does::ReturnError,
    Does::Raise,
    Does::MeetsAnUnreadableRecord,
];

// ---------------------------------------------------------------------------
// The table
// ---------------------------------------------------------------------------

/// What `event` gives in `state`. Pure.
pub(super) fn run_table(state: RunState, event: RunEvent) -> Row {
    match state {
        RunState::Open(run) => open_run(run, event),
        RunState::Ended(_) => Gives {
            answer: ended_run(event),
            next: state,
        },
    }
}

/// The answers of an ended run. Nothing changes it.
fn ended_run(event: RunEvent) -> RunAnswer {
    match event {
        RunEvent::Command(_) | RunEvent::EndRequest => {
            RunAnswer::CommandRefused(NothingChanged::RunAlreadyEnded)
        }
        RunEvent::FromParent(_) => RunAnswer::ParentServed,
        RunEvent::Signal => RunAnswer::SignalRunEnded,
        RunEvent::Claim => RunAnswer::NothingDue,
        RunEvent::Begin
        | RunEvent::LateBegin
        | RunEvent::Turn(_)
        | RunEvent::TurnMeets(..)
        | RunEvent::LateTurn => RunAnswer::LostClaim,
        // The end deleted the entry.
        RunEvent::Crash
        | RunEvent::CrashAtLimit
        | RunEvent::NoChildProcess
        | RunEvent::DatabaseFails
        | RunEvent::EngineStops => RunAnswer::NothingToRelease,
        RunEvent::EngineStopsAtLimit => RunAnswer::EngineSettled,
        RunEvent::WorkerLost => RunAnswer::WorkerReaped,
        RunEvent::StepBegins => RunAnswer::NoStepDue,
        RunEvent::StepEnds | RunEvent::StepFails => RunAnswer::StepLostClaim,
        RunEvent::HourPasses => RunAnswer::HourPassed,
    }
}

fn open_run(run: OpenRun, event: RunEvent) -> Row {
    match event {
        RunEvent::Command(command) => match commanded(run.standing, command) {
            Commanded::Applied(to) => {
                gives(RunAnswer::CommandApplied, run.with_standing(to).woken())
            }
            Commanded::Refused(answer) => gives(RunAnswer::CommandRefused(answer), run),
        },
        RunEvent::EndRequest => end_requested(run),
        RunEvent::FromParent(command) => gives(RunAnswer::ParentServed, told_to(run, command)),
        RunEvent::Signal => given_signal(run),
        RunEvent::Claim => match run.entry {
            Entry::Due => gives(RunAnswer::Claimed, run.with_entry(Entry::Claimed)),
            Entry::Absent
            | Entry::Later
            | Entry::Claimed
            | Entry::Begun
            | Entry::BegunBeforeTheEnding => gives(RunAnswer::NothingDue, run),
        },
        RunEvent::Begin => match run.entry {
            Entry::Claimed => gives(
                RunAnswer::Begun,
                run.at_its_timer().with_entry(Entry::Begun),
            ),
            Entry::Begun | Entry::BegunBeforeTheEnding => gives(RunAnswer::AlreadyBegun, run),
            Entry::Absent | Entry::Due | Entry::Later => gives(RunAnswer::LostClaim, run),
        },
        RunEvent::LateBegin | RunEvent::LateTurn => gives(RunAnswer::LostClaim, run),
        RunEvent::Turn(does) => match run.entry {
            Entry::Begun | Entry::BegunBeforeTheEnding => turn(run, does),
            Entry::Absent | Entry::Due | Entry::Later | Entry::Claimed => {
                gives(RunAnswer::LostClaim, run)
            }
        },
        RunEvent::TurnMeets(command, does) => match run.entry {
            Entry::Begun | Entry::BegunBeforeTheEnding => turn_that_meets(run, command, does),
            Entry::Absent | Entry::Due | Entry::Later | Entry::Claimed => {
                gives(RunAnswer::LostClaim, run)
            }
        },
        RunEvent::Crash => crash(run, CrashLimit::NotReached),
        RunEvent::CrashAtLimit => crash(run, CrashLimit::Reached),
        RunEvent::NoChildProcess => given_back(run),
        RunEvent::DatabaseFails | RunEvent::EngineStops => engine_fails(run),
        RunEvent::EngineStopsAtLimit => engine_stops_at_the_limit(run),
        RunEvent::WorkerLost => worker_lost(run),
        RunEvent::StepBegins => step_begins(run),
        RunEvent::StepEnds => step_ends(run),
        RunEvent::StepFails => step_fails(run),
        RunEvent::HourPasses => gives(RunAnswer::HourPassed, after_an_hour(run)),
    }
}

const fn gives(answer: RunAnswer, next: OpenRun) -> Row {
    Gives {
        answer,
        next: RunState::Open(next),
    }
}

const fn ends(answer: RunAnswer, end: End) -> Row {
    Gives {
        answer,
        next: RunState::Ended(end),
    }
}

/// The ending of a child whose parent cancels it.
const CANCELLED_BY_PARENT: Ending = Ending {
    to: EndsAs::Cancelled,
    running_steps: RunningSteps::Stop,
};

impl OpenRun {
    const fn with_entry(self, entry: Entry) -> Self {
        Self { entry, ..self }
    }

    const fn with_body(self, body: Body) -> Self {
        Self { body, ..self }
    }

    const fn with_told(self, told: Told) -> Self {
        Self { told, ..self }
    }

    /// A run that enters its ending has no timer any more, and the wake-up that it
    /// has began before the ending. Of what its parent told
    /// it, only a cancel that asks for more than the ending does is left.
    const fn with_standing(self, standing: Standing) -> Self {
        let (timer, told) = match standing {
            Standing::Active
            | Standing::Paused(_)
            | Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_) => (self.timer, self.told),
            Standing::Ending(ending) | Standing::QuarantinedWhileEnding(ending) => {
                let told = match (self.told, ending.running_steps) {
                    (Told::Cancel, RunningSteps::Finish) => Told::Cancel,
                    (Told::Cancel, RunningSteps::Stop)
                    | (
                        Told::Nothing | Told::Pause | Told::Resume,
                        RunningSteps::Finish | RunningSteps::Stop,
                    ) => Told::Nothing,
                };
                (Timer::NotSet, told)
            }
        };
        let entry = match (self.standing, standing, self.entry) {
            (
                Standing::Active
                | Standing::Paused(_)
                | Standing::Quarantined
                | Standing::QuarantinedWhilePaused(_),
                Standing::Ending(_),
                Entry::Begun,
            ) => Entry::BegunBeforeTheEnding,
            (_, _, entry) => entry,
        };
        Self {
            standing,
            entry,
            timer,
            told,
            ..self
        }
    }

    /// The run after a turn applied what its parent told it.
    const fn after_its_parent(self) -> Self {
        let standing = match (self.told, self.standing) {
            (Told::Pause, Standing::Active) => Standing::Paused(PausedBy::Parent),
            // A pause of the run itself stays until its own resume.
            (Told::Resume, Standing::Paused(PausedBy::Parent)) => Standing::Active,
            (Told::Cancel, Standing::Active | Standing::Paused(_)) => {
                Standing::Ending(CANCELLED_BY_PARENT)
            }
            (Told::Cancel, Standing::Ending(ending)) => Standing::Ending(Ending {
                running_steps: RunningSteps::Stop,
                ..ending
            }),
            (Told::Nothing | Told::Pause | Told::Resume | Told::Cancel, standing) => standing,
        };
        self.with_told(Told::Nothing).with_standing(standing)
    }

    /// The run with the entry of a run that waits for no time of its own: only
    /// its timer wakes it.
    const fn sleeps(self) -> Self {
        let entry = match self.timer {
            Timer::NotSet => Entry::Absent,
            Timer::Ahead(_) => Entry::Later,
            Timer::Passed(_) => Entry::Due,
        };
        self.with_entry(entry)
    }

    /// The run with the entry of a run whose body waits for a time that has not
    /// come.
    const fn sleeps_until_its_time(self) -> Self {
        let entry = match self.timer {
            Timer::NotSet | Timer::Ahead(_) => Entry::Later,
            Timer::Passed(_) => Entry::Due,
        };
        self.with_entry(entry)
    }

    /// The run when a wake-up of it begins. A timer whose time has come moves it
    /// to its ending, also when it is quarantined.
    const fn at_its_timer(self) -> Self {
        let to = match self.timer {
            Timer::NotSet | Timer::Ahead(_) => return self,
            Timer::Passed(TimedEnd::Deadline) => EndsAs::Expired,
            Timer::Passed(TimedEnd::EndWindow) => EndsAs::Cancelled,
        };
        let running_steps = RunningSteps::Stop;
        self.with_standing(Standing::Ending(Ending { to, running_steps }))
    }

    /// The run after something that it must look at: a command, a signal, the
    /// end of its step. Its wake-up is due now, or the one that a worker holds
    /// looks at it.
    ///
    /// A quarantined run is not woken: what comes waits for the command that
    /// lifts the quarantine. A run that starts later keeps its start time.
    const fn woken(self) -> Self {
        match self.standing {
            Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_)
            | Standing::QuarantinedWhileEnding(_) => self,
            Standing::Active | Standing::Paused(_) => match self.body {
                Body::StartsLater => self,
                Body::GoesOn
                | Body::WaitsForSignal
                | Body::WaitsForTime
                | Body::WaitsForRetry(_)
                | Body::WaitsForStep(_) => self.with_a_due_wake_up(),
            },
            Standing::Ending(_) => match self.body {
                // The ending does not wait for the start.
                Body::StartsLater => self.with_body(Body::GoesOn).with_a_due_wake_up(),
                Body::GoesOn
                | Body::WaitsForSignal
                | Body::WaitsForTime
                | Body::WaitsForRetry(_)
                | Body::WaitsForStep(_) => self.with_a_due_wake_up(),
            },
        }
    }

    const fn with_a_due_wake_up(self) -> Self {
        match self.entry {
            Entry::Absent | Entry::Due | Entry::Later => self.with_entry(Entry::Due),
            Entry::Claimed | Entry::Begun | Entry::BegunBeforeTheEnding => self,
        }
    }
}

// --- the commands of the parent (`child_cascade::delivery_of`) ----------------

/// The command waits in the inbox for the next turn, and wakes a run that can
/// have one. A cancel does more: it does not wait for the start, and it moves a
/// quarantined run to its ending at once.
const fn told_to(run: OpenRun, command: ParentCommand) -> OpenRun {
    match command {
        ParentCommand::Pause => told_to_change(run, Told::Pause),
        ParentCommand::Resume => told_to_change(run, Told::Resume),
        ParentCommand::Cancel => told_to_cancel(run),
    }
}

const fn told_to_change(run: OpenRun, change: Told) -> OpenRun {
    match run.standing {
        Standing::Active
        | Standing::Paused(_)
        | Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_) => {
            let told = match run.told {
                Told::Cancel => Told::Cancel,
                Told::Nothing | Told::Pause | Told::Resume => change,
            };
            run.with_told(told).woken()
        }
        Standing::Ending(_) | Standing::QuarantinedWhileEnding(_) => run,
    }
}

const fn told_to_cancel(run: OpenRun) -> OpenRun {
    match (run.told, run.standing) {
        (Told::Cancel, _) => run,
        (Told::Nothing | Told::Pause | Told::Resume, standing) => match standing {
            Standing::Active | Standing::Paused(_) => {
                let body = match run.body {
                    Body::StartsLater => Body::GoesOn,
                    body @ (Body::GoesOn
                    | Body::WaitsForSignal
                    | Body::WaitsForTime
                    | Body::WaitsForRetry(_)
                    | Body::WaitsForStep(_)) => body,
                };
                run.with_told(Told::Cancel)
                    .with_body(body)
                    .with_a_due_wake_up()
            }
            Standing::Quarantined | Standing::QuarantinedWhilePaused(_) => run
                .with_standing(Standing::Ending(CANCELLED_BY_PARENT))
                .woken(),
            Standing::Ending(ending) | Standing::QuarantinedWhileEnding(ending) => {
                match ending.running_steps {
                    RunningSteps::Finish => run.with_told(Told::Cancel).woken(),
                    RunningSteps::Stop => run,
                }
            }
        },
    }
}

// --- the end request (P8-7) and the signal (R37p) ----------------------------

/// Only an active run takes an end request. It gets the end of the window as its
/// timer, and looks at the request at its next wake-up.
fn end_requested(run: OpenRun) -> Row {
    match run.standing {
        Standing::Active => match run.timer {
            Timer::NotSet => gives(
                RunAnswer::EndRequestRecorded,
                OpenRun {
                    timer: Timer::Ahead(TimedEnd::EndWindow),
                    ..run
                }
                .woken(),
            ),
            Timer::Ahead(TimedEnd::EndWindow) | Timer::Passed(TimedEnd::EndWindow) => {
                gives(RunAnswer::EndRequestedBefore, run)
            }
            Timer::Ahead(TimedEnd::Deadline) | Timer::Passed(TimedEnd::Deadline) => {
                unreachable!("no walk sends an end request to a run with a deadline")
            }
        },
        Standing::Paused(_)
        | Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_)
        | Standing::Ending(_)
        | Standing::QuarantinedWhileEnding(_) => gives(
            RunAnswer::CommandRefused(NothingChanged::NotAllowedInState),
            run,
        ),
    }
}

/// Every open run that is not ending accepts a signal, and looks at it at its
/// next wake-up, also when no wait took it.
fn given_signal(run: OpenRun) -> Row {
    match run.standing {
        Standing::Active
        | Standing::Paused(_)
        | Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_) => match run.body {
            Body::WaitsForSignal => gives(
                RunAnswer::SignalDelivered,
                run.with_body(Body::GoesOn).woken(),
            ),
            Body::GoesOn
            | Body::StartsLater
            | Body::WaitsForTime
            | Body::WaitsForRetry(_)
            | Body::WaitsForStep(_) => gives(RunAnswer::SignalBuffered, run.woken()),
        },
        Standing::Ending(_) | Standing::QuarantinedWhileEnding(_) => {
            gives(RunAnswer::SignalRunEnding, run)
        }
    }
}

// --- the turn of a begun wake-up -------------------------------------------

/// A turn first applies what the parent told the run. Then the run does what its
/// standing says.
fn turn(run: OpenRun, does: Does) -> Row {
    let run = run.after_its_parent();
    match (run.standing, run.timer) {
        // The window closed while the wake-up was begun: the turn ends the run. A
        // deadline that passed then waits for the next begin.
        (Standing::Active | Standing::Paused(_), Timer::Passed(TimedEnd::EndWindow)) => {
            let ending = run.at_its_timer();
            match ending.standing {
                Standing::Ending(to) => drain(ending, to),
                Standing::Active
                | Standing::Paused(_)
                | Standing::Quarantined
                | Standing::QuarantinedWhilePaused(_)
                | Standing::QuarantinedWhileEnding(_) => {
                    unreachable!("a timer whose time has come moves the run to its ending")
                }
            }
        }
        (Standing::Active, Timer::NotSet | Timer::Ahead(_) | Timer::Passed(TimedEnd::Deadline)) => {
            active_turn(run, does)
        }
        (
            Standing::Paused(_),
            Timer::NotSet | Timer::Ahead(_) | Timer::Passed(TimedEnd::Deadline),
        ) => paused_turn(run),
        (Standing::Ending(ending), Timer::NotSet | Timer::Ahead(_) | Timer::Passed(_)) => {
            drain(run, ending)
        }
        // The quarantine took the claim of its wake-up away.
        (
            Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_)
            | Standing::QuarantinedWhileEnding(_),
            Timer::NotSet | Timer::Ahead(_) | Timer::Passed(_),
        ) => gives(RunAnswer::LostClaim, run),
    }
}

/// A body that stands at a call with no answer replays up to it and stops there
/// again.
fn active_turn(run: OpenRun, does: Does) -> Row {
    match run.body {
        Body::GoesOn => goes_on(run, does),
        // No wake-up of such a run is due before its start time.
        Body::StartsLater => gives(RunAnswer::LostClaim, run),
        Body::WaitsForSignal | Body::WaitsForTime | Body::WaitsForRetry(_) => {
            gives(RunAnswer::Suspended, run.sleeps_until_its_time())
        }
        Body::WaitsForStep(attempt) => gives(
            RunAnswer::Suspended,
            run.with_body(Body::WaitsForStep(unparked(attempt)))
                .sleeps(),
        ),
    }
}

/// The body of an active run goes on with its code.
fn goes_on(run: OpenRun, does: Does) -> Row {
    match does {
        Does::WaitForSignal => new_call(run, Body::WaitsForSignal),
        Does::Sleep => new_call(run, Body::WaitsForTime),
        Does::RunStep => new_call(run, Body::WaitsForStep(StepAttempt::Queued)),
        Does::RunFlakyStep(step) => new_call(run, Body::WaitsForRetry(step)),
        Does::NewSegment => gives(RunAnswer::SegmentBegun, run.with_entry(Entry::Due)),
        Does::Yield => gives(RunAnswer::Yielded, run.with_entry(Entry::Due)),
        Does::Return => ends(RunAnswer::ReturnedCompleted, End::Completed),
        Does::ReturnError => ends(RunAnswer::ReturnedFailed, End::Failed),
        // D34p: the run keeps what it recorded and waits for a command.
        Does::Raise | Does::MeetsAnUnreadableRecord => gives(
            RunAnswer::TurnQuarantined,
            run.with_standing(Standing::Quarantined).sleeps(),
        ),
    }
}

/// The body makes a call that starts work, and the turn suspends with the body at
/// `waits_at`. A run whose deadline has passed starts no work any more: the call
/// records nothing, and the next wake-up ends the run.
fn new_call(run: OpenRun, waits_at: Body) -> Row {
    let next = match run.timer {
        Timer::Passed(_) => run.with_entry(Entry::Due),
        Timer::NotSet | Timer::Ahead(_) => match waits_at {
            Body::GoesOn | Body::StartsLater | Body::WaitsForStep(_) => {
                run.with_body(waits_at).sleeps()
            }
            Body::WaitsForSignal | Body::WaitsForTime | Body::WaitsForRetry(_) => {
                run.with_body(waits_at).sleeps_until_its_time()
            }
        },
    };
    gives(RunAnswer::Suspended, next)
}

/// A paused run runs none of its code (R34p, R35p): its wake-up parks the step
/// that waits for a worker, and keeps the timer of a wait. The retry of a step that
/// the wake-up runs itself is code of the run, so its time wakes no paused run.
fn paused_turn(run: OpenRun) -> Row {
    let next = match run.body {
        Body::GoesOn | Body::WaitsForRetry(_) => run.sleeps(),
        Body::StartsLater | Body::WaitsForSignal | Body::WaitsForTime => {
            run.sleeps_until_its_time()
        }
        Body::WaitsForStep(attempt) => run.with_body(Body::WaitsForStep(parked(attempt))).sleeps(),
    };
    gives(RunAnswer::Suspended, next)
}

/// Only an attempt that no worker has can be parked.
const fn parked(attempt: StepAttempt) -> StepAttempt {
    match attempt {
        StepAttempt::Queued | StepAttempt::Parked => StepAttempt::Parked,
        StepAttempt::RetriesLater | StepAttempt::ParkedRetriesLater => {
            StepAttempt::ParkedRetriesLater
        }
        StepAttempt::Running => StepAttempt::Running,
        StepAttempt::StopRequested => StepAttempt::StopRequested,
    }
}

const fn unparked(attempt: StepAttempt) -> StepAttempt {
    match attempt {
        StepAttempt::Queued | StepAttempt::Parked => StepAttempt::Queued,
        StepAttempt::RetriesLater | StepAttempt::ParkedRetriesLater => StepAttempt::RetriesLater,
        StepAttempt::Running => StepAttempt::Running,
        StepAttempt::StopRequested => StepAttempt::StopRequested,
    }
}

/// An ending cancels what does not run and ends the run when nothing runs any
/// more. With [`RunningSteps::Stop`] it asks a running attempt to stop.
fn drain(run: OpenRun, ending: Ending) -> Row {
    let still_runs = |attempt| {
        gives(
            RunAnswer::Draining,
            run.with_entry(Entry::Absent)
                .with_body(Body::WaitsForStep(attempt)),
        )
    };
    match run.body {
        Body::GoesOn
        | Body::StartsLater
        | Body::WaitsForSignal
        | Body::WaitsForTime
        | Body::WaitsForRetry(_)
        | Body::WaitsForStep(
            StepAttempt::Queued
            | StepAttempt::RetriesLater
            | StepAttempt::Parked
            | StepAttempt::ParkedRetriesLater,
        ) => ends_as(ending),
        Body::WaitsForStep(StepAttempt::Running) => match ending.running_steps {
            RunningSteps::Finish => still_runs(StepAttempt::Running),
            RunningSteps::Stop => still_runs(StepAttempt::StopRequested),
        },
        Body::WaitsForStep(StepAttempt::StopRequested) => still_runs(StepAttempt::StopRequested),
    }
}

const fn ends_as(ending: Ending) -> Row {
    let answer = match ending.to {
        EndsAs::Completed => RunAnswer::ReturnedCompleted,
        EndsAs::Failed | EndsAs::Expired => RunAnswer::ReturnedFailed,
        EndsAs::Cancelled => RunAnswer::ReturnedCancelled,
    };
    ends(answer, ending.to.end())
}

/// The command comes when the body of the begun wake-up has started. What the
/// body does then meets the new state of the run.
fn turn_that_meets(run: OpenRun, command: Command, does: Does) -> Row {
    let run = run.after_its_parent();
    match run.standing {
        Standing::Active => {}
        // The body of such a run does not start, so the command does not come.
        Standing::Paused(_)
        | Standing::Ending(_)
        | Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_)
        | Standing::QuarantinedWhileEnding(_) => return turn(run, does),
    }
    match command {
        Command::Pause => paused_in_the_turn(run, does),
        Command::Cancel(running_steps) => {
            let to = EndsAs::Cancelled;
            let ending = Ending { to, running_steps };
            cancelled_in_the_turn(run.with_standing(Standing::Ending(ending)), ending, does)
        }
        Command::Resume
        | Command::Fail(_)
        | Command::Unblock
        | Command::UnblockOfAnother
        | Command::MoveToOwnVersion => turn(run, does),
    }
}

/// The first commit wins (R31p): the run ends cancelled, whatever its body does
/// next. The end of the body ends the run in this turn. A call that starts work
/// records nothing and suspends the turn, and the next wake-up ends the run.
fn cancelled_in_the_turn(run: OpenRun, ending: Ending, does: Does) -> Row {
    let wakes_again = run.with_entry(Entry::Due);
    match run.body {
        Body::GoesOn => match does {
            Does::Yield => gives(RunAnswer::Yielded, wakes_again),
            Does::WaitForSignal | Does::Sleep | Does::RunStep | Does::RunFlakyStep(_) => {
                gives(RunAnswer::Suspended, wakes_again)
            }
            Does::NewSegment | Does::Return | Does::ReturnError | Does::Raise => drain(run, ending),
            Does::MeetsAnUnreadableRecord => gives(
                RunAnswer::TurnQuarantined,
                run.with_standing(Standing::QuarantinedWhileEnding(ending))
                    .sleeps(),
            ),
        },
        Body::StartsLater => gives(RunAnswer::LostClaim, run),
        Body::WaitsForSignal | Body::WaitsForTime | Body::WaitsForRetry(_) => {
            gives(RunAnswer::Suspended, wakes_again)
        }
        Body::WaitsForStep(attempt) => gives(
            RunAnswer::Suspended,
            wakes_again.with_body(Body::WaitsForStep(unparked(attempt))),
        ),
    }
}

/// R34p: a call that starts new work stops the turn, and a call that resolves
/// goes through. The pause itself is looked at by the next wake-up.
fn paused_in_the_turn(run: OpenRun, does: Does) -> Row {
    let paused = run
        .with_standing(Standing::Paused(PausedBy::Itself))
        .with_entry(Entry::Due);
    match run.body {
        Body::GoesOn => match does {
            Does::WaitForSignal => {
                gives(RunAnswer::Suspended, paused.with_body(Body::WaitsForSignal))
            }
            Does::Sleep => gives(RunAnswer::Suspended, paused.with_body(Body::WaitsForTime)),
            Does::Yield => gives(RunAnswer::Yielded, paused),
            // Nothing of the step, of the segment or of the quarantine is written.
            Does::RunStep | Does::RunFlakyStep(_) | Does::Raise => {
                gives(RunAnswer::PausedAtCall, paused)
            }
            Does::NewSegment => gives(RunAnswer::PausedAtNewSegment, paused),
            Does::MeetsAnUnreadableRecord => gives(
                RunAnswer::TurnQuarantined,
                run.with_standing(Standing::QuarantinedWhilePaused(PausedBy::Itself))
                    .sleeps(),
            ),
            Does::Return => ends(RunAnswer::ReturnedCompleted, End::Completed),
            Does::ReturnError => ends(RunAnswer::ReturnedFailed, End::Failed),
        },
        Body::StartsLater => gives(RunAnswer::LostClaim, run),
        Body::WaitsForSignal | Body::WaitsForTime => gives(RunAnswer::Suspended, paused),
        // The next attempt of the step is new work.
        Body::WaitsForRetry(_) => gives(RunAnswer::PausedAtCall, paused),
        Body::WaitsForStep(attempt) => gives(
            RunAnswer::Suspended,
            paused.with_body(Body::WaitsForStep(unparked(attempt))),
        ),
    }
}

// --- the loss of a wake-up -------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CrashLimit {
    NotReached,
    Reached,
}

/// `perennial_release_wake_up` with a crash code: a begun wake-up counts, a
/// claimed one goes back. In an ending, only a wake-up that began in it counts.
fn crash(run: OpenRun, limit: CrashLimit) -> Row {
    let waits_again = run.with_entry(Entry::Due);
    match (run.entry, limit) {
        (Entry::Absent, CrashLimit::NotReached | CrashLimit::Reached) => {
            gives(RunAnswer::NothingToRelease, run)
        }
        (Entry::Due | Entry::Later, CrashLimit::NotReached | CrashLimit::Reached) => {
            gives(RunAnswer::LostClaim, run)
        }
        (
            Entry::Claimed | Entry::BegunBeforeTheEnding,
            CrashLimit::NotReached | CrashLimit::Reached,
        )
        | (Entry::Begun, CrashLimit::NotReached) => gives(RunAnswer::Released, waits_again),
        (Entry::Begun, CrashLimit::Reached) => gives(
            RunAnswer::ReleaseQuarantined,
            stopped_by_the_crash_limit(run),
        ),
    }
}

/// `perennial_release_unreached_wake_up`: the wake-up counts for nothing, and it is due
/// again.
fn given_back(run: OpenRun) -> Row {
    match run.entry {
        Entry::Absent => gives(RunAnswer::NothingToRelease, run),
        Entry::Due | Entry::Later => gives(RunAnswer::LostClaim, run),
        Entry::Claimed | Entry::Begun | Entry::BegunBeforeTheEnding => {
            gives(RunAnswer::Released, run.with_entry(Entry::Due))
        }
    }
}

/// `engine_failure`: the run is due again, also after many failures.
fn engine_fails(run: OpenRun) -> Row {
    match run.entry {
        Entry::Absent => gives(RunAnswer::NothingToRelease, run),
        Entry::Due | Entry::Later | Entry::Claimed => gives(RunAnswer::LostClaim, run),
        Entry::Begun | Entry::BegunBeforeTheEnding => {
            gives(RunAnswer::Released, run.with_entry(Entry::Due))
        }
    }
}

/// The run cannot go on, and the crash limit stops it. A wake-up that began before the
/// ending of its run does not count, so the ending wins: the run is due again.
fn engine_stops_at_the_limit(run: OpenRun) -> Row {
    match run.entry {
        Entry::Absent | Entry::Due | Entry::Later | Entry::Claimed => {
            gives(RunAnswer::EngineSettled, run)
        }
        Entry::Begun => gives(RunAnswer::EngineSettled, stopped_by_the_crash_limit(run)),
        Entry::BegunBeforeTheEnding => gives(RunAnswer::Released, run.with_entry(Entry::Due)),
    }
}

/// The run whose last wake-up crashed. A cancel of its parent that waited for that
/// wake-up ends the run all the same.
const fn stopped_by_the_crash_limit(run: OpenRun) -> OpenRun {
    let standing = match (run.standing, run.told) {
        (Standing::Active | Standing::Paused(_), Told::Cancel) => {
            return run
                .with_standing(Standing::Ending(CANCELLED_BY_PARENT))
                .with_entry(Entry::Due)
        }
        (Standing::Active, Told::Nothing | Told::Pause | Told::Resume) => Standing::Quarantined,
        (Standing::Paused(by), Told::Nothing | Told::Pause | Told::Resume) => {
            Standing::QuarantinedWhilePaused(by)
        }
        (Standing::Ending(ending), _) => Standing::QuarantinedWhileEnding(ending),
        (
            stopped @ (Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_)
            | Standing::QuarantinedWhileEnding(_)),
            _,
        ) => stopped,
    };
    run.with_standing(standing).sleeps()
}

/// The worker held the wake-up and the running attempt of the step. The policy of
/// the step names no retry for a lost worker, so the loss ends the step.
fn worker_lost(run: OpenRun) -> Row {
    let released = match run.entry {
        Entry::Claimed | Entry::Begun | Entry::BegunBeforeTheEnding => run.with_entry(Entry::Due),
        Entry::Absent | Entry::Due | Entry::Later => run,
    };
    let next = match run.body {
        Body::WaitsForStep(StepAttempt::Running | StepAttempt::StopRequested) => {
            released.with_body(Body::GoesOn).woken()
        }
        Body::WaitsForStep(
            StepAttempt::Queued
            | StepAttempt::RetriesLater
            | StepAttempt::Parked
            | StepAttempt::ParkedRetriesLater,
        )
        | Body::GoesOn
        | Body::StartsLater
        | Body::WaitsForSignal
        | Body::WaitsForTime
        | Body::WaitsForRetry(_) => released,
    };
    gives(RunAnswer::WorkerReaped, next)
}

// --- the step --------------------------------------------------------------

/// A begin looks at the run of its step (R35p): the attempt of a stopped run is
/// parked, and the one of an ending run is cancelled.
fn step_begins(run: OpenRun) -> Row {
    match run.body {
        Body::WaitsForStep(StepAttempt::Queued) => match run.standing {
            Standing::Active => gives(
                RunAnswer::StepBegun,
                run.with_body(Body::WaitsForStep(StepAttempt::Running)),
            ),
            Standing::Paused(_) | Standing::Quarantined | Standing::QuarantinedWhilePaused(_) => {
                gives(
                    RunAnswer::StepParked,
                    run.with_body(Body::WaitsForStep(StepAttempt::Parked)),
                )
            }
            Standing::Ending(_) | Standing::QuarantinedWhileEnding(_) => gives(
                RunAnswer::StepCancelled,
                run.with_body(Body::GoesOn).woken(),
            ),
        },
        Body::WaitsForStep(
            StepAttempt::RetriesLater
            | StepAttempt::Running
            | StepAttempt::Parked
            | StepAttempt::ParkedRetriesLater
            | StepAttempt::StopRequested,
        )
        | Body::GoesOn
        | Body::StartsLater
        | Body::WaitsForSignal
        | Body::WaitsForTime
        | Body::WaitsForRetry(_) => gives(RunAnswer::NoStepDue, run),
    }
}

fn step_ends(run: OpenRun) -> Row {
    match run.body {
        Body::WaitsForStep(StepAttempt::Running) => {
            gives(RunAnswer::StepEnded, run.with_body(Body::GoesOn).woken())
        }
        // The stop request decides the end: the step ends cancelled.
        Body::WaitsForStep(StepAttempt::StopRequested) => gives(
            RunAnswer::StepCancelled,
            run.with_body(Body::GoesOn).woken(),
        ),
        Body::WaitsForStep(
            StepAttempt::Queued
            | StepAttempt::RetriesLater
            | StepAttempt::Parked
            | StepAttempt::ParkedRetriesLater,
        )
        | Body::GoesOn
        | Body::StartsLater
        | Body::WaitsForSignal
        | Body::WaitsForTime
        | Body::WaitsForRetry(_) => gives(RunAnswer::StepLostClaim, run),
    }
}

/// The retry of a step does not wake its run. A stopped run gets the retry
/// parked, and an ending run gets none: the failure ends the step.
fn step_fails(run: OpenRun) -> Row {
    let retries = |attempt| {
        gives(
            RunAnswer::StepRetries,
            run.with_body(Body::WaitsForStep(attempt)),
        )
    };
    match run.body {
        Body::WaitsForStep(StepAttempt::Running) => match run.standing {
            Standing::Active => retries(StepAttempt::RetriesLater),
            Standing::Paused(_) | Standing::Quarantined | Standing::QuarantinedWhilePaused(_) => {
                retries(StepAttempt::ParkedRetriesLater)
            }
            Standing::Ending(_) | Standing::QuarantinedWhileEnding(_) => {
                gives(RunAnswer::StepEnded, run.with_body(Body::GoesOn).woken())
            }
        },
        Body::WaitsForStep(
            StepAttempt::StopRequested
            | StepAttempt::Queued
            | StepAttempt::RetriesLater
            | StepAttempt::Parked
            | StepAttempt::ParkedRetriesLater,
        )
        | Body::GoesOn
        | Body::StartsLater
        | Body::WaitsForSignal
        | Body::WaitsForTime
        | Body::WaitsForRetry(_) => step_ends(run),
    }
}

// --- the time --------------------------------------------------------------

/// The run after an hour. The time limit of the wait for a signal is the only one
/// that is still ahead.
const fn after_an_hour(run: OpenRun) -> OpenRun {
    let entry = match (run.entry, run.body, run.timer) {
        (Entry::Later, Body::WaitsForSignal, Timer::NotSet) => Entry::Later,
        (
            Entry::Later,
            Body::GoesOn
            | Body::StartsLater
            | Body::WaitsForSignal
            | Body::WaitsForTime
            | Body::WaitsForRetry(_)
            | Body::WaitsForStep(_),
            Timer::NotSet | Timer::Ahead(_) | Timer::Passed(_),
        ) => Entry::Due,
        (
            entry @ (Entry::Absent
            | Entry::Due
            | Entry::Claimed
            | Entry::Begun
            | Entry::BegunBeforeTheEnding),
            _,
            _,
        ) => entry,
    };
    let body = match run.body {
        Body::StartsLater | Body::WaitsForTime | Body::WaitsForRetry(_) => Body::GoesOn,
        Body::WaitsForStep(attempt) => Body::WaitsForStep(attempt_after_an_hour(attempt)),
        body @ (Body::GoesOn | Body::WaitsForSignal) => body,
    };
    let timer = match run.timer {
        Timer::Ahead(end) => Timer::Passed(end),
        timer @ (Timer::NotSet | Timer::Passed(_)) => timer,
    };
    OpenRun {
        entry,
        body,
        timer,
        ..run
    }
}

const fn attempt_after_an_hour(attempt: StepAttempt) -> StepAttempt {
    match attempt {
        StepAttempt::RetriesLater => StepAttempt::Queued,
        StepAttempt::ParkedRetriesLater => StepAttempt::Parked,
        attempt @ (StepAttempt::Queued
        | StepAttempt::Running
        | StepAttempt::Parked
        | StepAttempt::StopRequested) => attempt,
    }
}
