//! The table of a plain task run: where it stands, the events that can reach
//! it, and what each event gives in each state.
//!
//! The run has two attempts. It can start later, it can have a deadline before
//! its first attempt, and it can have a run limit of one place that another run
//! holds. Each function of the table names its rule: a promise id of
//! `spec/model/promises.toml`, or the server function that decides.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::walk::Gives;

/// The attempt that the run waits for, runs, or ended with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Attempt {
    /// The first of two.
    First,
    /// The second of two. A worker wrote the failure of the first one.
    LastAfterFailure,
    /// The second of two. The worker of the first one died with it.
    LastAfterLoss,
}

/// The deadline before the first attempt, as it stands for a run that waits. A
/// running first attempt keeps it for the case that no child process took the
/// attempt: the run waits again then, and the deadline applies again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Deadline {
    /// The run was sent with none, or it is past its first attempt.
    NotSet,
    Ahead,
    Passed,
    /// The body of the first attempt ran, and its worker gave it back at a
    /// drain. The attempt began, so the deadline applies no more.
    Cleared,
}

/// Where a run stands in the queue while no attempt of it runs. The numbers are
/// the states of `perennial_attempt_queue`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Place {
    /// Waiting (1), and due.
    Due,
    /// Waiting (1), and due later: a delayed send, a retry, or a claim that went
    /// back with a delay.
    DueLater,
    /// Claimed (2), under a lease that is live.
    Claimed,
    /// Claimed (2). The lease has ended, and no pass has seen it yet.
    ClaimExpired,
    /// In the wait line of its limit (6).
    InLine,
    /// A delayed run with a limit (7), before its due time.
    ArrivesLater,
    /// A delayed run with a limit (7), after its due time.
    Arrives,
}

/// Whether the attempt that runs was asked to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Stop {
    /// Begun (3).
    NotRequested,
    /// Stop requested (5).
    Requested,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum HowEnded {
    Completed,
    /// The body failed, and no retry was left or asked for.
    Failed,
    /// The worker died with the last attempt.
    LostWithWorker,
    /// The cancel came while no attempt ran.
    CancelledUnbegun,
    /// A worker wrote the end of an attempt that was asked to stop.
    CancelledAfterStop,
    /// The worker died with an attempt that was asked to stop.
    CancelledAfterLoss,
    /// The deadline passed before the first attempt.
    ExpiredBeforeAttempt,
    /// The deadline passed in the wait line of the limit.
    ExpiredInLine,
}

/// The other run of the limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum OtherRun {
    /// The task has no run limit.
    NoLimit,
    /// It runs and holds the one place.
    HoldsThePlace,
    /// It has ended: the place is free, or this run holds it.
    HasEnded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum TaskAt {
    Waits { place: Place, deadline: Deadline },
    Runs { stop: Stop, deadline: Deadline },
    Ended(HowEnded),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct TaskState {
    pub(super) at: TaskAt,
    pub(super) attempt: Attempt,
    pub(super) other: OtherRun,
}

/// What the body of an attempt gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EndOfBody {
    Completes,
    /// It fails with a code that the retry policy does not name. A body that
    /// was asked to stop fails with its stop.
    Fails,
    /// It fails with a code that the retry policy names.
    FailsForNow,
}

/// How a worker gives an attempt back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Release {
    /// The worker has no body for the task: the claim goes back, due later.
    NoBody,
    /// The seats of the route do not run the body: the claim goes back to the
    /// isolated route of its queue.
    ToIsolatedRoute,
    /// No child process took the attempt, which is claimed or begun.
    Unreached,
    /// As [`Self::Unreached`], due later.
    UnreachedDueLater,
    /// The body returned at the drain of the worker.
    AtDrain,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Canceller {
    Operator,
    AnotherRun,
}

/// What reaches the run. An event of a worker uses the claim that the worker
/// holds. A worker with no claim uses the one that it lost last. An end is the
/// exception: a worker with no claim sends the end that it wrote last once
/// more, when it wrote one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TaskEvent {
    Claim,
    Begin,
    End(EndOfBody),
    Release(Release),
    RenewLease,
    /// The worker is declared dead, and the recovery takes its work back.
    WorkerDies,
    /// A begin with a claim that the worker lost before.
    LateBegin,
    /// An end with a claim that the worker lost before.
    LateEnd,
    /// A release with a claim that the worker lost before.
    LateRelease,
    Cancel(Canceller),
    /// A cancel that a running body refuses.
    CancelIfNotRunning,
    /// Longer than the lease of a claim.
    TwoMinutesPass,
    /// Longer than a lease and a delay.
    TwentyMinutesPass,
    /// Longer than a lease, a delay and a deadline.
    ADayPasses,
    LeasePass,
    DeadlinePass,
    ArrivalPass,
    /// The other run of the limit ends.
    OtherRunEnds,
}

/// The run limit of the task of one walk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LimitOfTask {
    NoLimit,
    /// One place for all runs of the task. A run that finds it taken waits.
    OnePlace,
}

/// Every event that can reach a run of a task with `limit`. Pure.
pub(super) fn task_events(limit: LimitOfTask) -> Vec<TaskEvent> {
    let mut events = vec![
        TaskEvent::Claim,
        TaskEvent::Begin,
        TaskEvent::End(EndOfBody::Completes),
        TaskEvent::End(EndOfBody::Fails),
        TaskEvent::End(EndOfBody::FailsForNow),
        TaskEvent::Release(Release::NoBody),
        TaskEvent::Release(Release::ToIsolatedRoute),
        TaskEvent::Release(Release::Unreached),
        TaskEvent::Release(Release::UnreachedDueLater),
        TaskEvent::Release(Release::AtDrain),
        TaskEvent::RenewLease,
        TaskEvent::WorkerDies,
        TaskEvent::LateBegin,
        TaskEvent::LateEnd,
        TaskEvent::LateRelease,
        TaskEvent::Cancel(Canceller::Operator),
        TaskEvent::Cancel(Canceller::AnotherRun),
        TaskEvent::CancelIfNotRunning,
        TaskEvent::TwoMinutesPass,
        TaskEvent::TwentyMinutesPass,
        TaskEvent::ADayPasses,
        TaskEvent::LeasePass,
        TaskEvent::DeadlinePass,
        TaskEvent::ArrivalPass,
    ];
    match limit {
        LimitOfTask::NoLimit => {}
        LimitOfTask::OnePlace => events.push(TaskEvent::OtherRunEnds),
    }
    events
}

/// What an event answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TaskAnswer {
    // A claim.
    Claimed,
    NothingDue,
    // A begin.
    Begun,
    AlreadyBegun,
    AlreadyBegunAndStopping,
    LeaseExpired,
    DeadlinePassed,
    // A begin of a step, by the state of the run that owns it.
    OwnerIsPaused,
    OwnerIsQuarantined,
    OwnerIsEnding,
    // An end.
    Applied,
    AppliedWithRetry,
    AlreadyApplied,
    /// The end that comes once more made a retry.
    AlreadyAppliedWithRetry,
    // A release.
    Released,
    StopIsRequested,
    TaskAbsent,
    // A call with a claim that is not the present one, or that does not fit the
    // state of the attempt.
    LostClaim,
    StateConflict,
    // A renewal.
    Renewed,
    NotRenewed,
    // The recovery of the work of a dead worker.
    ReapedAClaim,
    ReapedAnAttempt,
    ReapedNothing,
    // A cancel.
    Cancelled,
    StopRequested,
    AlreadyStopping,
    RefusedWhileRunning,
    /// Only the commands on its run reach a step.
    StepOfAWorkflowRun,
    // A begin or a cancel of a run that has ended.
    AlreadyEnded,
    // A pass, and the clock.
    PassTook,
    PassTookNothing,
    TimePassed,
    /// The event needs another run of the limit, and there is no limit.
    NoOtherRun,
}

pub(super) type Row = Gives<TaskState, TaskAnswer>;

/// What a worker holds of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Held {
    Nothing,
    /// A claimed attempt that has not begun.
    Claim {
        deadline: Deadline,
    },
    Attempt {
        stop: Stop,
        deadline: Deadline,
    },
    /// The run has ended.
    AnEnd,
}

impl TaskState {
    const fn stays(self, answer: TaskAnswer) -> Row {
        Row { answer, next: self }
    }

    const fn goes_to(self, answer: TaskAnswer, at: TaskAt) -> Row {
        Row {
            answer,
            next: Self { at, ..self },
        }
    }

    const fn waits_at(self, answer: TaskAnswer, place: Place, deadline: Deadline) -> Row {
        self.goes_to(answer, TaskAt::Waits { place, deadline })
    }

    const fn ends(self, answer: TaskAnswer, how: HowEnded) -> Row {
        self.goes_to(answer, TaskAt::Ended(how))
    }

    /// The run waits for its second attempt, which is due after a delay.
    const fn retries_later(self, answer: TaskAnswer, attempt: Attempt) -> Row {
        Row {
            answer,
            next: Self {
                at: TaskAt::Waits {
                    place: Place::DueLater,
                    deadline: Deadline::NotSet,
                },
                attempt,
                ..self
            },
        }
    }

    const fn held(self) -> Held {
        match self.at {
            TaskAt::Waits {
                place: Place::Claimed | Place::ClaimExpired,
                deadline,
            } => Held::Claim { deadline },
            TaskAt::Waits {
                place:
                    Place::Due | Place::DueLater | Place::InLine | Place::ArrivesLater | Place::Arrives,
                deadline: _,
            } => Held::Nothing,
            TaskAt::Runs { stop, deadline } => Held::Attempt { stop, deadline },
            TaskAt::Ended(_) => Held::AnEnd,
        }
    }
}

/// What `event` gives in `state`. Pure.
pub(super) fn task_table(state: TaskState, event: TaskEvent) -> Row {
    match event {
        TaskEvent::Claim => claim(state),
        TaskEvent::Begin => begin(state),
        TaskEvent::End(body) => end(state, body),
        TaskEvent::Release(release) => release_of(state, release),
        TaskEvent::RenewLease => renew_lease(state),
        TaskEvent::WorkerDies => worker_dies(state),
        TaskEvent::LateBegin => late_begin(state),
        TaskEvent::LateEnd => late_end(state),
        TaskEvent::LateRelease => late_release(state),
        TaskEvent::Cancel(Canceller::Operator | Canceller::AnotherRun) => cancel(state),
        TaskEvent::CancelIfNotRunning => cancel_if_not_running(state),
        TaskEvent::TwoMinutesPass => two_minutes_pass(state),
        TaskEvent::TwentyMinutesPass => twenty_minutes_pass(state),
        TaskEvent::ADayPasses => a_day_passes(state),
        TaskEvent::LeasePass => lease_pass(state),
        TaskEvent::DeadlinePass => deadline_pass(state),
        TaskEvent::ArrivalPass => arrival_pass(state),
        TaskEvent::OtherRunEnds => other_run_ends(state),
    }
}

/// C3: a claim takes a run that is due and whose deadline has not passed. An
/// attempt whose lease ended waits again after the lease pass (R8).
fn claim(state: TaskState) -> Row {
    match state.at {
        TaskAt::Waits {
            place: Place::Due,
            deadline: deadline @ (Deadline::NotSet | Deadline::Ahead | Deadline::Cleared),
        } => state.waits_at(TaskAnswer::Claimed, Place::Claimed, deadline),
        TaskAt::Waits {
            place: Place::Due,
            deadline: Deadline::Passed,
        }
        | TaskAt::Waits {
            place:
                Place::DueLater
                | Place::Claimed
                | Place::ClaimExpired
                | Place::InLine
                | Place::ArrivesLater
                | Place::Arrives,
            deadline: _,
        }
        | TaskAt::Runs { .. }
        | TaskAt::Ended(_) => state.stays(TaskAnswer::NothingDue),
    }
}

/// C7: an attempt begins only under the claim of its worker, before the end of
/// the lease and before the deadline. C11: a deadline that passed ends the run
/// with no attempt. The end of the lease is seen first: the run waits again, and
/// the deadline pass ends it.
fn begin(state: TaskState) -> Row {
    match state.at {
        TaskAt::Waits {
            place: Place::Claimed,
            deadline: deadline @ (Deadline::NotSet | Deadline::Ahead | Deadline::Cleared),
        } => state.goes_to(
            TaskAnswer::Begun,
            TaskAt::Runs {
                stop: Stop::NotRequested,
                deadline,
            },
        ),
        TaskAt::Waits {
            place: Place::Claimed,
            deadline: Deadline::Passed,
        } => state.ends(TaskAnswer::DeadlinePassed, HowEnded::ExpiredBeforeAttempt),
        TaskAt::Waits {
            place: Place::ClaimExpired,
            deadline,
        } => state.waits_at(TaskAnswer::LeaseExpired, Place::Due, deadline),
        TaskAt::Waits {
            place:
                Place::Due | Place::DueLater | Place::InLine | Place::ArrivesLater | Place::Arrives,
            deadline: _,
        } => state.stays(TaskAnswer::LostClaim),
        TaskAt::Runs {
            stop: Stop::NotRequested,
            deadline: _,
        } => state.stays(TaskAnswer::AlreadyBegun),
        TaskAt::Runs {
            stop: Stop::Requested,
            deadline: _,
        } => state.stays(TaskAnswer::AlreadyBegunAndStopping),
        TaskAt::Ended(_) => state.stays(TaskAnswer::AlreadyEnded),
    }
}

/// C9, C20: a claim that was lost begins nothing.
fn late_begin(state: TaskState) -> Row {
    match state.held() {
        Held::Nothing | Held::Claim { .. } | Held::Attempt { .. } => {
            state.stays(TaskAnswer::LostClaim)
        }
        Held::AnEnd => state.stays(TaskAnswer::AlreadyEnded),
    }
}

/// C20: a claim that was lost writes no end, whatever became of the run.
const fn late_end(state: TaskState) -> Row {
    state.stays(TaskAnswer::LostClaim)
}

/// R9: a claim that was lost gives nothing back, also when the run is claimed
/// again.
fn late_release(state: TaskState) -> Row {
    match state.held() {
        Held::Nothing | Held::Claim { .. } | Held::Attempt { .. } => {
            state.stays(TaskAnswer::LostClaim)
        }
        Held::AnEnd => state.stays(TaskAnswer::TaskAbsent),
    }
}

/// C16: an attempt that was asked to stop ends its run cancelled, whatever the
/// body gives. C17: an end is final. `perennial_end_task_run_batch` answers an end
/// that comes once more that it is applied.
fn end(state: TaskState, body: EndOfBody) -> Row {
    match state.held() {
        Held::Attempt {
            stop: Stop::NotRequested,
            deadline: _,
        } => end_of_a_running_body(state, body),
        Held::Attempt {
            stop: Stop::Requested,
            deadline: _,
        } => state.ends(TaskAnswer::Applied, HowEnded::CancelledAfterStop),
        Held::Claim { .. } => state.stays(TaskAnswer::StateConflict),
        Held::Nothing | Held::AnEnd => state.stays(end_with_no_claim(state)),
    }
}

/// R1: a failure is retried only when the retry policy names its code and an
/// attempt is left. R2: a retry keeps the limit place.
fn end_of_a_running_body(state: TaskState, body: EndOfBody) -> Row {
    match (body, state.attempt) {
        (EndOfBody::Completes, _) => state.ends(TaskAnswer::Applied, HowEnded::Completed),
        (EndOfBody::FailsForNow, Attempt::First) => {
            state.retries_later(TaskAnswer::AppliedWithRetry, Attempt::LastAfterFailure)
        }
        (EndOfBody::Fails, _)
        | (EndOfBody::FailsForNow, Attempt::LastAfterFailure | Attempt::LastAfterLoss) => {
            state.ends(TaskAnswer::Applied, HowEnded::Failed)
        }
    }
}

/// A worker with no claim sends the end that it wrote last once more, and it is
/// applied already. When it wrote none, it sends the end of a claim that it
/// lost, and C20 refuses it.
fn end_with_no_claim(state: TaskState) -> TaskAnswer {
    match (state.at, state.attempt) {
        (
            TaskAt::Ended(HowEnded::Completed | HowEnded::Failed | HowEnded::CancelledAfterStop),
            _,
        ) => TaskAnswer::AlreadyApplied,
        (_, Attempt::LastAfterFailure) => TaskAnswer::AlreadyAppliedWithRetry,
        (
            TaskAt::Waits { .. }
            | TaskAt::Runs { .. }
            | TaskAt::Ended(
                HowEnded::LostWithWorker
                | HowEnded::CancelledUnbegun
                | HowEnded::CancelledAfterLoss
                | HowEnded::ExpiredBeforeAttempt
                | HowEnded::ExpiredInLine,
            ),
            Attempt::First | Attempt::LastAfterLoss,
        ) => TaskAnswer::LostClaim,
    }
}

/// R8, R9: only the attempt of this claim waits again, with the same attempt
/// number. A claim keeps its deadline. An attempt that was asked to stop stays
/// with its worker, which owes its end.
fn release_of(state: TaskState, release: Release) -> Row {
    match state.held() {
        Held::Nothing => state.stays(TaskAnswer::LostClaim),
        Held::Claim { deadline } => match release {
            Release::ToIsolatedRoute | Release::Unreached => {
                state.waits_at(TaskAnswer::Released, Place::Due, deadline)
            }
            Release::NoBody | Release::UnreachedDueLater => {
                state.waits_at(TaskAnswer::Released, Place::DueLater, deadline)
            }
            Release::AtDrain => state.stays(TaskAnswer::StateConflict),
        },
        Held::Attempt {
            stop: Stop::NotRequested,
            deadline,
        } => release_of_a_begun_attempt(state, release, deadline),
        Held::Attempt {
            stop: Stop::Requested,
            deadline: _,
        } => match release {
            Release::NoBody | Release::ToIsolatedRoute => state.stays(TaskAnswer::StateConflict),
            Release::Unreached | Release::UnreachedDueLater | Release::AtDrain => {
                state.stays(TaskAnswer::StopIsRequested)
            }
        },
        Held::AnEnd => state.stays(TaskAnswer::TaskAbsent),
    }
}

/// `perennial_release_unreached_attempt`: no body ran, so the deadline before the
/// first attempt applies again. `perennial_release_begun_attempt`: the body ran,
/// so the deadline applies no more (C12), also when no child process takes the
/// next claim of the same attempt.
fn release_of_a_begun_attempt(state: TaskState, release: Release, deadline: Deadline) -> Row {
    match release {
        Release::NoBody | Release::ToIsolatedRoute => state.stays(TaskAnswer::StateConflict),
        Release::Unreached => state.waits_at(TaskAnswer::Released, Place::Due, deadline),
        Release::UnreachedDueLater => {
            state.waits_at(TaskAnswer::Released, Place::DueLater, deadline)
        }
        Release::AtDrain => {
            let deadline = match deadline {
                Deadline::NotSet => Deadline::NotSet,
                Deadline::Ahead | Deadline::Passed | Deadline::Cleared => Deadline::Cleared,
            };
            state.waits_at(TaskAnswer::Released, Place::Due, deadline)
        }
    }
}

/// `perennial_renew_attempt_leases`: a claim that nobody took back is renewed, also
/// after the end of its lease. A running attempt needs no renewal.
fn renew_lease(state: TaskState) -> Row {
    match state.held() {
        Held::Claim { deadline } => state.waits_at(TaskAnswer::Renewed, Place::Claimed, deadline),
        Held::Nothing | Held::Attempt { .. } | Held::AnEnd => state.stays(TaskAnswer::NotRenewed),
    }
}

/// R7: a claimed attempt of a dead worker waits again. R1: a running one is lost
/// with its worker. The retry policy names that code, so it is retried while an
/// attempt is left. C16: one that was asked to stop ends its run cancelled.
fn worker_dies(state: TaskState) -> Row {
    match (state.held(), state.attempt) {
        (Held::Claim { deadline }, _) => {
            state.waits_at(TaskAnswer::ReapedAClaim, Place::Due, deadline)
        }
        (
            Held::Attempt {
                stop: Stop::NotRequested,
                deadline: _,
            },
            Attempt::First,
        ) => state.retries_later(TaskAnswer::ReapedAnAttempt, Attempt::LastAfterLoss),
        (
            Held::Attempt {
                stop: Stop::NotRequested,
                deadline: _,
            },
            Attempt::LastAfterFailure | Attempt::LastAfterLoss,
        ) => state.ends(TaskAnswer::ReapedAnAttempt, HowEnded::LostWithWorker),
        (
            Held::Attempt {
                stop: Stop::Requested,
                deadline: _,
            },
            _,
        ) => state.ends(TaskAnswer::ReapedAnAttempt, HowEnded::CancelledAfterLoss),
        (Held::Nothing | Held::AnEnd, _) => state.stays(TaskAnswer::ReapedNothing),
    }
}

/// C15: a cancel ends a run that has not begun, with no attempt. C16: a running
/// body is asked to stop. An operator and another run get the same answers; the
/// stop and the end name who asked first.
fn cancel(state: TaskState) -> Row {
    match state.held() {
        Held::Nothing | Held::Claim { .. } => {
            state.ends(TaskAnswer::Cancelled, HowEnded::CancelledUnbegun)
        }
        Held::Attempt {
            stop: Stop::NotRequested,
            deadline,
        } => state.goes_to(
            TaskAnswer::StopRequested,
            TaskAt::Runs {
                stop: Stop::Requested,
                deadline,
            },
        ),
        Held::Attempt {
            stop: Stop::Requested,
            deadline: _,
        } => state.stays(TaskAnswer::AlreadyStopping),
        Held::AnEnd => state.stays(TaskAnswer::AlreadyEnded),
    }
}

/// C15 for a cancel whose scope is only a run that does not run: a running body
/// refuses it, also one that was asked to stop.
fn cancel_if_not_running(state: TaskState) -> Row {
    match state.held() {
        Held::Nothing | Held::Claim { .. } => {
            state.ends(TaskAnswer::Cancelled, HowEnded::CancelledUnbegun)
        }
        Held::Attempt { .. } => state.stays(TaskAnswer::RefusedWhileRunning),
        Held::AnEnd => state.stays(TaskAnswer::AlreadyEnded),
    }
}

/// The clock ends a lease. Every delay and every deadline is longer.
fn two_minutes_pass(state: TaskState) -> Row {
    match state.held() {
        Held::Claim { deadline } => {
            state.waits_at(TaskAnswer::TimePassed, Place::ClaimExpired, deadline)
        }
        Held::Nothing | Held::Attempt { .. } | Held::AnEnd => state.stays(TaskAnswer::TimePassed),
    }
}

/// The clock ends a lease and a delay. Every deadline is longer.
fn twenty_minutes_pass(state: TaskState) -> Row {
    match state.at {
        TaskAt::Waits { place, deadline } => {
            let place = match place {
                Place::Due | Place::DueLater => Place::Due,
                Place::Claimed | Place::ClaimExpired => Place::ClaimExpired,
                Place::ArrivesLater | Place::Arrives => Place::Arrives,
                Place::InLine => Place::InLine,
            };
            state.waits_at(TaskAnswer::TimePassed, place, deadline)
        }
        TaskAt::Runs { .. } | TaskAt::Ended(_) => state.stays(TaskAnswer::TimePassed),
    }
}

/// The clock ends a lease, a delay and a deadline.
fn a_day_passes(state: TaskState) -> Row {
    let after_the_delay = twenty_minutes_pass(state).next;
    let passed = |deadline: Deadline| match deadline {
        Deadline::Ahead | Deadline::Passed => Deadline::Passed,
        Deadline::NotSet | Deadline::Cleared => deadline,
    };
    let at = match after_the_delay.at {
        TaskAt::Waits { place, deadline } => TaskAt::Waits {
            place,
            deadline: passed(deadline),
        },
        TaskAt::Runs { stop, deadline } => TaskAt::Runs {
            stop,
            deadline: passed(deadline),
        },
        TaskAt::Ended(how) => TaskAt::Ended(how),
    };
    state.goes_to(TaskAnswer::TimePassed, at)
}

/// R8: a claimed attempt waits again at the end of its lease.
fn lease_pass(state: TaskState) -> Row {
    match state.at {
        TaskAt::Waits {
            place: Place::ClaimExpired,
            deadline,
        } => state.waits_at(TaskAnswer::PassTook, Place::Due, deadline),
        TaskAt::Waits {
            place:
                Place::Due
                | Place::DueLater
                | Place::Claimed
                | Place::InLine
                | Place::ArrivesLater
                | Place::Arrives,
            deadline: _,
        }
        | TaskAt::Runs { .. }
        | TaskAt::Ended(_) => state.stays(TaskAnswer::PassTookNothing),
    }
}

/// C11: a run whose deadline passed ends with no attempt, and its code says
/// where it waited. A claimed one ends at its begin, or after its claim went
/// back. C12: a running attempt has no deadline.
fn deadline_pass(state: TaskState) -> Row {
    match state.at {
        TaskAt::Waits {
            place: Place::InLine,
            deadline: Deadline::Passed,
        } => state.ends(TaskAnswer::PassTook, HowEnded::ExpiredInLine),
        TaskAt::Waits {
            place: Place::Due | Place::DueLater | Place::ArrivesLater | Place::Arrives,
            deadline: Deadline::Passed,
        } => state.ends(TaskAnswer::PassTook, HowEnded::ExpiredBeforeAttempt),
        TaskAt::Waits {
            place: _,
            deadline: Deadline::NotSet | Deadline::Ahead | Deadline::Cleared,
        }
        | TaskAt::Waits {
            place: Place::Claimed | Place::ClaimExpired,
            deadline: Deadline::Passed,
        }
        | TaskAt::Runs { .. }
        | TaskAt::Ended(_) => state.stays(TaskAnswer::PassTookNothing),
    }
}

/// R08p: a delayed run comes to its limit at its due time. It takes a free
/// place, or it joins the wait line.
fn arrival_pass(state: TaskState) -> Row {
    match state.at {
        TaskAt::Waits {
            place: Place::Arrives,
            deadline,
        } => {
            let place = match state.other {
                OtherRun::HoldsThePlace => Place::InLine,
                OtherRun::HasEnded | OtherRun::NoLimit => Place::Due,
            };
            state.waits_at(TaskAnswer::PassTook, place, deadline)
        }
        TaskAt::Waits {
            place:
                Place::Due
                | Place::DueLater
                | Place::Claimed
                | Place::ClaimExpired
                | Place::InLine
                | Place::ArrivesLater,
            deadline: _,
        }
        | TaskAt::Runs { .. }
        | TaskAt::Ended(_) => state.stays(TaskAnswer::PassTookNothing),
    }
}

/// R08p: the end of the holder gives the place to the first run of the wait
/// line, in the same transaction. The end of a holder that has ended comes once
/// more and changes nothing.
fn other_run_ends(state: TaskState) -> Row {
    let at = match (state.other, state.at) {
        (OtherRun::NoLimit, _) => return state.stays(TaskAnswer::NoOtherRun),
        (OtherRun::HasEnded, _) => return state.stays(TaskAnswer::AlreadyApplied),
        (
            OtherRun::HoldsThePlace,
            TaskAt::Waits {
                place: Place::InLine,
                deadline,
            },
        ) => TaskAt::Waits {
            place: Place::Due,
            deadline,
        },
        (
            OtherRun::HoldsThePlace,
            TaskAt::Waits {
                place:
                    Place::Due
                    | Place::DueLater
                    | Place::Claimed
                    | Place::ClaimExpired
                    | Place::ArrivesLater
                    | Place::Arrives,
                deadline: _,
            }
            | TaskAt::Runs { .. }
            | TaskAt::Ended(_),
        ) => state.at,
    };
    Row {
        answer: TaskAnswer::Applied,
        next: TaskState {
            at,
            other: OtherRun::HasEnded,
            ..state
        },
    }
}
