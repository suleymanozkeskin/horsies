//! The retry and the repair inside one call of the app, bounded by
//! `give_up_after`.
//!
//! [`dispatch_within_bound`] runs an operation like
//! [`dispatch`](crate::operations::dispatch) and, inside the bound of the
//! call:
//!
//! - retries a transient fault (it took no effect), as the same copy;
//! - retries a refusal of the database itself (read-only, a missing right) as
//!   the same copy too, when an earlier try may have written: the refusal says
//!   nothing about that try;
//! - repeats a write whose reply was lost, as the repeat copy of the same
//!   operation (same run id): the repeat finds the first call, or applies the
//!   same request now; a call whose key repairs it runs the copy that its
//!   operation names ([`CoreOperation::SAME_CALL_AGAIN_RUNS`]);
//! - makes the call again, as the first copy with the same run id, when a
//!   repeat proves that the first call did not commit.
//!
//! The connect of the client and the build of the operation come before the
//! first try, inside the same bound: a transient refusal of one of them runs
//! both again ([`BeforeFirstTry`]).
//!
//! After the bound a call that no try can have written answers its last
//! transient fault; a call that a try may have written answers
//! `OutcomeUnknown` with its text for a later `app.repeat`. A call whose
//! request names a lost call ([`CoreOperation::earlier_call`]) starts as a
//! call that a try may have written: a fault that stops it before it looks for
//! the lost call answers `OutcomeUnknown` with the same text
//! ([`beside_earlier_call`]). A refusal that comes after the look (a full run
//! limit, a missing registration) is the answer only when no first copy can commit any
//! more. A send that writes in one statement can still arrive after its repeat was refused:
//! then the answer is `OutcomeUnknown`, with the refusal in its reason ([`WhyUnknown`]). It
//! ends the call when the first copy may only arrive later, and the call repeats again
//! inside its bound while the first copy runs.
//! `OutcomeUnknowable` comes only from a repeat and ends the call at once. A
//! call that has no such refusal answers the `OutcomeUnknown` of its lost try,
//! and a later `app.repeat` of the text answers `OutcomeUnknowable`.
//!
//! What it does not do: it runs no caller-transaction call, no call of an
//! attempt and no call of a durable context (the commit of the caller and
//! the journal decide there). A crash of the test runtime ends the call as
//! it did before: it stands for a loss that outlasts the bound. A lost reply
//! that the test runtime arms is judged inside the repair: one lost reply
//! (`lose_next_reply`) is repaired like a real one, and a lost reply of every
//! try (`lose_reply_until_give_up`) lasts until the bound passes.
//!
//! A read has no lost reply: it retries a transient fault inside the bound.
//!
//! An outside wait ([`CoreOperation::outside_wait`]) keeps one deadline: its
//! own bound from the start of the call. Each try waits for what is left of it.
//! A wait can be longer than `give_up_after`, and it is a row of reads: the
//! bound counts from the first fault after the last good read, so one fault in
//! the middle of a long wait is tried again as one at its start.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::borrow::Cow;
use std::time::Duration;

use tokio::time::{sleep, Instant};

use crate::broker::good_reads::{GoodReads, LastGoodRead};
use crate::catalog::{CodeEnum, RetryCondition, TransientCode};
use crate::client::give_up::{jittered_pause, RepairCounts, RepairEvent, TimeLeft};
use crate::client::{Connected, FaultSeam, GiveUpAfter};
use crate::operations::caller::failure::perennial_database_fault;
use crate::operations::dispatch::{
    apply_losing_armed_reply, first_copy_of_a_clock_behind, new_build_asked_where_none_follows,
    settle, Applied, Dispatched, TryEnd,
};
use crate::operations::operation::{EarlierCall, OutsideWait, Tried, WaitTry};
use crate::operations::{
    sealed, CallCopy, CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture,
};
use crate::refusal::WhyUnknown;
use crate::refusal::{
    Failure, Refusal, RefusalCode, RefusalDetail, RefusalKind, RefusalSubject, SubjectTarget,
};

/// The detail of the answer of a call whose first try did not commit and whose
/// id window closed before the bound passed.
const FIRST_CALL_NOT_COMMITTED_DETAIL: &str =
    "the first call did not commit and the id range of its run is not open";

/// The detail of the answer of a call that did not settle the lost call that
/// its request names.
const EARLIER_CALL_LOST_DETAIL: &str = "the reply of the first call was lost";

/// Whether a try of the call may have committed a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteReach {
    /// No try can have written: every fault so far took no effect.
    NothingWritten,
    /// A try lost its reply, or the request names a lost call, and no repeat
    /// has settled it yet.
    MayHaveWritten,
}

/// What a failed try says about the next step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailureClass {
    /// A transient fault: it took no effect.
    Transient,
    /// A refusal of the database itself that only a change of the deployment
    /// clears. It took no effect, and it says nothing about an earlier try.
    DatabaseRefused,
    /// A write whose reply was lost: a repeat repairs it.
    LostReply,
    /// A call whose lost reply the same call repairs.
    LostReplyCallAgain,
    /// A repeat found no first call and the id window of its run closed.
    FirstCallNotCommitted,
    /// Any other answer: the call ends with it.
    Final,
}

/// The class of `failure`. Pure.
fn class_of(failure: &Failure) -> FailureClass {
    match failure {
        Failure::Defect(_) => FailureClass::Final,
        Failure::Refused { kind, .. } => class_of_kind(kind),
    }
}

fn class_of_kind(kind: &RefusalKind) -> FailureClass {
    if let RefusalKind::OutcomeUnknown {
        why: WhyUnknown::RepeatRefusedFirstMayArrive { .. },
        ..
    } = kind
    {
        return FailureClass::Final;
    }
    match kind.retry() {
        RetryCondition::Later => FailureClass::Transient,
        // A command, a schedule create and a schedule fire repeat inside the call by their command id.
        RetryCondition::OnlyAsRepeat | RetryCondition::SameCallReadsTheState => {
            FailureClass::LostReply
        }
        RetryCondition::SameCallAgain => FailureClass::LostReplyCallAgain,
        RetryCondition::Never => {
            match kind.code() == RefusalCode::RepeatRefusedFirstCallNotCommitted {
                true => FailureClass::FirstCallNotCommitted,
                false => FailureClass::Final,
            }
        }
        RetryCondition::AfterDeploymentChange => match perennial_database_fault(kind) {
            Some(_fault) => FailureClass::DatabaseRefused,
            None => FailureClass::Final,
        },
        RetryCondition::AfterCallChange
        | RetryCondition::AfterTargetStateChange
        | RetryCondition::ReconcileByIds
        | RetryCondition::AfterCallerTransactionRestart => FailureClass::Final,
    }
}

/// A failed try that the bound may still repair.
#[derive(Debug)]
pub(crate) struct Again {
    /// The copy that runs next.
    copy: CallCopy,
    /// Whether a try may have written.
    reach: WriteReach,
    /// The step that the next try is.
    event: RepairEvent,
    /// The failure of the try that ended: the answer if the bound passes with
    /// a transient fault and no write possible.
    held: Failure,
}

/// What one try says.
#[derive(Debug)]
pub(crate) enum Judged<A> {
    /// The call ends with this.
    Finished(Applied<A>),
    /// The call may run again inside the bound.
    Again(Again),
}

/// The judgement of a try that ran as `ran` with `reach` before it;
/// `called_again` is the copy of the operation that runs after a lost reply
/// that the same call repairs. Pure.
pub(crate) fn judge<A>(
    applied: Applied<A>,
    ran: CallCopy,
    reach: WriteReach,
    called_again: CallCopy,
) -> Judged<A> {
    let failure = match applied {
        Applied::Failed(failure) => failure,
        Applied::Answered(_) | Applied::Crashed(_) => return Judged::Finished(applied),
    };
    let again = |copy, reach, event, held| {
        Judged::Again(Again {
            copy,
            reach,
            event,
            held,
        })
    };
    match (class_of(&failure), ran, reach) {
        (FailureClass::Transient, _, _)
        | (FailureClass::DatabaseRefused, _, WriteReach::MayHaveWritten) => {
            again(ran, reach, RepairEvent::TransientRetried, failure)
        }
        (FailureClass::LostReply, _, _) => again(
            CallCopy::Repeat,
            WriteReach::MayHaveWritten,
            RepairEvent::LostReplyRepeated,
            failure,
        ),
        (FailureClass::LostReplyCallAgain, _, _) => again(
            called_again,
            WriteReach::MayHaveWritten,
            RepairEvent::LostReplyCalledAgain,
            failure,
        ),
        (FailureClass::FirstCallNotCommitted, CallCopy::Repeat, _) => again(
            CallCopy::First,
            WriteReach::NothingWritten,
            RepairEvent::FirstCallNotCommittedCalledAgain,
            failure,
        ),
        (FailureClass::FirstCallNotCommitted, CallCopy::First, _)
        | (FailureClass::DatabaseRefused, _, WriteReach::NothingWritten)
        | (FailureClass::Final, _, _) => Judged::Finished(Applied::Failed(failure)),
    }
}

/// The detail `lost` of a lost reply, with the fault that stopped the last try
/// after it. Pure.
fn detail_with_fault(
    lost: &str,
    fault: &RefusalKind,
    fault_detail: &RefusalDetail,
) -> RefusalDetail {
    RefusalDetail::new(&format!(
        "{lost}; the last try met {}: {}",
        fault.code().wire_value(),
        fault_detail.as_str()
    ))
}

/// The failure `lost` of a call that may have written, with the database fault
/// of its last try in the detail. A last try that ended in another way adds
/// nothing. Pure.
fn with_last_fault(lost: Failure, last: &Failure) -> Failure {
    match (lost, class_of(last), last) {
        (
            Failure::Refused {
                kind,
                detail,
                target,
            },
            FailureClass::Transient | FailureClass::DatabaseRefused,
            Failure::Refused {
                kind: fault,
                detail: fault_detail,
                ..
            },
        ) => Failure::Refused {
            detail: detail_with_fault(detail.as_str(), fault, fault_detail),
            kind,
            target,
        },
        (lost, _, _) => lost,
    }
}

/// The refusal `refusal` of a call whose request names the earlier call
/// `earlier`. A fault of the database stopped the call before it could look
/// for a lost call, so it says nothing about that call: the answer is
/// `OutcomeUnknown` with the text of the lost call, and the fault is in its
/// detail. Every other refusal is unchanged. Pure.
pub(crate) fn beside_earlier_call(refusal: Refusal, earlier: &EarlierCall) -> Refusal {
    match (earlier, class_of_kind(&refusal.kind)) {
        (
            EarlierCall::LostItsReply(lost_call),
            FailureClass::Transient | FailureClass::DatabaseRefused,
        ) => Refusal {
            kind: RefusalKind::OutcomeUnknown {
                why: WhyUnknown::ReplyLost,
                lost_call: lost_call.clone(),
            },
            detail: detail_with_fault(EARLIER_CALL_LOST_DETAIL, &refusal.kind, &refusal.detail),
            subject: refusal.subject,
        },
        (
            EarlierCall::LostItsReply(_),
            FailureClass::LostReply
            | FailureClass::LostReplyCallAgain
            | FailureClass::FirstCallNotCommitted
            | FailureClass::Final,
        )
        | (EarlierCall::NoneNamed, _) => refusal,
    }
}

/// What is known before the first try of a call: whether a write may have
/// happened, and the failure that a call with an unsettled lost call answers.
/// Pure.
fn before_the_first_try(earlier: EarlierCall) -> (WriteReach, Option<Failure>) {
    match earlier {
        EarlierCall::NoneNamed => (WriteReach::NothingWritten, None),
        EarlierCall::LostItsReply(lost_call) => (
            WriteReach::MayHaveWritten,
            Some(Failure::refused(
                RefusalKind::OutcomeUnknown {
                    lost_call,
                    why: WhyUnknown::ReplyLost,
                },
                EARLIER_CALL_LOST_DETAIL,
            )),
        ),
    }
}

/// The failure that a call answers when the bound passed while `again` was
/// next, and the event that records it. `lost` is the failure of the first
/// try that lost its reply, with the text for a repeat and the retry value of
/// its key; the call answers it when a write may have committed, with the
/// fault that stopped the last try in its detail. Pure.
fn given_up(again: Again, lost: Option<Failure>) -> (Failure, RepairEvent) {
    if first_copy_ran_at(&again.held) {
        return (again.held, RepairEvent::GaveUpOutcomeUnknown);
    }
    match (again.reach, lost) {
        (WriteReach::MayHaveWritten, Some(lost)) => (
            with_last_fault(lost, &again.held),
            RepairEvent::GaveUpOutcomeUnknown,
        ),
        // `MayHaveWritten` is set by a lost reply or by a lost call that the
        // request names, and the call keeps the failure of both.
        (WriteReach::MayHaveWritten, None) | (WriteReach::NothingWritten, _) => (
            nothing_written_failure(again),
            RepairEvent::GaveUpNothingWritten,
        ),
    }
}

/// Whether `last` is a repeat that was refused while the first copy ran: it says more than
/// the lost answer before it. Pure.
fn first_copy_ran_at(last: &Failure) -> bool {
    matches!(
        last,
        Failure::Refused {
            kind: RefusalKind::OutcomeUnknown {
                why: WhyUnknown::RepeatRefusedFirstStillRuns { .. },
                ..
            },
            ..
        }
    )
}

/// The failure of a call that no try wrote. The answer of a repeat that found
/// no first call is no answer of a first call: it becomes the transient
/// fault that the first copy meets in the same state (the id range of the new
/// run is not open). Pure.
fn nothing_written_failure(again: Again) -> Failure {
    match again.event {
        RepairEvent::FirstCallNotCommittedCalledAgain => Failure::refused(
            RefusalKind::Transient(TransientCode::IdRangeNotOpen),
            FIRST_CALL_NOT_COMMITTED_DETAIL,
        ),
        RepairEvent::TransientRetried
        | RepairEvent::LostReplyRepeated
        | RepairEvent::LostReplyCalledAgain
        | RepairEvent::GaveUpNothingWritten
        | RepairEvent::GaveUpOutcomeUnknown => again.held,
    }
}

/// The failure of the first try that lost its reply, after the step `again`:
/// a lost reply sets it, a repeat that proved that the first call did not
/// commit clears it, any other step keeps it. Pure.
fn lost_after(again: &Again, lost: Option<Failure>) -> Option<Failure> {
    match again.event {
        RepairEvent::LostReplyRepeated | RepairEvent::LostReplyCalledAgain => {
            lost.or_else(|| Some(again.held.clone()))
        }
        RepairEvent::FirstCallNotCommittedCalledAgain => None,
        RepairEvent::TransientRetried
        | RepairEvent::GaveUpNothingWritten
        | RepairEvent::GaveUpOutcomeUnknown => lost,
    }
}

/// The bound of one call, the moment the call started, and where its steps
/// are counted.
pub(crate) struct CallBound<'a> {
    pub bound: GiveUpAfter,
    pub started: Instant,
    pub counts: &'a RepairCounts,
}

impl CallBound<'_> {
    /// What is left of the bound now.
    fn time_left(&self) -> TimeLeft {
        self.bound.time_left(self.started.elapsed())
    }
}

/// The time of one call: how long its next step may take, by the bound of the
/// call, and by its own deadline when the call is an outside wait.
enum CallClock {
    /// The bound of the call holds every step.
    Work,
    /// An outside wait of the length `length`.
    Wait {
        length: Duration,
        good_reads: GoodReads,
        /// The first fault after the last good read; the start of the call
        /// while no read answered.
        faults_since: Instant,
        /// The last good read that `faults_since` is after.
        read_before_faults: LastGoodRead,
    },
}

impl CallClock {
    /// The clock of a call that started at `started`.
    fn of(wait: OutsideWait, started: Instant) -> Self {
        match wait {
            OutsideWait::NotAWait => Self::Work,
            OutsideWait::AtMost(length) => Self::Wait {
                length,
                good_reads: GoodReads::default(),
                faults_since: started,
                read_before_faults: LastGoodRead::None,
            },
        }
    }

    /// What is left for the call `within` after a try of it failed now.
    fn left_after_fault(&mut self, within: &CallBound<'_>) -> TimeLeft {
        let Self::Wait {
            length,
            good_reads,
            faults_since,
            read_before_faults,
        } = self
        else {
            return within.time_left();
        };
        let last_read = good_reads.last();
        if last_read != *read_before_faults {
            *read_before_faults = last_read;
            *faults_since = Instant::now();
        }
        let of_the_wait = length.saturating_sub(within.started.elapsed());
        match within.bound.time_left(faults_since.elapsed()) {
            TimeLeft::Left(left) if !of_the_wait.is_zero() => TimeLeft::Left(left.min(of_the_wait)),
            TimeLeft::Left(_) | TimeLeft::Passed => TimeLeft::Passed,
        }
    }
}

/// One try of `op` under the clock of its call.
#[derive(Clone)]
struct TryOf<O> {
    op: O,
    wait_try: TryKind,
}

/// How a try runs.
#[derive(Clone)]
enum TryKind {
    /// As the operation runs.
    Work,
    /// As one try of an outside wait.
    Wait(WaitTry),
}

impl<O: CoreOperation> TryOf<O> {
    /// The next try of `op` in the call `within`.
    fn next(op: O, clock: &CallClock, within: &CallBound<'_>) -> Self {
        let wait_try = match clock {
            CallClock::Work => TryKind::Work,
            CallClock::Wait {
                length, good_reads, ..
            } => TryKind::Wait(WaitTry {
                left: length.saturating_sub(within.started.elapsed()),
                good_reads: good_reads.clone(),
            }),
        };
        Self { op, wait_try }
    }
}

impl<O: CoreOperation> sealed::Sealed for TryOf<O> {}

impl<O: CoreOperation> CoreOperation for TryOf<O> {
    const CALL: CallName = O::CALL;
    const REFUSALS: &'static [RefusalCode] = O::REFUSALS;
    type Answer = O::Answer;
    const PROGRESS_WRITE_ANSWER: Option<fn() -> O::Answer> = O::PROGRESS_WRITE_ANSWER;
    const ANSWER_ON_NEVER_INSTALLED: Option<fn() -> O::Answer> = O::ANSWER_ON_NEVER_INSTALLED;
    const SAME_CALL_AGAIN_RUNS: CallCopy = O::SAME_CALL_AGAIN_RUNS;

    fn target(&self) -> SubjectTarget {
        self.op.target()
    }

    fn lost_reply(&self) -> LostReplyRepair {
        self.op.lost_reply()
    }

    fn earlier_call(&self) -> EarlierCall {
        self.op.earlier_call()
    }

    fn outside_wait(&self) -> OutsideWait {
        self.op.outside_wait()
    }

    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, O::Answer> {
        match self.wait_try {
            TryKind::Work => self.op.apply(on, mode),
            TryKind::Wait(wait_try) => self.op.apply_try_of_wait(on, mode, wait_try),
        }
    }

    /// A try of work asks its operation, which may ask for a new build. A try of
    /// an outside wait writes nothing and asks for none.
    fn apply_or_build_again<'a>(
        self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, Tried<O::Answer>> {
        match self.wait_try {
            TryKind::Work => self.op.apply_or_build_again(on, mode),
            TryKind::Wait(wait_try) => {
                let waited = self.op.apply_try_of_wait(on, mode, wait_try);
                Box::pin(async move { waited.await.map(Tried::Answered) })
            }
        }
    }
}

/// Waits `pause`, or ends early when the client closes. Answers whether the
/// call may go on.
async fn pause_unless_closed(on: &Connected, pause: Duration) -> bool {
    tokio::select! {
        () = sleep(pause) => true,
        () = on.calls().cancelled() => false,
    }
}

/// Counts and logs one step of the repair.
fn record_step(counts: &RepairCounts, event: RepairEvent, subject: &RefusalSubject, tries: u32) {
    counts.record(event);
    tracing::debug!(
        call = ?subject.call,
        target = ?subject.target,
        cause = event.cause(),
        tries,
        "Perennial call repair step"
    );
}

/// Runs `op` under `faults` and answers the final try.
///
/// Steps: apply; judge the try; when the call may run again and time is
/// left, count and log the step, pause with jitter and run the next copy
/// (the same copy for a fault of the database, the repeat copy for a lost
/// reply, the first copy again when a repeat proved that the first call did
/// not commit). When the bound passed, answer as the module doc says.
///
/// A try that asks for a new build ends the tries of this value
/// ([`TryEnd::BuildAgain`]): no try of it wrote, and none is left open.
pub(crate) async fn apply_within_bound<O: CoreOperation>(
    on: &Connected,
    op: O,
    mode: CallMode,
    faults: &FaultSeam,
    within: &CallBound<'_>,
) -> TryEnd<O::Answer> {
    let subject = RefusalSubject {
        call: O::CALL,
        target: op.target(),
    };
    let (mut reach, mut lost) = before_the_first_try(op.earlier_call());
    let mut copy = mode.copy;
    let mut tries: u32 = 0;
    let mut clock = CallClock::of(op.outside_wait(), within.started);
    loop {
        let run_mode = CallMode {
            origin: mode.origin,
            copy,
        };
        let next = TryOf::next(op.clone(), &clock, within);
        let applied = match apply_losing_armed_reply(on, next, run_mode, faults).await {
            TryEnd::BuildAgain => return new_build_after(copy, reach),
            TryEnd::Applied(applied) => {
                first_copy_of_a_clock_behind(applied, O::CALL, run_mode, &op.lost_reply())
            }
        };
        tries = tries.saturating_add(1);
        let again = match judge(applied, copy, reach, O::SAME_CALL_AGAIN_RUNS) {
            Judged::Finished(applied) => return TryEnd::Applied(applied),
            Judged::Again(again) => again,
        };
        lost = lost_after(&again, lost);
        let left = match clock.left_after_fault(within) {
            TimeLeft::Left(left) => left,
            TimeLeft::Passed => {
                return TryEnd::Applied(end_call(again, lost, within, &subject, tries))
            }
        };
        record_step(within.counts, again.event, &subject, tries);
        let pause = jittered_pause(tries - 1, left);
        if !pause_unless_closed(on, pause).await {
            return TryEnd::Applied(end_call(again, lost, within, &subject, tries));
        }
        copy = again.copy;
        reach = again.reach;
    }
}

/// The end of the tries of a value whose try, a copy `copy`, asked for a new
/// build, when the tries before it reached `reach`.
///
/// Only a try after which no copy of the value is written, or can be, asks. A
/// first copy asks when it wrote nothing, and no try before it may have
/// written. A repeat settles the tries before it: it asks only when it
/// found no first copy and none can commit any more. A first copy that asks
/// after a try that may have written is a defect, because the new value would
/// not find that copy.
fn new_build_after<A>(copy: CallCopy, reach: WriteReach) -> TryEnd<A> {
    match (copy, reach) {
        (CallCopy::First, WriteReach::NothingWritten)
        | (CallCopy::Repeat, WriteReach::NothingWritten | WriteReach::MayHaveWritten) => {
            TryEnd::BuildAgain
        }
        (CallCopy::First, WriteReach::MayHaveWritten) => new_build_asked_where_none_follows(),
    }
}

/// The answer of a call that stops with `again` still to run: counted,
/// logged and given as the failure of [`given_up`].
fn end_call<A>(
    again: Again,
    lost: Option<Failure>,
    within: &CallBound<'_>,
    subject: &RefusalSubject,
    tries: u32,
) -> Applied<A> {
    let (failure, event) = given_up(again, lost);
    record_step(within.counts, event, subject, tries);
    Applied::Failed(failure)
}

/// The refusals of a call that its caller asked for as `copy`. The caller of a
/// repeat learns also that the record of the first call is gone
/// (`OutcomeUnknowable`); no first copy gives that answer. Pure.
fn refusals_of_copy(
    copy: CallCopy,
    refusals: &'static [RefusalCode],
) -> Cow<'static, [RefusalCode]> {
    match copy {
        CallCopy::First => Cow::Borrowed(refusals),
        CallCopy::Repeat => Cow::Owned(
            refusals
                .iter()
                .copied()
                .chain([RefusalCode::OutcomeUnknowable])
                .collect(),
        ),
    }
}

/// The final try as the answer of a call that refuses with `allowed`: a repeat
/// that found that the outcome of the lost try cannot be known answers
/// `lost_kind`, the lost reply of that try, when the call has no
/// `OutcomeUnknowable`. Every other outcome is unchanged. Pure.
fn as_answer_of_the_call<A>(
    applied: Applied<A>,
    lost_kind: &RefusalKind,
    allowed: &[RefusalCode],
) -> Applied<A> {
    match applied {
        Applied::Failed(Failure::Refused {
            kind: RefusalKind::OutcomeUnknowable { .. },
            detail,
            target,
        }) if !allowed.contains(&RefusalCode::OutcomeUnknowable) => {
            Applied::Failed(Failure::Refused {
                kind: lost_kind.clone(),
                detail,
                target,
            })
        }
        other @ (Applied::Answered(_) | Applied::Crashed(_) | Applied::Failed(_)) => other,
    }
}

/// Runs `op` on `on` as [`dispatch`](crate::operations::dispatch) does, with
/// the retry and the repair inside `within`.
///
/// Errors: the refusal of the final try, as `dispatch` answers it; a call that
/// ran out of time answers as the module doc says.
///
/// The caller built `op` with no remembered option of the registry, so a try
/// that asks for a new build is the defect `NewBuildAskedWhereNoneFollows`. A
/// caller that can build again takes [`dispatch_within_bound_or_build_again`]:
/// every call of the app does, so only a test that dispatches a built
/// operation takes this form.
#[cfg(test)]
pub(crate) async fn dispatch_within_bound<O: CoreOperation>(
    on: &Connected,
    op: O,
    mode: CallMode,
    faults: &FaultSeam,
    within: &CallBound<'_>,
) -> Result<O::Answer, Refusal> {
    match dispatch_within_bound_or_build_again(on, op, mode, faults, within).await {
        Dispatched::Ended(answered) => answered,
        Dispatched::BuildAgain => new_build_asked_where_none_follows(),
    }
}

/// Runs `op` on `on` as [`dispatch_within_bound`] does, for a caller that can
/// build its operation again from its request.
///
/// [`Dispatched::BuildAgain`]: no try of `op` wrote, and none is left open; the
/// caller builds the operation with a read of the registry and dispatches that
/// value inside the same bound.
pub(crate) async fn dispatch_within_bound_or_build_again<O: CoreOperation>(
    on: &Connected,
    op: O,
    mode: CallMode,
    faults: &FaultSeam,
    within: &CallBound<'_>,
) -> Dispatched<O::Answer> {
    let subject = RefusalSubject {
        call: O::CALL,
        target: op.target(),
    };
    let lost_kind = crate::operations::dispatch::lost_reply_kind(&op.lost_reply());
    let refusals = refusals_of_copy(mode.copy, O::REFUSALS);
    let applied = match apply_within_bound(on, op, mode, faults, within).await {
        TryEnd::BuildAgain => return Dispatched::BuildAgain,
        TryEnd::Applied(applied) => as_answer_of_the_call(applied, &lost_kind, &refusals),
    };
    let answered = settle(
        applied,
        O::CALL,
        subject,
        lost_kind,
        &refusals,
        faults,
        O::PROGRESS_WRITE_ANSWER,
    )
    .await;
    Dispatched::Ended(answered)
}

/// The steps of a call before its first try: the connect of the client and the
/// build of the operation. They write nothing, so a transient refusal of one of
/// them took no effect, and the steps run again inside the bound of the call.
pub(crate) struct BeforeFirstTry<'a> {
    subject: &'a RefusalSubject,
    earlier: &'a EarlierCall,
    within: &'a CallBound<'a>,
    refusals: u32,
}

impl<'a> BeforeFirstTry<'a> {
    /// The steps of the call at `subject`, inside the bound `within`.
    /// `earlier` is the earlier call that the request of the call names.
    pub(crate) fn new(
        subject: &'a RefusalSubject,
        earlier: &'a EarlierCall,
        within: &'a CallBound<'a>,
    ) -> Self {
        Self {
            subject,
            earlier,
            within,
            refusals: 0,
        }
    }

    /// Waits the pause after the refusal `refusal` of a step. The steps run
    /// again after it. The refusal is counted and logged.
    ///
    /// Errors: the answer of the call, as [`beside_earlier_call`] gives it: a
    /// refusal that a later run of the steps cannot change, or a transient
    /// refusal after the bound of the call passed.
    pub(crate) async fn pause_after(&mut self, refusal: Refusal) -> Result<(), Refusal> {
        self.refusals = self.refusals.saturating_add(1);
        match (refusal.kind.retry(), self.within.time_left()) {
            (RetryCondition::Later, TimeLeft::Left(left)) => {
                self.record(RepairEvent::TransientRetried);
                sleep(jittered_pause(self.refusals - 1, left)).await;
                Ok(())
            }
            (RetryCondition::Later, TimeLeft::Passed) => {
                self.record(match self.earlier {
                    EarlierCall::NoneNamed => RepairEvent::GaveUpNothingWritten,
                    EarlierCall::LostItsReply(_) => RepairEvent::GaveUpOutcomeUnknown,
                });
                Err(beside_earlier_call(refusal, self.earlier))
            }
            (_, _) => Err(beside_earlier_call(refusal, self.earlier)),
        }
    }

    fn record(&self, event: RepairEvent) {
        record_step(self.within.counts, event, self.subject, self.refusals);
    }
}

#[cfg(test)]
pub(crate) mod tests;
