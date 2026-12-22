//! The retry and the repair inside one call of the app, bounded by
//! `give_up_after`.
//!
//! [`dispatch_within_bound`] runs an operation like
//! [`dispatch`](crate::operations::dispatch) and, inside the bound of the
//! call:
//!
//! - retries a transient fault (it took no effect), as the same copy;
//! - repeats a write whose reply was lost, as the repeat copy of the same
//!   operation (same run id): the repeat finds the first call, or applies the
//!   same request now; a call whose key repairs it runs the copy that its
//!   operation names ([`CoreOperation::SAME_CALL_AGAIN_RUNS`]);
//! - makes the call again, as the first copy with the same run id, when a
//!   repeat proves that the first call did not commit.
//!
//! After the bound a call that no try can have written answers its last
//! transient fault; a call that a try may have written answers
//! `OutcomeUnknown` with its text for a later `app.repeat`.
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

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::borrow::Cow;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::{sleep, Instant};

use crate::catalog::{RetryCondition, TransientCode};
use crate::client::give_up::{jittered_pause, RepairCounts, RepairEvent, TimeLeft};
use crate::client::{Connected, FaultSeam, GiveUpAfter};
use crate::operations::dispatch::{
    apply_losing_armed_reply, first_copy_of_a_clock_behind, settle, Applied,
};
use crate::operations::{CallCopy, CallMode, CoreOperation};
use crate::refusal::{Failure, Refusal, RefusalCode, RefusalKind, RefusalSubject};

/// The detail of the answer of a call whose first try did not commit and whose
/// id window closed before the bound passed.
const FIRST_CALL_NOT_COMMITTED_DETAIL: &str =
    "the first call did not commit and the id range of its run is not open";

/// Whether a try of the call may have committed a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteReach {
    /// No try can have written: every fault so far took no effect.
    NothingWritten,
    /// A try lost its reply, and no repeat has settled it yet.
    MayHaveWritten,
}

/// What a failed try says about the next step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailureClass {
    /// A transient fault: it took no effect.
    Transient,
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
    match kind.retry() {
        RetryCondition::Later => FailureClass::Transient,
        RetryCondition::OnlyAsRepeat => FailureClass::LostReply,
        RetryCondition::SameCallAgain => FailureClass::LostReplyCallAgain,
        RetryCondition::Never => {
            match kind.code() == RefusalCode::RepeatRefusedFirstCallNotCommitted {
                true => FailureClass::FirstCallNotCommitted,
                false => FailureClass::Final,
            }
        }
        RetryCondition::AfterCallChange
        | RetryCondition::AfterDeploymentChange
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
    match (class_of(&failure), ran) {
        (FailureClass::Transient, _) => again(ran, reach, RepairEvent::TransientRetried, failure),
        (FailureClass::LostReply, _) => again(
            CallCopy::Repeat,
            WriteReach::MayHaveWritten,
            RepairEvent::LostReplyRepeated,
            failure,
        ),
        (FailureClass::LostReplyCallAgain, _) => again(
            called_again,
            WriteReach::MayHaveWritten,
            RepairEvent::LostReplyCalledAgain,
            failure,
        ),
        (FailureClass::FirstCallNotCommitted, CallCopy::Repeat) => again(
            CallCopy::First,
            WriteReach::NothingWritten,
            RepairEvent::FirstCallNotCommittedCalledAgain,
            failure,
        ),
        (FailureClass::FirstCallNotCommitted, CallCopy::First) | (FailureClass::Final, _) => {
            Judged::Finished(Applied::Failed(failure))
        }
    }
}

/// The failure that a call answers when the bound passed while `again` was
/// next, and the event that records it. `lost` is the failure of the first
/// try that lost its reply, with the text for a repeat and the retry value of
/// its key; the call answers it when a write may have committed. Pure.
fn given_up(again: Again, lost: Option<Failure>) -> (Failure, RepairEvent) {
    match (again.reach, lost) {
        (WriteReach::MayHaveWritten, Some(lost)) => (lost, RepairEvent::GaveUpOutcomeUnknown),
        // `MayHaveWritten` is set by a lost reply, which the call keeps.
        (WriteReach::MayHaveWritten, None) | (WriteReach::NothingWritten, _) => (
            nothing_written_failure(again),
            RepairEvent::GaveUpNothingWritten,
        ),
    }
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
        "horsies call repair step"
    );
}

/// Runs `op` under `faults` and answers the final try.
///
/// Steps: apply; judge the try; when the call may run again and time is
/// left, count and log the step, pause with jitter and run the next copy
/// (the same copy for a transient fault, the repeat copy for a lost reply,
/// the first copy again when a repeat proved that the first call did not
/// commit). When the bound passed, answer as the module doc says.
pub(crate) async fn apply_within_bound<O: CoreOperation>(
    on: &Connected,
    op: O,
    mode: CallMode,
    faults: &FaultSeam,
    within: &CallBound<'_>,
) -> Applied<O::Answer> {
    let subject = RefusalSubject {
        call: O::CALL,
        target: op.target(),
    };
    let mut lost: Option<Failure> = None;
    let mut copy = mode.copy;
    let mut reach = WriteReach::NothingWritten;
    let mut tries: u32 = 0;
    loop {
        let run_mode = CallMode {
            origin: mode.origin,
            copy,
        };
        let applied = first_copy_of_a_clock_behind(
            apply_losing_armed_reply(on, op.clone(), run_mode, faults).await,
            O::CALL,
            run_mode,
            &op.lost_reply(),
        );
        tries = tries.saturating_add(1);
        let again = match judge(applied, copy, reach, O::SAME_CALL_AGAIN_RUNS) {
            Judged::Finished(applied) => return applied,
            Judged::Again(again) => again,
        };
        lost = lost_after(&again, lost);
        let left = match within.time_left() {
            TimeLeft::Left(left) => left,
            TimeLeft::Passed => return end_call(again, lost, within, &subject, tries),
        };
        record_step(within.counts, again.event, &subject, tries);
        let pause = jittered_pause(tries - 1, left);
        if !pause_unless_closed(on, pause).await {
            return end_call(again, lost, within, &subject, tries);
        }
        copy = again.copy;
        reach = again.reach;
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
pub(crate) async fn dispatch_within_bound<O: CoreOperation>(
    on: &Connected,
    op: O,
    mode: CallMode,
    faults: &FaultSeam,
    within: &CallBound<'_>,
) -> Result<O::Answer, Refusal> {
    let subject = RefusalSubject {
        call: O::CALL,
        target: op.target(),
    };
    let lost_kind = crate::operations::dispatch::lost_reply_kind(&op.lost_reply());
    let refusals = refusals_of_copy(mode.copy, O::REFUSALS);
    let applied = as_answer_of_the_call(
        apply_within_bound(on, op, mode, faults, within).await,
        &lost_kind,
        &refusals,
    );
    settle(
        applied,
        O::CALL,
        subject,
        lost_kind,
        &refusals,
        faults,
        O::PROGRESS_WRITE_ANSWER,
    )
    .await
}

/// Connects the client for the call at `subject`, and retries a transient
/// refusal of the connect inside the bound of the call: the refusal took no
/// effect.
///
/// Errors: the refusal of `connect` that a retry cannot change, or the
/// transient refusal that the bound passed on.
pub(crate) async fn connect_within_bound<C, F>(
    mut connect: C,
    subject: &RefusalSubject,
    within: &CallBound<'_>,
) -> Result<Arc<Connected>, Refusal>
where
    C: FnMut() -> F,
    F: Future<Output = Result<Arc<Connected>, Refusal>>,
{
    let mut tries: u32 = 0;
    loop {
        let refusal = match connect().await {
            Ok(connected) => return Ok(connected),
            Err(refusal) => refusal,
        };
        tries = tries.saturating_add(1);
        match (refusal.kind.retry(), within.time_left()) {
            (RetryCondition::Later, TimeLeft::Left(left)) => {
                record_step(within.counts, RepairEvent::TransientRetried, subject, tries);
                sleep(jittered_pause(tries - 1, left)).await;
            }
            (RetryCondition::Later, TimeLeft::Passed) => {
                record_step(
                    within.counts,
                    RepairEvent::GaveUpNothingWritten,
                    subject,
                    tries,
                );
                return Err(refusal);
            }
            (_, _) => return Err(refusal),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
