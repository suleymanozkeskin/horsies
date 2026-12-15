//! The resend rule of every attempt end write: one rule for both end paths
//! (the slots' `OutcomeWriter` and the `WorkerCoordinator`), and for the
//! wake-up ends that the worker writes ([`write_held_wake_up_end`]: the
//! end of a wake-up whose child exited, an end that the child could not
//! commit, the begin of a wake-up kept for its fresh confirmation, the
//! release of a wake-up that no child took).
//!
//! - The end is held in the worker's held end store ([`HeldEnds::hold`])
//!   before its first send and until its write ends. An end that does not
//!   fit the store is not sent: the store asked the worker to stop by the
//!   liveness rule ([`HeldEndWrite::StoreAtBound`]).
//! - Each send goes through the worker's end batcher with the self-stop
//!   instant of the end (`T_self` after its hold) as its span end: a row
//!   that waits in the batcher queue up to that instant is answered with no
//!   send, and the statement deadline of a send is the time left.
//! - A send that failed in a way that may clear (not sent, refused as
//!   transient, its outcome unknown, cancelled at its deadline, the batcher
//!   queue full) is sent again after a wait: [`END_RESEND_FIRST_WAIT`],
//!   doubled after each failed send, at most [`END_RESEND_LONGEST_WAIT`] and
//!   at most the time left. A confirmation of liveness after a loss wakes
//!   the wait; the woken end then waits its reconnect jitter
//!   ([`reconnect_jitter`]), and the waits start again from the first.
//! - A send that no resend can clear (refused as permanent, a batch that
//!   does not validate) is not sent again ([`HeldEndWrite::Refused`]).
//! - An end held for `T_self` with no send applied asks the worker to stop
//!   by the liveness rule ([`HeldEndWrite::ReachedSelfStop`]): it is never
//!   dropped silently, and the reaper recovers its row after the stop.
//! - A batcher that closed (the worker stops) ends the sends
//!   ([`HeldEndWrite::BatcherClosed`]); the row waits for recovery.
//! - Once a send of the end may have committed, the state the sends left
//!   stays [`SpanEndState::CommitUnknown`].
//!
//! The sends are bounded by time: every send carries the self-stop instant
//! of the end, and the batcher answers a send at or past it with no send.
//!
//! A wake-up end is one statement of its own, sent on the main pool with the
//! pool's statement deadline, not through the end batcher. It is held in the
//! same store ([`EndSubject::WakeUp`], [`WAKE_UP_END_HELD_BYTES`]) and sent
//! again by the same waits: a send whose error may clear is sent again; an
//! error that no resend can clear ends the sends; an end held for `T_self`
//! asks the worker to stop by the liveness rule. Each wake-up statement is
//! fenced by the claim generation of its entry, so a send after one that
//! committed with a lost reply finds the entry moved and writes nothing.
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

use crate::broker::error::BrokerError;
use crate::broker::terminalization::{EndTaskRunItem, EndTaskRunItemOutcome};
use crate::core::config::ByteSize;
use crate::events::SpanEndState;
use crate::worker::finalize_batch::{
    EndBatchWriteError, EndBatchWriter, FinalizeBatcher, RowBatching, RowNotWritten, SubmitOutcome,
};
use crate::worker::held_ends::{held_bytes_of, EndSubject, HeldEnd, HeldEnds, HoldTimeLeft};
use crate::worker::liveness::EndPathStop;
use crate::worker::reconnect_flush::{reconnect_jitter, LastRegain};

#[cfg(test)]
mod tests;

/// The first wait between two sends of one held end.
pub const END_RESEND_FIRST_WAIT: Duration = Duration::from_millis(500);

/// The longest wait between two sends of one held end. A database that
/// answers again is seen by the next send within this wait, or at once by a
/// confirmation of liveness after a loss, which wakes the wait.
pub const END_RESEND_LONGEST_WAIT: Duration = Duration::from_secs(5);

/// What the sends of one held end came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeldEndWrite {
    /// A send applied, or the fence refused it; its answer.
    Written(EndTaskRunItemOutcome),
    /// A send failed with an error that no resend can clear. `sends` counts
    /// every send of the end; `left` is the state that they left.
    Refused {
        error: EndBatchWriteError,
        sends: u32,
        left: SpanEndState,
    },
    /// The end was held for `T_self` and no send applied: the worker stops
    /// by the liveness rule for `stop`. `left` is the state that the `sends`
    /// left.
    ReachedSelfStop {
        stop: EndPathStop,
        sends: u32,
        left: SpanEndState,
    },
    /// The end batcher closed before a send applied: the worker stops. The
    /// row waits for recovery.
    BatcherClosed { sends: u32, left: SpanEndState },
    /// The end did not fit the held end store: nothing was sent, and the
    /// worker stops by the liveness rule for this cause.
    StoreAtBound(EndPathStop),
}

/// What one send gave, for the resend rule.
#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "a send answer lives for one match of the send loop; a box would add a heap \
              allocation to each failed send"
)]
enum SendAnswer {
    Written(EndTaskRunItemOutcome),
    /// The send failed in a way that may clear; the batcher gave the item
    /// back for the next send.
    MayClear {
        item: EndTaskRunItem,
        next_batching: RowBatching,
        this_send: SpanEndState,
        cause: ResendCause,
    },
    Refused(EndBatchWriteError),
    /// The row reached the self-stop instant of the end before a send.
    ReachedSelfStop,
    BatcherClosed,
}

/// Why a send is sent again.
#[derive(Debug)]
enum ResendCause {
    Failed(EndBatchWriteError),
    QueueFull,
}

impl ResendCause {
    /// The label of this cause. Pure.
    const fn label(&self) -> crate::telemetry::labels::ResendCause {
        match self {
            Self::Failed(_) => crate::telemetry::labels::ResendCause::SendFailed,
            Self::QueueFull => crate::telemetry::labels::ResendCause::QueueFull,
        }
    }

    /// The sends that this cause took: a failed send is one, a full queue
    /// sent nothing. Pure.
    const fn sends_taken(&self) -> u32 {
        match self {
            Self::Failed(_) => 1,
            Self::QueueFull => 0,
        }
    }
}

impl std::fmt::Display for ResendCause {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Failed(error) => write!(formatter, "{error}"),
            Self::QueueFull => formatter.write_str("the end batch queue is full"),
        }
    }
}

/// The sends of one held end so far: the submits that reached the batch
/// write, the submits that may clear (failed sends and full queues), and
/// the state they left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SendsSoFar {
    sends: u32,
    may_clear: u32,
    left: SpanEndState,
}

/// Hold `item` in `ends` and send it through `batcher` by the resend rule
/// (module doc) until a send applies, a send is refused for good, the end is
/// held for `T_self`, or the batcher closes.
///
/// Effects: the end is held in `ends` while the sends run; at
/// [`HeldEndWrite::ReachedSelfStop`] and [`HeldEndWrite::StoreAtBound`] the
/// worker was asked to stop by the liveness rule. Writes only through
/// `batcher`; does not log the final outcome (the caller does, with its
/// subject).
pub async fn write_held_end<W: EndBatchWriter>(
    batcher: &FinalizeBatcher<W>,
    ends: &HeldEnds,
    item: EndTaskRunItem,
) -> HeldEndWrite {
    let subject = EndSubject::TaskRun(item.task_run_id);
    let held = match ends.hold(subject, held_bytes_of(&item)) {
        Ok(held) => held,
        Err(at_bound) => return HeldEndWrite::StoreAtBound(at_bound.stop_of(subject)),
    };
    send_held(batcher, &held, item).await
}

/// The send loop of one held end (module doc).
async fn send_held<W: EndBatchWriter>(
    batcher: &FinalizeBatcher<W>,
    held: &HeldEnd,
    first: EndTaskRunItem,
) -> HeldEndWrite {
    let mut item = first;
    let mut batching = RowBatching::Batchable;
    let mut so_far = SendsSoFar {
        sends: 0,
        may_clear: 0,
        left: SpanEndState::RowUnchanged,
    };
    let mut since_regain = FailedSinceRegain::start(held.regains().last());
    loop {
        let submitted = batcher.submit(item, held.self_stop_at(), batching).await;
        let (back, next_batching, cause) = match answer_of(submitted, batching) {
            SendAnswer::Written(outcome) => return HeldEndWrite::Written(outcome),
            SendAnswer::Refused(error) => {
                return HeldEndWrite::Refused {
                    error,
                    sends: so_far.sends.saturating_add(1),
                    left: so_far.left,
                }
            }
            SendAnswer::ReachedSelfStop => return reached_self_stop(held, so_far),
            SendAnswer::BatcherClosed => {
                return HeldEndWrite::BatcherClosed {
                    sends: so_far.sends,
                    left: so_far.left,
                }
            }
            SendAnswer::MayClear {
                item,
                next_batching,
                this_send,
                cause,
            } => {
                so_far.left = left_after(so_far.left, this_send);
                so_far.sends = so_far.sends.saturating_add(cause.sends_taken());
                so_far.may_clear = so_far.may_clear.saturating_add(1);
                (item, next_batching, cause)
            }
        };
        note_resend(held, so_far, &cause);
        item = back;
        batching = next_batching;
        since_regain = match wait_before_resend(held, since_regain).await {
            ResendWait::SendNow(since) => since,
            ResendWait::ReachedSelfStop => return reached_self_stop(held, so_far),
        };
    }
}

/// The end was held for `T_self`: ask the worker to stop by the liveness
/// rule.
fn reached_self_stop(held: &HeldEnd, so_far: SendsSoFar) -> HeldEndWrite {
    held.telemetry().end_write_span_ended();
    HeldEndWrite::ReachedSelfStop {
        stop: held.stop_past_self_stop(),
        sends: so_far.sends,
        left: so_far.left,
    }
}

/// Log the first submit of a held end that may clear, with its subject and
/// cause. Later ones are logged at debug: one held end makes one warning per
/// outage.
fn note_resend(held: &HeldEnd, so_far: SendsSoFar, cause: &ResendCause) {
    held.telemetry().end_retried(cause.label());
    note_failed_send(held, so_far.may_clear, so_far.sends, cause);
}

/// Log a failed send of `held`, the `may_clear`-th that may clear, with its
/// subject and cause: the first as a warning, the later ones at debug.
fn note_failed_send(held: &HeldEnd, may_clear: u32, sends: u32, cause: &dyn std::fmt::Display) {
    let subject = held.subject();
    match may_clear {
        1 => tracing::warn!(
            subject = %subject,
            cause = %cause,
            "the end write of {subject} failed ({cause}); the end is held and sent again until \
             a send applies or it was held for self_stop_after",
        ),
        _ => tracing::debug!(
            subject = %subject,
            sends,
            cause = %cause,
            "the end write of {subject} failed again ({cause})",
        ),
    }
}

/// The bytes that a wake-up end charges in the held end store: its write
/// holds ids, counts and exit facts, and no stored value, so one fixed
/// charge covers it.
pub const WAKE_UP_END_HELD_BYTES: ByteSize = ByteSize::from_bytes(512);

/// What the sends of one held wake-up end came to.
#[derive(Debug)]
pub enum HeldWakeUpEndWrite<T> {
    /// A send gave its answer (applied, or the fence found the entry moved).
    Written(T),
    /// A send failed with an error that no resend can clear. `sends`
    /// counts every send of the end.
    Refused { error: BrokerError, sends: u32 },
    /// The end was held for `T_self` and no send applied: the worker stops
    /// by the liveness rule for `stop`, and the reaper recovers the entry.
    ReachedSelfStop { stop: EndPathStop, sends: u32 },
    /// The end did not fit the held end store: nothing was sent, and the
    /// worker stops by the liveness rule for this cause.
    StoreAtBound(EndPathStop),
}

/// Hold the end of the wake-up of `workflow_run_id` in `ends` and send it
/// with `send` (one call of its statement) by the resend rule (module doc)
/// until a send gives an answer, a send fails with an error that no resend
/// can clear, or the end is held for `T_self`.
///
/// Effects: the end is held in `ends` while the sends run; at
/// [`HeldWakeUpEndWrite::ReachedSelfStop`] and
/// [`HeldWakeUpEndWrite::StoreAtBound`] the worker was asked to stop by the
/// liveness rule. Writes only through `send`; does not log the final
/// outcome (the caller does, with its subject).
pub async fn write_held_wake_up_end<T, F, Fut>(
    ends: &HeldEnds,
    workflow_run_id: Uuid,
    mut send: F,
) -> HeldWakeUpEndWrite<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, BrokerError>>,
{
    let subject = EndSubject::WakeUp(workflow_run_id);
    let held = match ends.hold(subject, WAKE_UP_END_HELD_BYTES) {
        Ok(held) => held,
        Err(at_bound) => return HeldWakeUpEndWrite::StoreAtBound(at_bound.stop_of(subject)),
    };
    let mut sends: u32 = 0;
    let mut since_regain = FailedSinceRegain::start(held.regains().last());
    loop {
        match held.time_left(Instant::now()) {
            HoldTimeLeft::Left(_) => {}
            HoldTimeLeft::ReachedSelfStop => {
                return HeldWakeUpEndWrite::ReachedSelfStop {
                    stop: held.stop_past_self_stop(),
                    sends,
                }
            }
        }
        sends = sends.saturating_add(1);
        match send().await {
            Ok(answer) => return HeldWakeUpEndWrite::Written(answer),
            Err(error) if error.is_retryable() => note_failed_send(&held, sends, sends, &error),
            Err(error) => return HeldWakeUpEndWrite::Refused { error, sends },
        }
        since_regain = match wait_before_resend(&held, since_regain).await {
            ResendWait::SendNow(since) => since,
            ResendWait::ReachedSelfStop => {
                return HeldWakeUpEndWrite::ReachedSelfStop {
                    stop: held.stop_past_self_stop(),
                    sends,
                }
            }
        };
    }
}

/// What one answer of the batcher means for the resend rule; `batching` is
/// the batching of the send. Pure.
fn answer_of(submitted: SubmitOutcome, batching: RowBatching) -> SendAnswer {
    match submitted {
        SubmitOutcome::Written(outcome) => SendAnswer::Written(outcome),
        SubmitOutcome::Failed {
            error,
            next_batching,
            item,
        } => match (error.is_retryable(), state_after(&error)) {
            (true, this_send) => SendAnswer::MayClear {
                item,
                next_batching,
                this_send,
                cause: ResendCause::Failed(error),
            },
            (false, _) => SendAnswer::Refused(error),
        },
        SubmitOutcome::QueueFull { item } => SendAnswer::MayClear {
            item,
            next_batching: batching,
            this_send: SpanEndState::RowUnchanged,
            cause: ResendCause::QueueFull,
        },
        SubmitOutcome::NotWritten(RowNotWritten::SpanEndedInQueue) => SendAnswer::ReachedSelfStop,
        SubmitOutcome::NotWritten(RowNotWritten::Closed) => SendAnswer::BatcherClosed,
    }
}

/// The state of the row after a failed send. A send whose outcome is not
/// known, or that the server cancelled at its deadline (the cancel may meet
/// the commit), may have committed. Pure.
fn state_after(error: &EndBatchWriteError) -> SpanEndState {
    match error {
        EndBatchWriteError::NotSent { .. }
        | EndBatchWriteError::Refused { .. }
        | EndBatchWriteError::Validation(_) => SpanEndState::RowUnchanged,
        EndBatchWriteError::OutcomeUnknown { .. }
        | EndBatchWriteError::CancelledAtDeadline
        | EndBatchWriteError::ContractBroken { .. } => SpanEndState::CommitUnknown,
    }
}

/// What the sends of an end left after one more failed send: a send that
/// may have committed keeps the commit unknown whatever the sends after it
/// left. Pure.
pub fn left_after(earlier: SpanEndState, this_send: SpanEndState) -> SpanEndState {
    match (earlier, this_send) {
        (SpanEndState::CommitUnknown, _) | (_, SpanEndState::CommitUnknown) => {
            SpanEndState::CommitUnknown
        }
        (SpanEndState::RowUnchanged, SpanEndState::RowUnchanged) => SpanEndState::RowUnchanged,
    }
}

/// The wait after the `sends`-th failed send since the count of
/// [`FailedSinceRegain`] started (the first is 1): [`END_RESEND_FIRST_WAIT`]
/// doubled per failed send before it, at most [`END_RESEND_LONGEST_WAIT`].
/// Pure.
pub fn wait_after(sends: u32) -> Duration {
    let doublings = sends.saturating_sub(1).min(u32::BITS - 1);
    let factor = 1_u32.checked_shl(doublings).unwrap_or(u32::MAX);
    END_RESEND_FIRST_WAIT
        .saturating_mul(factor)
        .min(END_RESEND_LONGEST_WAIT)
}

/// The failed sends of an end since the last confirmation of liveness after
/// a loss: the count that sets the next wait ([`wait_after`]). A
/// confirmation tells that the database answers again, so the count starts
/// again: the wait after the next failed send is [`END_RESEND_FIRST_WAIT`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FailedSinceRegain {
    /// The record of the last confirmation that the count runs from.
    regain: LastRegain,
    sends: u32,
}

impl FailedSinceRegain {
    /// No failed send yet, with `regain` the record at the start. Pure.
    fn start(regain: LastRegain) -> FailedSinceRegain {
        FailedSinceRegain { regain, sends: 0 }
    }

    /// The count after one more failed send, with `regain` the record at
    /// its failure: a record other than the one the count runs from is a
    /// confirmation since the last failed send, so this send is the first
    /// since. Pure.
    fn after_failed_send(self, regain: LastRegain) -> FailedSinceRegain {
        match regain == self.regain {
            true => FailedSinceRegain {
                regain,
                sends: self.sends.saturating_add(1),
            },
            false => FailedSinceRegain { regain, sends: 1 },
        }
    }
}

/// How the wait before a resend ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResendWait {
    /// Send again now; the count for the wait after the next failed send.
    SendNow(FailedSinceRegain),
    /// The end reached its self-stop bound before the wait started.
    ReachedSelfStop,
}

/// The wait before the next send of `held` after a failed send whose count
/// was `since`: [`wait_after`], at most the time left. It listens for a
/// confirmation of liveness after a loss before it reads the record of the
/// last one, so no confirmation falls between the read and the wait. A new
/// confirmation cuts the wait; the end then waits its reconnect jitter. A
/// wake of the confirmation that the count already started from cuts
/// nothing.
async fn wait_before_resend(held: &HeldEnd, since: FailedSinceRegain) -> ResendWait {
    let regains = held.regains();
    let woken = regains.regained();
    let since = since.after_failed_send(regains.last());
    let left = match held.time_left(Instant::now()) {
        HoldTimeLeft::Left(left) => left,
        HoldTimeLeft::ReachedSelfStop => return ResendWait::ReachedSelfStop,
    };
    let sleep = tokio::time::sleep(wait_after(since.sends).min(left));
    tokio::pin!(sleep);
    tokio::pin!(woken);
    loop {
        tokio::select! {
            () = &mut sleep => return ResendWait::SendNow(since),
            () = &mut woken => {
                woken.set(regains.regained());
                match regains.last() == since.regain {
                    true => {}
                    false => {
                        wait_reconnect_jitter(held).await;
                        return ResendWait::SendNow(since);
                    }
                }
            }
        }
    }
}

/// The wait of an end that a confirmation of liveness after a loss woke,
/// before its next send: [`reconnect_jitter`] of the time it has left, with
/// a fraction drawn by the worker's record. An end with no time left waits
/// nothing.
async fn wait_reconnect_jitter(held: &HeldEnd) {
    match held.time_left(Instant::now()) {
        HoldTimeLeft::Left(left) => {
            let fraction = held.regains().draw_jitter();
            tokio::time::sleep(reconnect_jitter(left, fraction)).await;
        }
        HoldTimeLeft::ReachedSelfStop => {}
    }
}
