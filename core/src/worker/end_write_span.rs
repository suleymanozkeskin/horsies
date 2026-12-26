//! The resend rule of every attempt end write: one rule for both end paths
//! (the slots' `OutcomeWriter` and the `WorkerCoordinator`), and for the
//! wake-up ends that the worker writes ([`write_held_wake_up_end`]: the
//! end of a wake-up whose child exited, an end that the child could not
//! commit, the begin of a wake-up kept for its fresh confirmation, the
//! release of a wake-up that no child took).
//!
//! - The end is held in the worker's held end store ([`HeldEnds::hold`])
//!   from before its first send until its write ends. Before its first wait
//!   for a resend it takes a place in the store, under the two bounds of the
//!   store ([`HeldEnd::keep_for_resend`]). An end with no place is not sent
//!   again: the store asked the worker to stop by the liveness rule
//!   ([`HeldEndWrite::StoreAtBound`]). So a database that writes each end at
//!   its first send stops no worker, however many results are in flight.
//! - Each send goes through the worker's end batcher with the self-stop
//!   instant of the end (`T_self` after its hold) as its span end: a row
//!   that waits in the batcher queue up to that instant is answered with no
//!   send, and the statement deadline of a send is the time left.
//! - A send that failed in a way that may clear (not sent, refused as
//!   transient, its outcome unknown, cancelled at its deadline, the batcher
//!   queue full) is sent again after a wait: [`END_RESEND_FIRST_WAIT`],
//!   doubled after each failed send, at most [`END_RESEND_LONGEST_WAIT`],
//!   and at most half of the time left while that is a first wait or more
//!   ([`wait_within_span`]): a database that answers again shortly before the
//!   self-stop instant still gets a send. A confirmation of liveness after a
//!   loss wakes the wait; the woken end then waits its reconnect jitter
//!   ([`reconnect_jitter`]), and the waits start again from the first.
//! - An end that the database refuses for a cause that stays (a missing right,
//!   for example) is sent again as it is, by the waits above, for one half of
//!   `T_self`: an operator can repair the cause in that time. The first refusal
//!   after it ends the sends ([`HeldEndWrite::Refused`]).
//! - A failure that every send meets again (a batch that does not validate, a
//!   closed pool, an answer that breaks its contract) is not sent again
//!   ([`HeldEndWrite::Refused`]).
//! - An end that cannot be stored as the attempt reported it
//!   ([`EndBatchWriteError::RowUnstorable`]) does not leave its run begun: a
//!   failed end that can be stored takes its place ([`storable_end`]), and
//!   the answer is [`HeldEndWrite::ReplacementWritten`]. It takes the place
//!   at once, except for a value that the codec of the app refuses: such a
//!   codec may work again, so the end is sent again as it is, by the waits
//!   above, for one half of `T_self`.
//! - An end about which the database gave no answer for `T_self` asks the
//!   worker to stop by the liveness rule ([`HeldEndWrite::ReachedSelfStop`]):
//!   it is never dropped silently, and the reaper recovers its row after the
//!   stop.
//! - A send that waited in the database until it was cancelled, that gave up
//!   its wait for a lock, or that PostgreSQL ended to break a deadlock or for a
//!   serialization failure, is an answer: the time of `T_self` starts again
//!   ([`HeldEnd::count_self_stop_again`]). A transaction that holds the workflow
//!   run of a step, or a DDL statement on the table of the ends, stops no
//!   worker: the end is written once the lock is gone.
//! - An end that waited in the queue of the batcher up to its self-stop instant
//!   had no send, so it cannot say that the database is silent. The time of
//!   `T_self` counts from the last batch of the worker that the database wrote,
//!   held back, or ended for a deadlock or a serialization failure
//!   ([`LastAnswer`]): while other ends get such answers, the end goes to the
//!   queue again.
//! - An end whose workflow run or limit key another transaction holds comes back
//!   after a short wait ([`SubmitOutcome::LockHeld`]), and the other ends of its
//!   batch are written. It is such an answer too, and it is sent again by the
//!   waits above.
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
//! same store ([`EndSubject::WakeUp`], [`STATEMENT_HELD_BYTES`]) and sent
//! again by the same waits, with a place in the store from the first of them:
//! a send whose error may clear is sent again; an error that no resend can
//! clear ends the sends; an end with no answer of the database for `T_self`
//! asks the worker to stop by the liveness rule. Each wake-up statement is
//! fenced by the claim
//! generation of its entry, so a send after one that committed with a lost
//! reply finds the entry moved and writes nothing.
//! The begin of a fresh-process confirmation of an attempt and the release of
//! an attempt are statements of the same form ([`write_held_statement`]).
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
use crate::broker::terminalization::{EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunRetry};
use crate::catalog::BuiltInCode;
use crate::core::config::ByteSize;
use crate::events::SpanEndState;
use crate::worker::executor::slots::outcome::retry_after_refused_result;
use crate::worker::executor::slots::ClaimedTask;
use crate::worker::finalize_batch::{
    EndBatchWriteError, EndBatchWriter, FinalizeBatcher, LastAnswer, RowBatching, RowFault,
    SubmitOutcome,
};
use crate::worker::held_ends::{
    held_bytes_of, EndSubject, HeldEnd, HeldEnds, HeldEndsAtBound, HoldTimeLeft, KeptEnd, LongHold,
    HELD_END_FIXED_BYTES,
};
use crate::worker::liveness::EndPathStop;
use crate::worker::reconnect_flush::{reconnect_jitter, LastRegain};

mod storable_end;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod unstorable_end_tests;

use storable_end::storable_end;

/// The first wait between two sends of one held end.
pub const END_RESEND_FIRST_WAIT: Duration = Duration::from_millis(500);

/// The longest wait between two sends of one held end. A database that
/// answers again is seen by the next send within this wait, or at once by a
/// confirmation of liveness after a loss, which wakes the wait.
pub const END_RESEND_LONGEST_WAIT: Duration = Duration::from_secs(5);

/// The part of `T_self` for which an end that the database, or the value codec
/// of the app, refuses is sent again as it is: one half. Engine tuning: a longer
/// part waits longer for a repair, a shorter part leaves more time to write the
/// end that takes the place of a refused value. With each part the run ends once.
const REFUSED_PART_OF_SELF_STOP: u32 = 2;

/// What the sends of one held end came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeldEndWrite {
    /// A send applied, or the fence refused it; its answer.
    Written(EndTaskRunItemOutcome),
    /// The end that the attempt reported cannot be stored. A send of the
    /// failed end that took its place applied, or the fence refused it; its
    /// answer.
    ReplacementWritten(EndTaskRunItemOutcome),
    /// The last send failed with an error that a resend does not clear, or that
    /// the resends did not clear in their time. `sends` counts every send of the
    /// end; `left` is the state that they left.
    Refused {
        error: EndBatchWriteError,
        sends: u32,
        left: SpanEndState,
    },
    /// The database gave no answer about the end for `T_self`: the worker stops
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
    /// The last send did not write the end, and the held end store cannot
    /// keep it for a resend: the worker stops by the liveness rule for
    /// `stop`. `left` is the state that the `sends` left.
    StoreAtBound {
        stop: EndPathStop,
        sends: u32,
        left: SpanEndState,
    },
}

/// What one send gave, for the resend rule.
#[derive(Debug)]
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
    /// The end cannot be stored as it is; the batcher gave the item back.
    Unstorable {
        item: EndTaskRunItem,
        next_batching: RowBatching,
        fault: RowFault,
        detail: String,
    },
    /// The database refused the end for a cause that stays until somebody
    /// repairs it; the batcher gave the item back.
    RefusedByTheDatabase {
        item: EndTaskRunItem,
        next_batching: RowBatching,
        error: EndBatchWriteError,
    },
    /// Every send of the end fails in this way.
    Refused(EndBatchWriteError),
    /// The row reached the self-stop instant of the end before a send; the
    /// batcher gave the item back.
    SpanEndedInQueue {
        item: EndTaskRunItem,
        batching: RowBatching,
        last_answer: LastAnswer,
    },
    BatcherClosed,
}

/// Why a send is sent again.
#[derive(Debug)]
enum ResendCause {
    Failed(EndBatchWriteError),
    /// The batch was written without the end: another transaction holds the
    /// lock of its workflow run or of its limit key.
    LockHeld,
    QueueFull,
}

impl ResendCause {
    /// The label of this cause. Pure.
    const fn label(&self) -> crate::telemetry::labels::ResendCause {
        match self {
            Self::Failed(_) => crate::telemetry::labels::ResendCause::SendFailed,
            Self::LockHeld => crate::telemetry::labels::ResendCause::LockHeld,
            Self::QueueFull => crate::telemetry::labels::ResendCause::QueueFull,
        }
    }

    /// What the last send says of the database. A send that found a lock held had
    /// an answer: the database wrote its batch without the end. A full queue sent
    /// nothing. Pure.
    fn database_seen(&self) -> DatabaseSeen {
        match self {
            Self::Failed(error) => DatabaseSeen::of(
                error.database_answered_and_same_send_can_work(),
                error.send_waited(),
            ),
            Self::LockHeld => DatabaseSeen::Works(HeldBackBy::Wait),
            Self::QueueFull => DatabaseSeen::NoSuchAnswer,
        }
    }

    /// The sends that this cause took: a failed send is one, a full queue
    /// sent nothing. Pure.
    const fn sends_taken(&self) -> u32 {
        match self {
            Self::Failed(_) | Self::LockHeld => 1,
            Self::QueueFull => 0,
        }
    }
}

impl std::fmt::Display for ResendCause {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Failed(error) => write!(formatter, "{error}"),
            Self::LockHeld => {
                formatter.write_str("another transaction holds its workflow run or its limit key")
            }
            Self::QueueFull => formatter.write_str("the end batch queue is full"),
        }
    }
}

/// What a failed send says of the database, for the self-stop time of its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DatabaseSeen {
    /// The database answered, and the same send can work.
    Works(HeldBackBy),
    /// The send had no answer of this kind: the self-stop time runs on.
    NoSuchAnswer,
}

/// What held a send back in a database that works.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeldBackBy {
    /// The send waited until its deadline, gave up its wait for a lock, or came
    /// back because another transaction holds a lock that the end needs.
    Wait,
    /// The database ended the send for a deadlock or a serialization failure.
    Conflict,
}

impl DatabaseSeen {
    /// What a failed send says, given whether the database answered it and the
    /// same send can work, and whether it waited in the server. Pure.
    const fn of(answered_and_can_work: bool, waited: bool) -> Self {
        match (answered_and_can_work, waited) {
            (true, true) => Self::Works(HeldBackBy::Wait),
            (true, false) => Self::Works(HeldBackBy::Conflict),
            (false, _) => Self::NoSuchAnswer,
        }
    }

    /// Starts the self-stop time of `held` again when the database works.
    fn note_for(self, held: &HeldEnd) {
        match self {
            Self::Works(by) => note_held_back(held, by),
            Self::NoSuchAnswer => {}
        }
    }
}

impl std::fmt::Display for HeldBackBy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Wait => {
                "its last send waited in the database: another transaction holds its workflow \
                 run, or a DDL statement holds the table of the ends"
            }
            Self::Conflict => {
                "the database ended its last send for a conflict with another transaction, a \
                 deadlock or a serialization failure"
            }
        })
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

/// The place of a held end among the ends that its store keeps for a resend.
enum ResendPlace<'held> {
    /// No send so far is to be sent again after a wait: the end needs no
    /// place.
    NotTaken,
    /// Taken at the first send that is to be sent again after a wait.
    Taken {
        /// Held for its drop: it gives the place back when the write ends.
        _kept: KeptEnd<'held>,
    },
}

impl<'held> ResendPlace<'held> {
    /// Takes the place of `held` before the wait for its resend; `cause` says
    /// why its last send did not write it. An end that waited before has its
    /// place already.
    ///
    /// Errors: [`HeldEndsAtBound`] when the store has no place for it. The
    /// refusal is logged with `cause`, and the store has asked the worker to
    /// stop by the liveness rule.
    fn take(
        &mut self,
        held: &'held HeldEnd,
        cause: &dyn std::fmt::Display,
    ) -> Result<(), HeldEndsAtBound> {
        match self {
            Self::Taken { .. } => Ok(()),
            Self::NotTaken => match held.keep_for_resend() {
                Ok(kept) => {
                    *self = Self::Taken { _kept: kept };
                    Ok(())
                }
                Err(at_bound) => {
                    let subject = held.subject();
                    tracing::error!(
                        subject = %subject,
                        cause = %cause,
                        "the end write of {subject} failed ({cause}), and the held end store \
                         cannot keep it for a resend",
                    );
                    Err(at_bound)
                }
            },
        }
    }
}

/// Which end a send carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndForm {
    /// The end that the attempt reported.
    AsReported,
    /// The end that took its place, because it cannot be stored.
    Replacement,
}

/// One send of a held end.
#[derive(Debug)]
struct NextSend {
    item: EndTaskRunItem,
    batching: RowBatching,
    form: EndForm,
}

/// What follows the answer to one send.
#[derive(Debug)]
enum AfterSend {
    /// The sends ended with this result.
    Ended(HeldEndWrite),
    /// The next send, after its wait.
    AfterWait(NextSend),
    /// The next send, with no wait: its end was never refused.
    AtOnce(NextSend),
}

/// Who decides whether an attempt follows a failed end that took the place of an
/// end that cannot be stored.
#[derive(Debug, Clone, Copy)]
pub(crate) enum RetryOfReplacedEnd<'task> {
    /// No attempt follows: the end is not the end of a body.
    NoRetry,
    /// The retry policy of this task, checked against the replacement code
    /// (`RESULT_REFUSED_BY_VALUE_CODEC` or `RESULT_REFUSED_BY_DATABASE`). It
    /// is read only when an end is replaced.
    ByPolicyOf(&'task ClaimedTask),
}

impl RetryOfReplacedEnd<'_> {
    /// The retry of the end that takes the place with `code`. Pure but for the
    /// jitter of the policy.
    fn retry(self, code: BuiltInCode) -> Option<EndTaskRunRetry> {
        match self {
            Self::NoRetry => None,
            Self::ByPolicyOf(task) => retry_after_refused_result(task, code),
        }
    }
}

/// [`write_held_end_with`] for an end that no attempt follows when it is replaced.
pub async fn write_held_end<W: EndBatchWriter>(
    batcher: &FinalizeBatcher<W>,
    ends: &HeldEnds,
    item: EndTaskRunItem,
) -> HeldEndWrite {
    write_held_end_with(batcher, ends, item, RetryOfReplacedEnd::NoRetry).await
}

/// Hold `item` in `ends` and send it through `batcher` by the resend rule
/// (module doc) until a send applies, a send is refused for good, the end is
/// held for `T_self`, the store cannot keep it for a resend, or the batcher
/// closes. `retry` decides the retry of a failed end that takes the place of
/// `item`.
///
/// Effects: the end is held in `ends` while the sends run; at
/// [`HeldEndWrite::ReachedSelfStop`] and [`HeldEndWrite::StoreAtBound`] the
/// worker was asked to stop by the liveness rule. Writes only through
/// `batcher`; does not log the final outcome (the caller does, with its
/// subject).
pub(crate) async fn write_held_end_with<W: EndBatchWriter>(
    batcher: &FinalizeBatcher<W>,
    ends: &HeldEnds,
    item: EndTaskRunItem,
    retry: RetryOfReplacedEnd<'_>,
) -> HeldEndWrite {
    let held = ends.hold(EndSubject::TaskRun(item.task_run_id), held_bytes_of(&item));
    let refused_part = ends.self_stop_after() / REFUSED_PART_OF_SELF_STOP;
    let mut sends = HeldSends {
        held: &held,
        retry,
        place: ResendPlace::NotTaken,
        refused_until: held.self_stop_at() - refused_part,
        so_far: SendsSoFar {
            sends: 0,
            may_clear: 0,
            left: SpanEndState::RowUnchanged,
        },
    };
    sends.run(batcher, item).await
}

/// The sends of one held end (module doc): the hold, its place among the ends
/// that wait for a resend, and what the sends gave so far.
struct HeldSends<'held> {
    held: &'held HeldEnd,
    retry: RetryOfReplacedEnd<'held>,
    place: ResendPlace<'held>,
    /// From this instant a refused end is not sent again as it is.
    refused_until: Instant,
    so_far: SendsSoFar,
}

impl HeldSends<'_> {
    /// The send loop, from the end `first` that the attempt reported.
    async fn run<W: EndBatchWriter>(
        &mut self,
        batcher: &FinalizeBatcher<W>,
        first: EndTaskRunItem,
    ) -> HeldEndWrite {
        let mut next = NextSend {
            item: first,
            batching: RowBatching::Batchable,
            form: EndForm::AsReported,
        };
        let mut since_regain = FailedSinceRegain::start(self.held.regains().last());
        loop {
            let NextSend {
                item,
                batching,
                form,
            } = next;
            let submitted = batcher
                .submit(item, self.held.self_stop_at(), batching)
                .await;
            next = match self.after(answer_of(submitted, batching), form) {
                AfterSend::Ended(written) => return written,
                AfterSend::AtOnce(next) => next,
                AfterSend::AfterWait(next) => {
                    since_regain = match wait_before_resend(self.held, since_regain).await {
                        ResendWait::SendNow(since) => since,
                        ResendWait::ReachedSelfStop => {
                            return reached_self_stop(self.held, self.so_far)
                        }
                    };
                    next
                }
            };
        }
    }

    /// What follows the `answer` to a send of the end in `form`.
    fn after(&mut self, answer: SendAnswer, form: EndForm) -> AfterSend {
        match answer {
            SendAnswer::Written(outcome) => AfterSend::Ended(match form {
                EndForm::AsReported => HeldEndWrite::Written(outcome),
                EndForm::Replacement => HeldEndWrite::ReplacementWritten(outcome),
            }),
            SendAnswer::RefusedByTheDatabase {
                item,
                next_batching,
                error,
            } => match Instant::now() < self.refused_until {
                true => {
                    let this_send = state_after(&error);
                    let cause = ResendCause::Failed(error);
                    self.after_wait(item, next_batching, form, this_send, &cause)
                }
                false => self.refused(error),
            },
            SendAnswer::Refused(error) => self.refused(error),
            SendAnswer::SpanEndedInQueue {
                item,
                batching,
                last_answer,
            } => self.after_queue_wait(item, batching, form, last_answer),
            SendAnswer::BatcherClosed => AfterSend::Ended(HeldEndWrite::BatcherClosed {
                sends: self.so_far.sends,
                left: self.so_far.left,
            }),
            SendAnswer::MayClear {
                item,
                next_batching,
                this_send,
                cause,
            } => self.after_wait(item, next_batching, form, this_send, &cause),
            SendAnswer::Unstorable {
                item,
                next_batching,
                fault,
                detail,
            } => match self.waits_for_codec(fault) {
                true => {
                    let error = EndBatchWriteError::RowUnstorable { fault, detail };
                    let this_send = state_after(&error);
                    let cause = ResendCause::Failed(error);
                    self.after_wait(item, next_batching, form, this_send, &cause)
                }
                false => self.replaced(item, fault, detail),
            },
        }
    }

    /// The same end again after its wait: the send failed in a way that may
    /// clear, or that somebody can repair. The end of the sends when the store cannot keep the end.
    fn after_wait(
        &mut self,
        item: EndTaskRunItem,
        batching: RowBatching,
        form: EndForm,
        this_send: SpanEndState,
        cause: &ResendCause,
    ) -> AfterSend {
        self.so_far.left = left_after(self.so_far.left, this_send);
        self.so_far.sends = self.so_far.sends.saturating_add(cause.sends_taken());
        self.so_far.may_clear = self.so_far.may_clear.saturating_add(1);
        cause.database_seen().note_for(self.held);
        match self.place.take(self.held, cause) {
            Ok(()) => {}
            Err(at_bound) => {
                return AfterSend::Ended(HeldEndWrite::StoreAtBound {
                    stop: at_bound.stop_of(self.held.subject()),
                    sends: self.so_far.sends,
                    left: self.so_far.left,
                })
            }
        }
        note_resend(self.held, self.so_far, cause);
        AfterSend::AfterWait(NextSend {
            item,
            batching,
            form,
        })
    }

    /// What follows for an end that waited in the queue up to its self-stop
    /// instant: the queue again while the database answered other ends within
    /// `T_self`, else the stop.
    fn after_queue_wait(
        &self,
        item: EndTaskRunItem,
        batching: RowBatching,
        form: EndForm,
        last_answer: LastAnswer,
    ) -> AfterSend {
        match last_answer {
            LastAnswer::NoneYet => {}
            LastAnswer::At(answered_at) => note_queue_wait(self.held, answered_at),
        }
        match self.held.time_left(Instant::now()) {
            HoldTimeLeft::Left(_) => AfterSend::AtOnce(NextSend {
                item,
                batching,
                form,
            }),
            HoldTimeLeft::ReachedSelfStop => {
                AfterSend::Ended(reached_self_stop(self.held, self.so_far))
            }
        }
    }

    /// Whether an end that cannot be stored for `fault` is sent again as it
    /// is: its codec may answer in another way, up to `refused_until`.
    fn waits_for_codec(&self, fault: RowFault) -> bool {
        fault.may_clear() && Instant::now() < self.refused_until
    }

    /// The end that takes the place of `item`, which cannot be stored for
    /// `fault` (`detail`); the end of the sends when no other end can.
    fn replaced(&mut self, item: EndTaskRunItem, fault: RowFault, detail: String) -> AfterSend {
        let retry = match fault {
            RowFault::ValueRefusedByCodec => {
                self.retry.retry(BuiltInCode::ResultRefusedByValueCodec)
            }
            RowFault::ContentRefused => self.retry.retry(BuiltInCode::ResultRefusedByDatabase),
            RowFault::ErrorCodeNotRegistered => None,
        };
        let Some(replacement) = storable_end(item, fault, &detail, retry) else {
            return self.refused(EndBatchWriteError::RowUnstorable { fault, detail });
        };
        self.so_far.sends = self.so_far.sends.saturating_add(1);
        note_replaced(self.held, &replacement, &detail);
        AfterSend::AtOnce(NextSend {
            item: replacement,
            batching: RowBatching::Batchable,
            form: EndForm::Replacement,
        })
    }

    /// The end of the sends: the last one was refused with `error`, and the end
    /// is not sent again.
    fn refused(&self, error: EndBatchWriteError) -> AfterSend {
        AfterSend::Ended(HeldEndWrite::Refused {
            error,
            sends: self.so_far.sends.saturating_add(1),
            left: self.so_far.left,
        })
    }
}

/// Log that `replacement` takes the place of the end that the attempt
/// reported, which cannot be stored for the cause `detail`.
fn note_replaced(held: &HeldEnd, replacement: &EndTaskRunItem, detail: &str) {
    let subject = held.subject();
    tracing::error!(
        task_run_id = %replacement.task_run_id,
        attempt = replacement.fence.map(|fence| fence.attempt),
        // The end names its task run alone.
        workflow_run_id = tracing::field::Empty,
        step_seq = tracing::field::Empty,
        error = detail,
        "the reported end of {subject} cannot be stored ({detail}); a failed end takes its place",
    );
}

/// The database works, and `by` held the last send of `held` back: its self-stop
/// time starts again ([`HeldEnd::count_self_stop_again`]). Each time that the
/// hold passed one more `T_self`, one warning names `by`.
fn note_held_back(held: &HeldEnd, by: HeldBackBy) {
    match held.count_self_stop_again(Instant::now()) {
        LongHold::NoneMore => {}
        LongHold::PassedOneMore { held_for } => {
            let subject = held.subject();
            tracing::warn!(
                subject = %subject,
                held_seconds = held_for.as_secs(),
                cause = %by,
                "the end of {subject} is not written for {}s: {by}; the worker keeps the end and \
                 sends it again until it is written",
                held_for.as_secs(),
            );
        }
    }
}

/// `held` waited in the queue of the batcher with no send, and the database
/// answered a batch of other ends at `answered_at`
/// ([`HeldEnd::waited_behind_others`]). Each time that the hold passed one more
/// `T_self`, one warning says what the end waits for.
fn note_queue_wait(held: &HeldEnd, answered_at: Instant) {
    match held.waited_behind_others(answered_at) {
        LongHold::NoneMore => {}
        LongHold::PassedOneMore { held_for } => {
            let subject = held.subject();
            tracing::warn!(
                subject = %subject,
                held_seconds = held_for.as_secs(),
                "the end of {subject} waits for {}s behind the writes of other ends, which the \
                 database answers slowly, holds back for a lock, or ends for a conflict with \
                 another transaction; the worker keeps the end and writes it after them",
                held_for.as_secs(),
            );
        }
    }
}

/// The database gave no answer about the end for `T_self`: ask the worker to
/// stop by the liveness rule.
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
            "a send did not write the end of {subject} ({cause}); the end is held and sent again \
             until a send applies, or until the database gave no answer about it for \
             self_stop_after",
        ),
        _ => tracing::debug!(
            subject = %subject,
            sends,
            cause = %cause,
            "a send did not write the end of {subject} again ({cause})",
        ),
    }
}

/// The bytes that a held statement charges in the held end store: its write
/// holds ids, counts and exit facts, and no stored value, so the fixed
/// charge of an end covers it.
pub const STATEMENT_HELD_BYTES: ByteSize = HELD_END_FIXED_BYTES;

/// What the sends of one held statement came to.
#[derive(Debug)]
pub enum HeldStatementWrite<T> {
    /// A send gave its answer (applied, or the fence found the entry moved).
    Written(T),
    /// A send failed with an error that no resend can clear. `sends`
    /// counts every send of the statement.
    Refused { error: BrokerError, sends: u32 },
    /// The database gave no answer about the write for `T_self`: the worker stops
    /// by the liveness rule for `stop`, and the reaper recovers the entry.
    ReachedSelfStop { stop: EndPathStop, sends: u32 },
    /// The last send did not write it, and the held end store cannot keep it
    /// for a resend: the worker stops by the liveness rule for `stop`. A send
    /// may have committed with a lost reply.
    StoreAtBound { stop: EndPathStop, sends: u32 },
}

/// [`write_held_statement`] for an end of the wake-up of `workflow_run_id`.
pub async fn write_held_wake_up_end<T, F, Fut>(
    ends: &HeldEnds,
    workflow_run_id: Uuid,
    send: F,
) -> HeldStatementWrite<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, BrokerError>>,
{
    write_held_statement(ends, EndSubject::WakeUp(workflow_run_id), send).await
}

/// Hold a write of `subject` in `ends` and send it with `send` (one call of
/// its statement) by the resend rule (module doc) until a send gives an
/// answer, a send fails with an error that no resend can clear, the store
/// cannot keep the write for a resend, or the write is held for `T_self`. The
/// statement is fenced, so a send after one that committed with a lost reply
/// changes nothing.
///
/// Effects: the write is held in `ends` while the sends run; at
/// [`HeldStatementWrite::ReachedSelfStop`] and
/// [`HeldStatementWrite::StoreAtBound`] the worker was asked to stop by the
/// liveness rule. Writes only through `send`; does not log the final
/// outcome (the caller does, with its subject).
pub async fn write_held_statement<T, F, Fut>(
    ends: &HeldEnds,
    subject: EndSubject,
    mut send: F,
) -> HeldStatementWrite<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, BrokerError>>,
{
    let held = ends.hold(subject, STATEMENT_HELD_BYTES);
    let mut place = ResendPlace::NotTaken;
    let mut sends: u32 = 0;
    let mut since_regain = FailedSinceRegain::start(held.regains().last());
    loop {
        match held.time_left(Instant::now()) {
            HoldTimeLeft::Left(_) => {}
            HoldTimeLeft::ReachedSelfStop => {
                return HeldStatementWrite::ReachedSelfStop {
                    stop: held.stop_past_self_stop(),
                    sends,
                }
            }
        }
        sends = sends.saturating_add(1);
        match send().await {
            Ok(answer) => return HeldStatementWrite::Written(answer),
            Err(error) if error.is_retryable() => {
                database_seen_by(&error).note_for(&held);
                match place.take(&held, &error) {
                    Ok(()) => note_failed_send(&held, sends, sends, &error),
                    Err(at_bound) => {
                        return HeldStatementWrite::StoreAtBound {
                            stop: at_bound.stop_of(subject),
                            sends,
                        }
                    }
                }
            }
            Err(error) => return HeldStatementWrite::Refused { error, sends },
        }
        since_regain = match wait_before_resend(&held, since_regain).await {
            ResendWait::SendNow(since) => since,
            ResendWait::ReachedSelfStop => {
                return HeldStatementWrite::ReachedSelfStop {
                    stop: held.stop_past_self_stop(),
                    sends,
                }
            }
        };
    }
}

/// What the failure `error` of a held statement says of the database. Only the
/// failure of a statement can be such an answer. Pure.
fn database_seen_by(error: &BrokerError) -> DatabaseSeen {
    let BrokerError::Statement(failure) = error else {
        return DatabaseSeen::NoSuchAnswer;
    };
    DatabaseSeen::of(
        failure.database_answered_and_same_send_can_work(),
        failure.waited_in_the_server(),
    )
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
        } => match error {
            EndBatchWriteError::RowUnstorable { fault, detail } => SendAnswer::Unstorable {
                item,
                next_batching,
                fault,
                detail,
            },
            error @ EndBatchWriteError::Refused { .. } if !error.is_retryable() => {
                SendAnswer::RefusedByTheDatabase {
                    item,
                    next_batching,
                    error,
                }
            }
            error @ (EndBatchWriteError::NotSent { .. }
            | EndBatchWriteError::Refused { .. }
            | EndBatchWriteError::OutcomeUnknown { .. }
            | EndBatchWriteError::CancelledAtDeadline
            | EndBatchWriteError::Validation(_)
            | EndBatchWriteError::ContractBroken { .. }) => {
                match (error.is_retryable(), state_after(&error)) {
                    (true, this_send) => SendAnswer::MayClear {
                        item,
                        next_batching,
                        this_send,
                        cause: ResendCause::Failed(error),
                    },
                    (false, _) => SendAnswer::Refused(error),
                }
            }
        },
        SubmitOutcome::LockHeld { item } => SendAnswer::MayClear {
            item,
            next_batching: RowBatching::AfterHeldLock,
            this_send: SpanEndState::RowUnchanged,
            cause: ResendCause::LockHeld,
        },
        SubmitOutcome::QueueFull { item } => SendAnswer::MayClear {
            item,
            next_batching: batching,
            this_send: SpanEndState::RowUnchanged,
            cause: ResendCause::QueueFull,
        },
        SubmitOutcome::SpanEndedInQueue { item, last_answer } => SendAnswer::SpanEndedInQueue {
            item,
            batching,
            last_answer,
        },
        SubmitOutcome::Closed => SendAnswer::BatcherClosed,
    }
}

/// The state of the row after a failed send. A send whose outcome is not
/// known, or that the server cancelled at its deadline (the cancel may meet
/// the commit), may have committed. Pure.
fn state_after(error: &EndBatchWriteError) -> SpanEndState {
    match error {
        EndBatchWriteError::NotSent { .. }
        | EndBatchWriteError::Refused { .. }
        | EndBatchWriteError::RowUnstorable { .. }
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

/// The wait before the next send, given the wait of the backoff
/// ([`wait_after`]) and the `time_left` to the self-stop bound of the end.
/// Pure.
///
/// With at least twice [`END_RESEND_FIRST_WAIT`] left, the wait is at most
/// half of the time left, so a send follows before the bound whatever the
/// backoff is. With less left, a timed send has no room: the wait is at most
/// the time left, and the end waits up to the bound unless a confirmation of
/// liveness wakes it.
fn wait_within_span(backoff: Duration, time_left: Duration) -> Duration {
    match time_left >= END_RESEND_FIRST_WAIT.saturating_mul(2) {
        true => backoff.min(time_left / 2),
        false => backoff.min(time_left),
    }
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
/// was `since`: [`wait_after`] within the time left ([`wait_within_span`]).
/// It listens for a confirmation of liveness after a loss before it reads the
/// record of the last one, so no confirmation falls between the read and the
/// wait. A new confirmation cuts the wait; the end then waits its reconnect
/// jitter. A wake of the confirmation that the count already started from
/// cuts nothing.
async fn wait_before_resend(held: &HeldEnd, since: FailedSinceRegain) -> ResendWait {
    let regains = held.regains();
    let woken = regains.regained();
    let since = since.after_failed_send(regains.last());
    let left = match held.time_left(Instant::now()) {
        HoldTimeLeft::Left(left) => left,
        HoldTimeLeft::ReachedSelfStop => return ResendWait::ReachedSelfStop,
    };
    let sleep = tokio::time::sleep(wait_within_span(wait_after(since.sends), left));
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
