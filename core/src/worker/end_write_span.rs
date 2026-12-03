//! The end-write span: how long the worker keeps the end of an attempt and
//! sends its write again.
//!
//! - The outcome writer reads each end once. At the read it reserves the
//!   end in the held ends ([`EndHolding::hold`]) with the byte length of its
//!   stored payload. A reservation that holds the end gives it the span
//!   [`EndWriteSpan::Until`] of `min(RB, F)`: `RB` is the worker's liveness
//!   regain bound, `F` is `finalizing_stale_threshold_ms`. The span starts
//!   at the read.
//! - An end that is not held (no held results budget, the held ends at the
//!   seat count, or a payload larger than the free bytes) gets
//!   [`EndWriteSpan::SingleSend`]: one send at once, whose span is
//!   [`SingleSendSpan`], `min(I, F)` from the read. A plain success that
//!   cannot be sent within it in the queue of the finalize batcher is
//!   answered as not sent. It is never dropped before that send, and it
//!   counts for liveness until that send ends ([`UnheldEndSend`]). One
//!   exception to the one send: a send that the database refused because a
//!   history leaf is missing ([`HistoryLeafRefusal::LeafMissing`], SQLSTATE
//!   `55H01`) is a definite refusal from a database that is up, so the end
//!   is sent again within the same span, with the waits of a held end. A
//!   send that was not sent or whose outcome is unknown (the outage cases)
//!   is never sent again: the worker holds no result through an outage.
//! - [`send_within_span`] is the one send loop. Each send has the end-write
//!   deadline `min(I, time left in the span)`. Between two sends it waits
//!   [`END_SEND_FIRST_WAIT`], doubled after each failed send, at most
//!   [`END_SEND_LONGEST_WAIT`], at most half of the time left in the span
//!   while twice [`END_SEND_FIRST_WAIT`] or more is left
//!   ([`wait_within_span`]), and wakes early when the liveness lock is
//!   confirmed again after a loss; a woken end then waits its reconnect
//!   jitter, a random time in `[0, min(J, left / 2)]`
//!   ([`reconnect_jitter`]), before its send. Such a confirmation also
//!   starts the waits again: the wait after the next failed send is
//!   [`END_SEND_FIRST_WAIT`], for an end that the confirmation woke and for
//!   an end that was in a send at the confirmation ([`FailedSinceRegain`]).
//!   The wait listens for a confirmation before it reads the record of the
//!   last one, so a confirmation that lands just before a wait starts wakes
//!   that wait ([`WaitBeforeNextSend`]).
//!   The span bounds the count of sends; no count constant applies, apart
//!   from the sends of a stage that hands over to another stage
//!   ([`StageSends::AtMost`]).
//! - A span that ends is a named outcome ([`StageOutcome::SpanEnded`]) with
//!   the state of the row after the sends of the end, never a silent drop.
//!   Once a send of the end may have committed, the state stays
//!   [`SpanEndState::CommitUnknown`], across both stages of a write.
//! - A stage after an earlier stage of the same end ([`StageStart::After`])
//!   sends nothing when the span ended before it starts.

use std::future::Future;
use std::num::NonZeroU32;
use std::time::Duration;

use tokio::sync::futures::Notified;
use tokio::time::Instant;

use crate::core::config::ByteSize;
use crate::core::history::errors::HistoryLeafRefusal;
use crate::events::SpanEndState;
use crate::telemetry::worker::WorkerTelemetry;
use crate::worker::execution::{FinalizeError, WriteFailure};
use crate::worker::held_ends::{
    HeldEndTicket, HeldEnds, HeldEndsCapacity, Reservation, UnheldEndSend,
};
use crate::worker::liveness::LIVENESS_PROBE_INTERVAL;
use crate::worker::reconnect_flush::{reconnect_jitter, LastRegain};

#[cfg(test)]
mod tests;

/// The first wait between two sends of one end.
pub(crate) const END_SEND_FIRST_WAIT: Duration = Duration::from_millis(500);

/// The longest wait between two sends of one end: one liveness probe
/// interval. The worker learns that the database answers again at its next
/// lock confirmation, which wakes the ends at once; a longer wait would only
/// delay a write after the database is back. After that confirmation the
/// waits start again from [`END_SEND_FIRST_WAIT`].
pub(crate) const END_SEND_LONGEST_WAIT: Duration = LIVENESS_PROBE_INTERVAL;

/// `min(RB, F)`: the span of a held end. Built only by
/// [`HeldSpan::of_config`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HeldSpan(Duration);

impl HeldSpan {
    /// The span of the held ends of a worker whose liveness regain bound is
    /// `regain_bound` and whose `finalizing_stale_threshold_ms` is
    /// `finalizing_stale_threshold`. Pure.
    ///
    /// Past `RB` the worker exits 79, so no send can come later. Past `F`
    /// the reaper may recover a row with a finalizing marker, so a later
    /// send races the reaper for nothing.
    pub(crate) fn of_config(
        regain_bound: Duration,
        finalizing_stale_threshold: Duration,
    ) -> HeldSpan {
        HeldSpan(regain_bound.min(finalizing_stale_threshold))
    }

    /// The length of the span.
    pub(crate) const fn get(self) -> Duration {
        self.0
    }
}

/// `min(I, F)`: the span of the one send of an end that is not held, from
/// its read. Built only by [`SingleSendSpan::of_config`].
///
/// The send must start and end within `I`, the end-write deadline of a
/// statement with no span cut: a plain success that waits in the queue of
/// the finalize batcher past this span is answered as not sent, never sent
/// late. So the one send of an end that is not held ends within `I` plus
/// `E` after its read, and the outcome write drain needs no longer term for
/// it. A send again after a missing history leaf (module doc) has the time
/// left in the same span as its deadline, so the sends of the end also end
/// within `I` plus `E` after its read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SingleSendSpan(Duration);

impl SingleSendSpan {
    /// The span of the one send of a worker whose end-write statement bound
    /// is `statement_bound` (`I`) and whose `finalizing_stale_threshold_ms`
    /// is `finalizing_stale_threshold` (`F`). Pure.
    ///
    /// Past `F` the reaper may recover a row with a finalizing marker, so a
    /// later send races the reaper for nothing.
    pub(crate) fn of_config(
        statement_bound: Duration,
        finalizing_stale_threshold: Duration,
    ) -> SingleSendSpan {
        SingleSendSpan(statement_bound.min(finalizing_stale_threshold))
    }

    /// The length of the span.
    pub(crate) const fn get(self) -> Duration {
        self.0
    }
}

/// The time a worker keeps an attempt end and sends its write again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndWriteSpan {
    /// A held end: sends until this time after the read of the end.
    Until(Duration),
    /// An end that is not held: one send at once, bounded by its deadline.
    SingleSend,
}

/// Why an end is not held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotHeldCause {
    /// The worker has no held results budget (`OutageTolerance::None`).
    NoBudget,
    /// The held ends are at the seat count.
    HeldEndsFull { capacity: HeldEndsCapacity },
    /// The payload does not fit the free bytes of the budget.
    DoesNotFit { free: ByteSize, needed: ByteSize },
}

/// How one end is kept while its write is sent. Built once, when the writer
/// reads the end ([`EndHolding::hold`]).
#[derive(Debug)]
pub(crate) enum EndHold {
    /// The end is held: its ticket counts it in the held ends until the
    /// hold drops. Sends until `ends_at`.
    Held {
        /// Held for its drop: it gives the count and bytes back.
        _ticket: HeldEndTicket,
        length: Duration,
        ends_at: Instant,
    },
    /// The end is not held: one send, with `single_send_bound`
    /// ([`SingleSendSpan`], `min(I, F)`) as the time left in its span. A
    /// send refused because a history leaf is missing is sent again until
    /// `ends_at`, the read plus `single_send_bound`. Counted for liveness
    /// until the hold drops.
    NotHeld {
        cause: NotHeldCause,
        single_send_bound: Duration,
        ends_at: Instant,
        /// Held for its drop: it ends the liveness count of the send.
        _liveness: UnheldEndSend,
    },
}

impl std::fmt::Display for EndHold {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EndHold::Held { length, .. } => write!(formatter, "held for {length:?}"),
            EndHold::NotHeld { cause, .. } => write!(formatter, "not held ({cause:?}): one send"),
        }
    }
}

impl EndHold {
    /// The span of this end.
    pub(crate) fn span(&self) -> EndWriteSpan {
        match self {
            EndHold::Held { length, .. } => EndWriteSpan::Until(*length),
            EndHold::NotHeld { .. } => EndWriteSpan::SingleSend,
        }
    }

    /// Whether the end is held in the held ends.
    #[cfg(test)]
    pub(crate) fn is_held(&self) -> bool {
        match self {
            EndHold::Held { .. } => true,
            EndHold::NotHeld { .. } => false,
        }
    }

    /// The time left in the span for a send that starts now, after the
    /// sends `sent` of the end, or `None` when no send may start: a span
    /// that ended, or an end that is not held after a send that failed for
    /// another cause than a missing history leaf. Reads the monotonic clock.
    fn span_left(&self, sent: SentSoFar) -> Option<Duration> {
        let left_until = |ends_at: &Instant| {
            ends_at
                .checked_duration_since(Instant::now())
                .filter(|left| !left.is_zero())
        };
        match (self, sent) {
            (EndHold::Held { ends_at, .. }, _) => left_until(ends_at),
            (
                EndHold::NotHeld {
                    single_send_bound, ..
                },
                SentSoFar::Nothing,
            ) => Some(*single_send_bound),
            (
                EndHold::NotHeld { ends_at, .. },
                SentSoFar::Failed {
                    last: HistoryLeafRefusal::LeafMissing,
                },
            ) => left_until(ends_at),
            (
                EndHold::NotHeld { .. },
                SentSoFar::Failed {
                    last: HistoryLeafRefusal::OtherCause,
                },
            ) => None,
        }
    }
}

/// The sends of an end so far, for the time left for one more send
/// ([`EndHold::span_left`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SentSoFar {
    /// No send yet.
    Nothing,
    /// One send or more, each failed with an error that may clear; the last
    /// one failed with `last`.
    Failed { last: HistoryLeafRefusal },
}

impl SentSoFar {
    /// After the failed send whose error is `error`. Pure.
    fn after(error: &FinalizeError) -> SentSoFar {
        SentSoFar::Failed {
            last: error.leaf_refusal,
        }
    }
}

/// What an outcome writer holds the ends of its worker with: the held ends,
/// the span of a held end, and the bound of the one send of an end that is
/// not held.
#[derive(Clone, Debug)]
pub(crate) struct EndHolding {
    ends: HeldEnds,
    held_span: HeldSpan,
    /// `min(I, F)`: the time left in the span of the one send of an end that
    /// is not held.
    single_send_bound: Duration,
}

impl EndHolding {
    /// The holding of a worker with `ends`, `held_span`, and `single_send`
    /// for the one send of an end that is not held.
    pub(crate) fn new(
        ends: HeldEnds,
        held_span: HeldSpan,
        single_send: SingleSendSpan,
    ) -> EndHolding {
        EndHolding {
            ends,
            held_span,
            single_send_bound: single_send.get(),
        }
    }

    /// The held ends.
    pub(crate) fn ends(&self) -> &HeldEnds {
        &self.ends
    }

    /// Hold an end read now whose stored payload is `needed` bytes. An end
    /// that is not held counts for liveness from now until its hold drops;
    /// it is counted in `horsies.finalize.unheld_ends` of `telemetry`. Never
    /// waits.
    pub(crate) fn hold(&self, needed: ByteSize, telemetry: &WorkerTelemetry) -> EndHold {
        let not_held = |cause: NotHeldCause| {
            telemetry.end_not_held();
            EndHold::NotHeld {
                cause,
                single_send_bound: self.single_send_bound,
                ends_at: Instant::now() + self.single_send_bound,
                _liveness: self.ends.unheld_send(),
            }
        };
        match self.ends.reserve(needed) {
            Reservation::Held(ticket) => {
                let length = self.held_span.get();
                EndHold::Held {
                    _ticket: ticket,
                    length,
                    ends_at: Instant::now() + length,
                }
            }
            Reservation::HeldEndsFull { capacity } => {
                not_held(NotHeldCause::HeldEndsFull { capacity })
            }
            Reservation::DoesNotFit { free, needed } => {
                not_held(NotHeldCause::DoesNotFit { free, needed })
            }
            Reservation::NoBudget => not_held(NotHeldCause::NoBudget),
        }
    }
}

/// How many sends one stage of a write may take inside the span.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StageSends {
    /// Sends until the span ends.
    WithinSpan,
    /// At most this many sends; then the stage hands over to the next one
    /// (the `TASK_TIMEOUT` write hands over to its crash-recovery form).
    AtMost(NonZeroU32),
}

/// One send of a stage: its number in the stage (the first is 0) and the
/// time left in the span for its deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EndSend {
    pub(crate) number: u32,
    pub(crate) span_left: Duration,
}

/// Where the wait after a failed send ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitEnd {
    /// Before the span end: a timed send follows the wait.
    BeforeSpanEnd,
    /// At the span end: no timed send follows. Only a confirmation of the
    /// liveness lock after a loss, which wakes the wait, can bring a send.
    AtSpanEnd,
}

/// A send that failed and is sent again after `wait`, or not sent again
/// when `wait_end` is [`WaitEnd::AtSpanEnd`] and no wake comes.
#[derive(Debug)]
pub(crate) struct SendAgain<'a> {
    /// The sends of the stage so far, the failed one included.
    pub(crate) sends: u32,
    pub(crate) error: &'a FinalizeError,
    pub(crate) wait: Duration,
    pub(crate) wait_end: WaitEnd,
}

/// The sends of an end so far, every one failed with an error that may
/// clear: their count, what they left of the row, and the last error.
#[derive(Debug)]
pub(crate) struct FailedSends {
    pub(crate) sends: u32,
    /// [`SpanEndState::CommitUnknown`] once any of the sends may have
    /// committed.
    pub(crate) left: SpanEndState,
    pub(crate) error: FinalizeError,
}

/// Where a stage starts in the sends of its end.
#[derive(Debug)]
pub(crate) enum StageStart {
    /// The first stage: no send before it.
    First,
    /// A stage after an earlier stage of the same end spent its sends.
    After(FailedSends),
}

/// What the sends of one stage came to.
#[derive(Debug)]
pub(crate) enum StageOutcome<T> {
    /// A send applied, or was refused by the fence; its answer.
    Applied(T),
    /// A send failed with an error that no send can clear.
    Refused { error: FinalizeError },
    /// The span ended before a send applied: every send failed with an
    /// error that may clear, or a send of an end that is not held failed
    /// for another cause than a missing history leaf, or the span ended
    /// before a later stage started. `failed` holds the sends of the whole
    /// end.
    SpanEnded(FailedSends),
    /// The stage took its [`StageSends::AtMost`] sends, each failed with an
    /// error that may clear, and the span has time left. `failed` holds the
    /// sends of the whole end, for the next stage ([`StageStart::After`]).
    StageSendsSpent(FailedSends),
}

/// The wait after the `sends`-th failed send of a stage since the count of
/// [`FailedSinceRegain`] started (the first is 1): [`END_SEND_FIRST_WAIT`]
/// doubled per failed send before it, at most [`END_SEND_LONGEST_WAIT`].
/// Pure.
pub(crate) fn wait_after(sends: u32) -> Duration {
    let doublings = sends.saturating_sub(1).min(u32::BITS - 1);
    let factor = 1_u32.checked_shl(doublings).unwrap_or(u32::MAX);
    END_SEND_FIRST_WAIT
        .saturating_mul(factor)
        .min(END_SEND_LONGEST_WAIT)
}

/// The wait before the next send, given the wait of the backoff
/// ([`wait_after`]) and the `time_left` in the span. Pure.
///
/// With at least twice [`END_SEND_FIRST_WAIT`] left, the wait is at most
/// half of the time left, so a send follows inside the span whatever the
/// backoff is. With less left, a timed send has no room: the wait is at
/// most the time left, and the end waits to the span end unless a
/// confirmation of the liveness lock wakes it.
pub(crate) fn wait_within_span(backoff: Duration, time_left: Duration) -> Duration {
    match time_left >= END_SEND_FIRST_WAIT.saturating_mul(2) {
        true => backoff.min(time_left / 2),
        false => backoff.min(time_left),
    }
}

/// Where a `wait` ends, with `time_left` in the span at its start. Pure.
pub(crate) fn wait_end_of(wait: Duration, time_left: Duration) -> WaitEnd {
    match wait >= time_left {
        true => WaitEnd::AtSpanEnd,
        false => WaitEnd::BeforeSpanEnd,
    }
}

/// The failed sends of a stage since the last confirmation of the liveness
/// lock after a loss: the count that sets the next wait ([`wait_after`]).
///
/// The waits grow while the database does not answer. At a confirmation
/// after a loss the worker learns that the database answers again, so the
/// count starts again: the wait after the next failed send is
/// [`END_SEND_FIRST_WAIT`]. This holds for an end that the confirmation
/// woke in its wait and for an end that was in a send at the confirmation.
/// A send that fails after the confirmation (for example, a statement
/// cancelled at its deadline on a loaded database) is sent again soon; no
/// later wake would cut its wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FailedSinceRegain {
    /// The record of the last confirmation that the count runs from.
    regain: LastRegain,
    /// The failed sends of the stage since `regain`.
    sends: u32,
}

impl FailedSinceRegain {
    /// No failed send yet, with `regain` the record at the start of the
    /// stage: a confirmation before the stage starts nothing again. Pure.
    fn start(regain: LastRegain) -> FailedSinceRegain {
        FailedSinceRegain { regain, sends: 0 }
    }

    /// The count after one more failed send, with `regain` the record at
    /// its failure. The record changes only at a new confirmation, so a
    /// record other than the one the count runs from is a confirmation
    /// since the last failed send of the stage (or since its start), in a
    /// wait or in this send: this send is the first since. Pure.
    fn after_failed_send(self, regain: LastRegain) -> FailedSinceRegain {
        match regain == self.regain {
            true => FailedSinceRegain {
                regain,
                sends: self.sends.saturating_add(1),
            },
            false => FailedSinceRegain { regain, sends: 1 },
        }
    }

    /// The wait before the next send. Pure.
    fn wait(self) -> Duration {
        wait_after(self.sends)
    }
}

/// The state of the row after a failed send that may clear. Pure.
fn state_after(failure: WriteFailure) -> Option<SpanEndState> {
    match failure {
        WriteFailure::RowUnchanged => Some(SpanEndState::RowUnchanged),
        WriteFailure::CommitUnknown => Some(SpanEndState::CommitUnknown),
        WriteFailure::Refused => None,
    }
}

/// What the sends of an end left after one more failed send: a send that
/// may have committed keeps the commit unknown whatever the sends after it
/// left. [`SpanEndState::RowUnchanged`] is the state before any send. Pure.
pub(crate) fn left_after(earlier: SpanEndState, this_send: SpanEndState) -> SpanEndState {
    match (earlier, this_send) {
        (SpanEndState::CommitUnknown, _) | (_, SpanEndState::CommitUnknown) => {
            SpanEndState::CommitUnknown
        }
        (SpanEndState::RowUnchanged, SpanEndState::RowUnchanged) => SpanEndState::RowUnchanged,
    }
}

/// The wait of an end that a confirmation of the liveness lock after a loss
/// woke, before its next send: [`reconnect_jitter`] of the span that `hold`
/// has left now, with the fraction that `wake` draws (uniform on a worker).
/// An end with no span left waits nothing.
async fn wait_reconnect_jitter(hold: &EndHold, sent: SentSoFar, wake: &HeldEnds) {
    match hold.span_left(sent) {
        Some(span_left) => {
            let fraction = wake.reconnect_jitter_fraction();
            tokio::time::sleep(reconnect_jitter(span_left, fraction)).await;
        }
        None => {}
    }
}

/// The wait before the next send of a stage, after a failed send that may
/// clear: its length, the count of failed sends that sets the wait after
/// the next failed send, and the wake that cuts it.
///
/// [`WaitBeforeNextSend::after_failed_send`] listens for a confirmation of
/// the liveness lock after a loss before it reads the record of the last
/// one. A confirmation that lands before the read starts the count again
/// ([`FailedSinceRegain`]); a confirmation that lands after the read wakes
/// the wait. So no confirmation falls between the read and the wait.
///
/// A confirmation records itself before it wakes ([`LockRegains::note`]),
/// so the read can see a confirmation whose wake comes after the listener:
/// that wake belongs to a confirmation that the count already started
/// from, and [`WaitBeforeNextSend::wait_out`] listens again and keeps
/// waiting.
///
/// [`LockRegains::note`]: crate::worker::reconnect_flush::LockRegains::note
struct WaitBeforeNextSend<'a> {
    since_regain: FailedSinceRegain,
    /// [`FailedSinceRegain::wait`] within the time left in the span
    /// ([`wait_within_span`]).
    wait: Duration,
    /// Where `wait` ends ([`wait_end_of`]).
    wait_end: WaitEnd,
    /// Completes at the first wake of a confirmation after a loss after the
    /// listener was made, before the read.
    woken: Notified<'a>,
    /// The held ends whose confirmations wake the wait.
    wake: &'a HeldEnds,
}

impl<'a> WaitBeforeNextSend<'a> {
    /// The wait after one more failed send of a stage whose count was
    /// `since_regain`, with `time_left` in the span. Listens on `wake`
    /// first, then reads its record. Never waits.
    fn after_failed_send(
        wake: &'a HeldEnds,
        since_regain: FailedSinceRegain,
        time_left: Duration,
    ) -> WaitBeforeNextSend<'a> {
        let woken = wake.lock_regained();
        let since_regain = since_regain.after_failed_send(wake.last_lock_regain());
        let wait = wait_within_span(since_regain.wait(), time_left);
        WaitBeforeNextSend {
            since_regain,
            wait,
            wait_end: wait_end_of(wait, time_left),
            woken,
            wake,
        }
    }

    /// What `send_again` is told of the `sends`-th failed send of the stage,
    /// which failed with `error`. Pure.
    fn report<'e>(&self, sends: u32, error: &'e FinalizeError) -> SendAgain<'e> {
        SendAgain {
            sends,
            error,
            wait: self.wait,
            wait_end: self.wait_end,
        }
    }

    /// Wait, or less when a new confirmation after a loss wakes the wait; a
    /// woken end of `hold`, after the sends `sent` of the end, then waits
    /// its reconnect jitter ([`wait_reconnect_jitter`]). Returns the count
    /// for the wait after the next failed send.
    ///
    /// A wake is of a new confirmation when the record differs from the
    /// one the count runs from. A wake of the confirmation that the count
    /// already started from cuts nothing: the wait listens again, then
    /// reads the record again, and goes on to the end of its one sleep. So
    /// the loop ends at the end of the sleep or at a new confirmation, and
    /// each turn takes one wake.
    async fn wait_out(self, hold: &EndHold, sent: SentSoFar) -> FailedSinceRegain {
        let WaitBeforeNextSend {
            since_regain,
            wait,
            wait_end: _,
            woken,
            wake,
        } = self;
        let sleep = tokio::time::sleep(wait);
        tokio::pin!(sleep);
        tokio::pin!(woken);
        loop {
            tokio::select! {
                () = &mut sleep => return since_regain,
                () = &mut woken => {
                    woken.set(wake.lock_regained());
                    match wake.last_lock_regain() == since_regain.regain {
                        // The wake of the confirmation that the count
                        // already started from: wait on.
                        true => {}
                        false => {
                            wait_reconnect_jitter(hold, sent, wake).await;
                            return since_regain;
                        }
                    }
                }
            }
        }
    }
}

/// Send one stage of an end write within the span of `hold`: the one send
/// loop of the end path.
///
/// `start` says what earlier stages of the end sent; `send` makes one send
/// with its [`EndSend`]; `send_again` is told of each failed send that is
/// sent again, before its wait. `wake` wakes a wait when the liveness lock
/// is confirmed again after a loss; the woken send then waits its reconnect
/// jitter ([`wait_reconnect_jitter`]). The record of the last such
/// confirmation in `wake` starts the waits again from
/// [`END_SEND_FIRST_WAIT`] ([`FailedSinceRegain`]); the wait after a failed
/// send listens before it reads that record ([`WaitBeforeNextSend`]).
///
/// Outcomes: [`StageOutcome::Applied`] at the first send that answers;
/// [`StageOutcome::Refused`] at the first send whose error no send can clear;
/// [`StageOutcome::SpanEnded`] when no send may start (span ended, or a send
/// of an end that is not held failed for another cause than a missing
/// history leaf), also before the first send of a
/// stage [`StageStart::After`] an earlier one; [`StageOutcome::StageSendsSpent`]
/// after the sends of [`StageSends::AtMost`]. The state of the row that
/// these outcomes carry covers every send of the end. Writes nothing itself;
/// holds the end only through `hold`, which the caller owns.
pub(crate) async fn send_within_span<T, S, Fut, A>(
    hold: &EndHold,
    start: StageStart,
    stage: StageSends,
    wake: &HeldEnds,
    mut send: S,
    mut send_again: A,
) -> StageOutcome<T>
where
    S: FnMut(EndSend) -> Fut,
    Fut: Future<Output = Result<T, FinalizeError>>,
    A: FnMut(SendAgain<'_>),
{
    let (sends_before, mut left, mut span_left) = match start {
        // A first stage starts at the read of its end, so its span has time
        // left; a span that ended in the instant before the start gives the
        // first send no time, so it is not sent and leaves the row unchanged.
        StageStart::First => (
            0,
            SpanEndState::RowUnchanged,
            hold.span_left(SentSoFar::Nothing).unwrap_or(Duration::ZERO),
        ),
        StageStart::After(earlier) => match hold.span_left(SentSoFar::after(&earlier.error)) {
            Some(span_left) => (earlier.sends, earlier.left, span_left),
            None => return StageOutcome::SpanEnded(earlier),
        },
    };
    let mut sends: u32 = 0;
    let mut since_regain = FailedSinceRegain::start(wake.last_lock_regain());
    loop {
        let error = match send(EndSend {
            number: sends,
            span_left,
        })
        .await
        {
            Ok(answer) => return StageOutcome::Applied(answer),
            Err(error) => error,
        };
        sends += 1;
        let Some(this_send) = state_after(error.failure) else {
            return StageOutcome::Refused { error };
        };
        left = left_after(left, this_send);
        let failed = |error: FinalizeError| FailedSends {
            sends: sends_before + sends,
            left,
            error,
        };
        let spent = match stage {
            StageSends::WithinSpan => false,
            StageSends::AtMost(most) => sends >= most.get(),
        };
        let sent = SentSoFar::after(&error);
        match (hold.span_left(sent), spent) {
            (None, _) => return StageOutcome::SpanEnded(failed(error)),
            (Some(_), true) => return StageOutcome::StageSendsSpent(failed(error)),
            (Some(time_left), false) => {
                let next = WaitBeforeNextSend::after_failed_send(wake, since_regain, time_left);
                send_again(next.report(sends, &error));
                since_regain = next.wait_out(hold, sent).await;
            }
        }
        span_left = match hold.span_left(sent) {
            Some(time_left) => time_left,
            None => return StageOutcome::SpanEnded(failed(error)),
        };
    }
}
