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
//!   [`EndWriteSpan::SingleSend`]: one send at once, whose end-write
//!   deadline is `min(I, F)`. It is never dropped before that send.
//! - [`send_within_span`] is the one send loop. Each send has the end-write
//!   deadline `min(I, time left in the span)`. Between two sends it waits
//!   [`END_SEND_FIRST_WAIT`], doubled after each failed send, at most
//!   [`END_SEND_LONGEST_WAIT`], and wakes early when the liveness lock is
//!   confirmed again after a loss. The span bounds the count of sends; no
//!   count constant applies, apart from the sends of a stage that hands over
//!   to another stage ([`StageSends::AtMost`]).
//! - A span that ends is a named outcome ([`StageOutcome::SpanEnded`]) with
//!   the state of the row after the last send, never a silent drop.

use std::future::Future;
use std::num::NonZeroU32;
use std::time::Duration;

use tokio::time::Instant;

use crate::core::config::ByteSize;
use crate::events::SpanEndState;
use crate::telemetry::worker::WorkerTelemetry;
use crate::worker::execution::{FinalizeError, WriteFailure};
use crate::worker::held_ends::{HeldEndTicket, HeldEnds, HeldEndsCapacity, Reservation};
use crate::worker::liveness::LIVENESS_PROBE_INTERVAL;

#[cfg(test)]
mod tests;

/// The first wait between two sends of one end.
pub(crate) const END_SEND_FIRST_WAIT: Duration = Duration::from_millis(500);

/// The longest wait between two sends of one end: one liveness probe
/// interval. The worker learns that the database answers again at its next
/// lock confirmation, which wakes the ends at once; a longer wait would only
/// delay a write after the database is back.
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
    /// The end is not held: one send, whose deadline has
    /// `single_send_bound` (`F`) as the time left in its span.
    NotHeld {
        cause: NotHeldCause,
        single_send_bound: Duration,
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

    /// The time left in the span for a send that starts now, or `None` when
    /// no send may start: a held span that ended, or an end that is not held
    /// after its one send. Reads the monotonic clock.
    fn span_left(&self, sends_done: u32) -> Option<Duration> {
        match (self, sends_done) {
            (EndHold::Held { ends_at, .. }, _) => ends_at
                .checked_duration_since(Instant::now())
                .filter(|left| !left.is_zero()),
            (
                EndHold::NotHeld {
                    single_send_bound, ..
                },
                0,
            ) => Some(*single_send_bound),
            (EndHold::NotHeld { .. }, _) => None,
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
    /// `F`: the time left in the span of the one send of an end that is not
    /// held. Its deadline is `min(I, F)`.
    single_send_bound: Duration,
}

impl EndHolding {
    /// The holding of a worker with `ends`, `held_span`, and
    /// `finalizing_stale_threshold` (`F`).
    pub(crate) fn new(
        ends: HeldEnds,
        held_span: HeldSpan,
        finalizing_stale_threshold: Duration,
    ) -> EndHolding {
        EndHolding {
            ends,
            held_span,
            single_send_bound: finalizing_stale_threshold,
        }
    }

    /// The held ends.
    pub(crate) fn ends(&self) -> &HeldEnds {
        &self.ends
    }

    /// Hold an end read now whose stored payload is `needed` bytes. Counts
    /// `horsies.finalize.unheld_ends` in `telemetry` for an end that is not
    /// held. Never waits.
    pub(crate) fn hold(&self, needed: ByteSize, telemetry: &WorkerTelemetry) -> EndHold {
        let not_held = |cause: NotHeldCause| {
            telemetry.end_not_held();
            EndHold::NotHeld {
                cause,
                single_send_bound: self.single_send_bound,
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

/// A send that failed and is sent again after `wait`.
#[derive(Debug)]
pub(crate) struct SendAgain<'a> {
    /// The sends of the stage so far, the failed one included.
    pub(crate) sends: u32,
    pub(crate) error: &'a FinalizeError,
    pub(crate) wait: Duration,
}

/// What the sends of one stage came to.
#[derive(Debug)]
pub(crate) enum StageOutcome<T> {
    /// A send applied, or was refused by the fence; its answer.
    Applied(T),
    /// A send failed with an error that no send can clear.
    Refused { error: FinalizeError },
    /// The span ended before a send applied: every send failed with an
    /// error that may clear, or the one send of an end that is not held
    /// failed. `last_send` is what the last send left.
    SpanEnded {
        last_send: SpanEndState,
        sends: u32,
        error: FinalizeError,
    },
    /// The stage took its [`StageSends::AtMost`] sends, each failed with an
    /// error that may clear, and the span has time left.
    StageSendsSpent { error: FinalizeError },
}

/// The wait after the `sends`-th failed send of a stage (the first is 1):
/// [`END_SEND_FIRST_WAIT`] doubled per failed send before it, at most
/// [`END_SEND_LONGEST_WAIT`]. Pure.
pub(crate) fn wait_after(sends: u32) -> Duration {
    let doublings = sends.saturating_sub(1).min(u32::BITS - 1);
    let factor = 1_u32.checked_shl(doublings).unwrap_or(u32::MAX);
    END_SEND_FIRST_WAIT
        .saturating_mul(factor)
        .min(END_SEND_LONGEST_WAIT)
}

/// The state of the row after a failed send that may clear. Pure.
fn state_after(failure: WriteFailure) -> Option<SpanEndState> {
    match failure {
        WriteFailure::RowUnchanged => Some(SpanEndState::RowUnchanged),
        WriteFailure::CommitUnknown => Some(SpanEndState::CommitUnknown),
        WriteFailure::Refused => None,
    }
}

/// Send one stage of an end write within the span of `hold`: the one send
/// loop of the end path.
///
/// `send` makes one send with its [`EndSend`]; `send_again` is told of each
/// failed send that is sent again, before its wait. `wake` wakes a wait when
/// the liveness lock is confirmed again after a loss.
///
/// Outcomes: [`StageOutcome::Applied`] at the first send that answers;
/// [`StageOutcome::Refused`] at the first send whose error no send can clear;
/// [`StageOutcome::SpanEnded`] when no send may start (span ended, or the one
/// send of an end that is not held failed); [`StageOutcome::StageSendsSpent`]
/// after the sends of [`StageSends::AtMost`]. Writes nothing itself; holds
/// the end only through `hold`, which the caller owns.
pub(crate) async fn send_within_span<T, S, Fut, A>(
    hold: &EndHold,
    sends_before: u32,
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
    let mut sends: u32 = 0;
    // A stage starts while its end may send; a span that ended in the
    // instant before the start gives the first send no time, so it is not
    // sent and the span ends with the row unchanged.
    let mut span_left = hold.span_left(sends_before).unwrap_or(Duration::ZERO);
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
        let Some(last_send) = state_after(error.failure) else {
            return StageOutcome::Refused { error };
        };
        let spent = match stage {
            StageSends::WithinSpan => false,
            StageSends::AtMost(most) => sends >= most.get(),
        };
        let wait = wait_after(sends);
        match (hold.span_left(sends_before + sends), spent) {
            (None, _) => {
                return StageOutcome::SpanEnded {
                    last_send,
                    sends,
                    error,
                }
            }
            (Some(_), true) => return StageOutcome::StageSendsSpent { error },
            (Some(left), false) => {
                send_again(SendAgain {
                    sends,
                    error: &error,
                    wait: wait.min(left),
                });
                tokio::select! {
                    () = tokio::time::sleep(wait.min(left)) => {}
                    () = wake.lock_regained() => {}
                }
            }
        }
        span_left = match hold.span_left(sends_before + sends) {
            Some(left) => left,
            None => {
                return StageOutcome::SpanEnded {
                    last_send,
                    sends,
                    error,
                }
            }
        };
    }
}
