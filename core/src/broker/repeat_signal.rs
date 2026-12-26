//! The repeat probe of a signal, and of a signal-or-start.
//!
//! A signal is idempotent by its request id and its dedup digest: the send
//! finds a row with the same dedup digest, and a row of the same request id is
//! the first copy of this call. So the probe of a repeat is the send itself: it
//! answers the first copy when the first call committed, and applies the exact
//! request now when it did not. A signal has no id window that closes (its row
//! lives in the receiving run's leaf), so no repeat of a signal answers that
//! the first call did not commit. Retention drops the row with the run: the
//! probe then ends with `RunDroppedByRetention`, which says nothing about the
//! first call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use crate::broker::core_rows::StatementLog;
use crate::broker::pools::OpenPools;
use crate::core::value_codec::ValueCodec;
use crate::db::CorePool;
use crate::workflow_engine::signals::{
    send_signal, signal_or_start_again, PreparedSignal, PreparedSignalOrStart, SignalOrStartAnswer,
    SignalOrStartError, SignalSendAnswer, SignalSendError,
};
use crate::workflow_engine::start_statement::StartMode;

/// What a repeat of a signal found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SignalRepaired {
    /// `true`: the first call had committed, and `answer` is its first
    /// answer. `false`: this repeat applied the signal now, or another
    /// request with the same dedup key was accepted first.
    pub first_call_committed: bool,
    pub answer: SignalSendAnswer,
}

/// Repeats `prepared` after an `OutcomeUnknown` failure of its first call.
///
/// Writes what the first call would have written, once: a repeat that finds
/// the first copy writes nothing. Errors: [`SignalSendError`] as the send.
pub async fn repeat_signal(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignal,
) -> Result<SignalRepaired, SignalSendError> {
    let answer = send_signal(pool, log, notice_pump, codec, prepared).await?;
    Ok(SignalRepaired {
        first_call_committed: matches!(answer, SignalSendAnswer::AlreadyApplied { .. }),
        answer,
    })
}

/// What a repeat of a signal-or-start found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SignalOrStartRepaired {
    /// `true`: the first call had committed, and its signal was found by its
    /// request id, in the new run of the call or in the run of the key.
    /// `false`: this repeat applied the call now, or the run of the key holds
    /// the signal of another request with the same dedup key.
    pub first_call_committed: bool,
    pub answer: SignalOrStartAnswer,
}

/// Repeats `prepared` after an `OutcomeUnknown` failure of its first call.
///
/// The probe is the signal row with the request id of the call: a first call
/// that started a run wrote it in the new run, and a first call that signaled
/// the open run of the key wrote it in that run. The row answers
/// `AlreadyApplied` in every state of its run: an ending or ended run, and a
/// key that names a later run, say nothing about the first call. With no row
/// the exact request applies now, or the key's run refuses it. The repeat
/// skips the clock skew check of the new run id, which exists already.
///
/// The copies of one `prepared` value and of its clones share the run that they
/// signaled, so the repeat inside one call finds it also when that run ended and
/// the key moved to a later run.
///
/// Limit: the first call of another value (a call that was read from its text)
/// is not found then, because no stored fact names the run that it signaled.
/// The repeat then acts on the later run.
///
/// Errors: [`SignalOrStartError`] as the call.
pub async fn repeat_signal_or_start(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
) -> Result<SignalOrStartRepaired, SignalOrStartError> {
    let mut as_repeat = prepared.clone();
    as_repeat.start_mode = StartMode::Repeat;
    let answer = signal_or_start_again(pool, log, notice_pump, codec, &as_repeat).await?;
    Ok(SignalOrStartRepaired {
        first_call_committed: signal_or_start_first_call_committed(&answer),
        answer,
    })
}

/// Whether the answer of a repeat of a signal-or-start is the answer of a
/// first call that had committed: its signal was found by its request id. The
/// first call may have started the run or signaled a run that was open; the
/// answer tells which. Pure.
pub(crate) fn signal_or_start_first_call_committed(answer: &SignalOrStartAnswer) -> bool {
    match answer {
        SignalOrStartAnswer::StartedByEarlierCopy { .. }
        | SignalOrStartAnswer::SignaledOpenRun {
            signal: SignalSendAnswer::AlreadyApplied { .. },
            ..
        } => true,
        SignalOrStartAnswer::SignaledOpenRun { .. }
        | SignalOrStartAnswer::StartedWithSignal { .. } => false,
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::signal_or_start_first_call_committed;
    use crate::broker::workflow_reads::WorkflowRunLocation;
    use crate::workflow_engine::signals::{
        SentSignalRef, SignalDelivery, SignalOrStartAnswer, SignalSendAnswer,
    };

    fn sent(run: Uuid) -> SentSignalRef {
        SentSignalRef {
            receiver: WorkflowRunLocation {
                workflow_run_id: run,
                retention_class_id: 1,
            },
            dedup_digest: Uuid::from_u128(9),
        }
    }

    fn signaled(run: Uuid, signal: SignalSendAnswer) -> SignalOrStartAnswer {
        SignalOrStartAnswer::SignaledOpenRun {
            workflow_run_id: run,
            retention_class_id: 1,
            signal,
        }
    }

    fn already_applied(run: Uuid) -> SignalSendAnswer {
        SignalSendAnswer::AlreadyApplied {
            signal_seq: 1,
            delivery: SignalDelivery::Buffered,
            buffered: Some(1),
            sent: sent(run),
        }
    }

    #[test]
    fn a_first_call_that_signaled_an_open_run_had_committed_and_started_nothing() {
        let open_run = Uuid::from_u128(2);
        let answer = signaled(open_run, already_applied(open_run));
        assert!(signal_or_start_first_call_committed(&answer));
    }

    #[test]
    fn a_first_call_that_started_the_run_had_committed_and_started_it() {
        let new_run = Uuid::from_u128(1);
        let answer = SignalOrStartAnswer::StartedByEarlierCopy {
            workflow_run_id: new_run,
            signal_seq: 1,
            delivery: SignalDelivery::Buffered,
            buffered: Some(1),
            sent: sent(new_run),
        };
        assert!(signal_or_start_first_call_committed(&answer));
    }

    #[test]
    fn a_repeat_that_applies_the_signal_now_finds_no_first_call() {
        let new_run = Uuid::from_u128(1);
        let accepted = SignalSendAnswer::Accepted {
            signal_seq: 1,
            delivery: SignalDelivery::Buffered,
            buffered: 1,
            sent: sent(new_run),
        };
        assert!(!signal_or_start_first_call_committed(&signaled(
            new_run, accepted
        )));
    }
}
