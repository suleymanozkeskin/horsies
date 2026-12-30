//! How a durable body ends, and the one rule that decides what the end means.
//!
//! A host gives one fact: how its body ended ([`HostBodyEnd`]). The core knows
//! the seal of the context ([`BodySeal`]): open, armed with a suspend, sealed
//! by a stop, or sealed by a failure that ends the wake-up
//! ([`EndingFailure`]). [`settle_by_seal`] is the one rule over both.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::durable::{
    DeferredCallCause, DurableBodyError, DurableBodyResult, DurableSuspendSignal, HeldRunNotActive,
    InvalidDurableCall,
};
use crate::host::call_name::{ContextCallName, RefusalOfCall};
use perennial_core_model::refusal::{
    BoundedText, CoreComponent, DefectCause, DefectSubject, PerennialDefect,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::workflow_engine::quarantine::{
    CodePlace, NextCall, QuarantineDetail, ReturnFault, UnreadableRecord,
};
use perennial_core_store::workflow_engine::version_move::MoveDifference;

/// The private token of a blocking body's suspend. A client library unwinds
/// with it (`resume_unwind`); the core recognizes the type and ends the body
/// as [`HostBodyEnd::Suspended`]. Any other panic payload is an error that the
/// body raised.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableSuspendToken;

/// How the body of a host ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostBodyEnd {
    /// The body returned a result.
    Returned(DurableBodyResult),
    /// The body ended with the private suspend token, or (TypeScript, Rust
    /// async) stayed pending after the core sealed the context.
    Suspended,
    /// The body raised an error that is not the suspend token.
    Raised {
        error_type: BoundedText,
        message: BoundedText,
    },
    /// The body returned something that the run cannot end with.
    ReturnRefused {
        fault: ReturnFault,
        message: BoundedText,
    },
    /// A recorded value did not decode into its declared type. The core
    /// names the run and the step of the last context call in the detail.
    RecordUnreadable {
        record: UnreadableRecord,
        declared_type: BoundedText,
        cause: BoundedText,
    },
}

/// The run and the step that the subject of an unreadable record names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordUnreadablePlace {
    pub workflow_run_id: uuid::Uuid,
    pub step_seq: i32,
}

/// A failure of a context call that ends the wake-up whatever the body does
/// next: the body sees it as the reply of its call, and a body that returns,
/// raises, or stays pending afterwards does not change it. The first such
/// failure of a wake-up is kept in the seal.
///
/// A [`BrokerError`] has no copy: the seal owns the original, moved in. The
/// body sees [`EndingFailure::reply_for_body`], which is written from a
/// reference before the move.
#[derive(Debug)]
pub enum EndingFailure {
    /// The wake-up claim fence was lost.
    LostClaim,
    /// The wake-up holds its claim, but the run is paused or ending.
    RunNotActive { state: HeldRunNotActive },
    /// The workflow run or its retention leaf no longer exists.
    RunAbsent,
    /// A call is deferred to the next wake-up.
    CallDeferred {
        step_seq: i32,
        cause: DeferredCallCause,
    },
    /// The run is quarantined with this detail.
    Quarantine(QuarantineDetail),
    /// The replay of a pending version differs from the recorded steps.
    VersionMoveRefused(MoveDifference),
    /// Another version move committed during the replay.
    VersionMoveSuperseded,
    /// A database call failed with this error. The engine reads it as it is:
    /// it retries the wake-up when the error can clear, and ends in a defect
    /// when it cannot.
    Broker(BrokerError),
}

/// Whether the seal keeps an error of a context call.
#[derive(Debug)]
pub enum Keeping {
    /// The error ends the wake-up: the seal keeps it.
    Kept(EndingFailure),
    /// The error does not end the wake-up (a suspend, a swallowed suspend, a
    /// stop, or an error that the body handles): it comes back as it was.
    NotKept(DurableBodyError),
}

impl EndingFailure {
    /// Whether the seal keeps `error`, the failure of the call `call`. The
    /// errors that the seal keeps in other forms (`Suspend`, a swallowed
    /// suspend, the time limit) and the errors that the body handles
    /// (`NewSegment`, `WorkflowFailed`, an `InvalidCall` that is an answer of
    /// its call) are not failures of this kind. A database failure that the
    /// body already saw (`DatabaseFailureOfCall`) is not kept again: the seal
    /// holds its original. Pure.
    pub fn keep(call: ContextCallName, error: DurableBodyError) -> Keeping {
        match error {
            DurableBodyError::LostClaim => Keeping::Kept(Self::LostClaim),
            DurableBodyError::RunNotActive { state } => Keeping::Kept(Self::RunNotActive { state }),
            DurableBodyError::RunAbsent => Keeping::Kept(Self::RunAbsent),
            DurableBodyError::CallDeferred { step_seq, cause } => {
                Keeping::Kept(Self::CallDeferred { step_seq, cause })
            }
            DurableBodyError::Quarantine(detail)
                if matches!(detail, QuarantineDetail::DurableSuspendSwallowed { .. }) =>
            {
                Keeping::NotKept(DurableBodyError::Quarantine(detail))
            }
            DurableBodyError::Quarantine(detail) => Keeping::Kept(Self::Quarantine(detail)),
            DurableBodyError::VersionMoveRefused(difference) => {
                Keeping::Kept(Self::VersionMoveRefused(difference))
            }
            DurableBodyError::VersionMoveSuperseded => Keeping::Kept(Self::VersionMoveSuperseded),
            DurableBodyError::Broker(error) => Keeping::Kept(Self::Broker(error)),
            DurableBodyError::InvalidCall(cause) => Self::keep_refusal(call, cause),
            not_kept @ (DurableBodyError::Suspend(_)
            | DurableBodyError::NewSegment(_)
            | DurableBodyError::WorkflowFailed { .. }
            | DurableBodyError::WakeUpTimeLimit { .. }
            | DurableBodyError::DatabaseFailureOfCall { .. }) => Keeping::NotKept(not_kept),
        }
    }

    /// Whether the seal keeps the refusal of the call `call`: it keeps a
    /// refusal that is a defect of the code, whatever its cause. The refused
    /// call has no record, so the next replay, after an unblock, makes it again
    /// at the same place. Pure.
    fn keep_refusal(call: ContextCallName, cause: InvalidDurableCall) -> Keeping {
        match call.refusal() {
            RefusalOfCall::AnswerOfTheCall => {
                Keeping::NotKept(DurableBodyError::InvalidCall(cause))
            }
            RefusalOfCall::DefectOfTheCode => {
                Keeping::Kept(Self::Quarantine(refused_call_detail(call, &cause)))
            }
        }
    }

    /// What the body sees as the reply of the call that failed: the failure
    /// written from a reference. A database failure shows its text only. Pure.
    pub fn reply_for_body(&self) -> DurableBodyError {
        match self {
            Self::LostClaim => DurableBodyError::LostClaim,
            Self::RunNotActive { state } => DurableBodyError::RunNotActive { state: *state },
            Self::RunAbsent => DurableBodyError::RunAbsent,
            Self::CallDeferred { step_seq, cause } => DurableBodyError::CallDeferred {
                step_seq: *step_seq,
                cause: *cause,
            },
            Self::Quarantine(detail) => DurableBodyError::Quarantine(detail.clone()),
            Self::VersionMoveRefused(difference) => {
                DurableBodyError::VersionMoveRefused(*difference)
            }
            Self::VersionMoveSuperseded => DurableBodyError::VersionMoveSuperseded,
            Self::Broker(error) => DurableBodyError::DatabaseFailureOfCall {
                detail: BoundedText::new(&error.to_string()),
            },
        }
    }

    /// The error that the engine ends the wake-up with. A database failure is
    /// the original [`BrokerError`]. Pure.
    pub fn into_error(self) -> DurableBodyError {
        match self {
            Self::LostClaim => DurableBodyError::LostClaim,
            Self::RunNotActive { state } => DurableBodyError::RunNotActive { state },
            Self::RunAbsent => DurableBodyError::RunAbsent,
            Self::CallDeferred { step_seq, cause } => {
                DurableBodyError::CallDeferred { step_seq, cause }
            }
            Self::Quarantine(detail) => DurableBodyError::Quarantine(detail),
            Self::VersionMoveRefused(difference) => {
                DurableBodyError::VersionMoveRefused(difference)
            }
            Self::VersionMoveSuperseded => DurableBodyError::VersionMoveSuperseded,
            Self::Broker(error) => DurableBodyError::Broker(error),
        }
    }
}

/// The quarantine of a refused call that is a defect of the code. The text
/// names the call, and ends with the code of the refusal. Pure.
fn refused_call_detail(call: ContextCallName, cause: &InvalidDurableCall) -> QuarantineDetail {
    let text = call.refused_text(&cause.text_with_code());
    QuarantineDetail::code_raised(CodePlace::DurableFunctionBody, &text)
}

/// What the core knows of the context when the body ended.
#[derive(Debug)]
pub enum BodySeal {
    /// No suspend is armed and no stop sealed the context.
    Open,
    /// The cursor is armed with `signal`. `swallowed` is the detail of the
    /// first call that the body made after the suspend, when it made one.
    Suspended {
        signal: DurableSuspendSignal,
        swallowed: Option<QuarantineDetail>,
    },
    /// A stop (the time limit or a cancel) sealed the context at `step_seq`.
    Stopped { step_seq: i32 },
    /// A call failed in a way that ends the wake-up: the end of the body does
    /// not matter, and the wake-up ends with this failure.
    Failed(EndingFailure),
}

/// The meaning of a body end over a seal. Exhaustive: twelve cells, the
/// three ends over a failure that ends the wake-up giving that failure.
///
/// A [`HostBodyEnd::Suspended`] over an open seal is the defect
/// `SuspendTokenWithoutSuspend`: the token is private to the client library,
/// so a body that ends with it has a bug in the library. It is raised, not
/// returned.
pub fn settle_by_seal(
    end: HostBodyEnd,
    seal: BodySeal,
    place: RecordUnreadablePlace,
) -> Result<DurableBodyResult, DurableBodyError> {
    match (end, seal) {
        (_, BodySeal::Failed(failure)) => Err(failure.into_error()),
        (
            HostBodyEnd::RecordUnreadable {
                record,
                declared_type,
                cause,
            },
            BodySeal::Open | BodySeal::Suspended { .. },
        ) => Err(DurableBodyError::Quarantine(unreadable_record_detail(
            record,
            place,
            &declared_type,
            &cause,
        ))),
        (HostBodyEnd::Returned(result), BodySeal::Open) => Ok(result),
        (
            HostBodyEnd::Returned(_)
            | HostBodyEnd::Raised { .. }
            | HostBodyEnd::ReturnRefused { .. },
            BodySeal::Suspended { signal, .. },
        ) => Err(swallowed_by_return(&signal)),
        (
            HostBodyEnd::Returned(_)
            | HostBodyEnd::Suspended
            | HostBodyEnd::Raised { .. }
            | HostBodyEnd::ReturnRefused { .. }
            | HostBodyEnd::RecordUnreadable { .. },
            BodySeal::Stopped { step_seq },
        ) => Err(DurableBodyError::WakeUpTimeLimit { step_seq }),
        (HostBodyEnd::Suspended, BodySeal::Suspended { signal, swallowed }) => match swallowed {
            Some(detail) => Err(DurableBodyError::Quarantine(detail)),
            None => Err(DurableBodyError::Suspend(signal)),
        },
        (HostBodyEnd::Suspended, BodySeal::Open) => PerennialDefect {
            subject: DefectSubject::Component(CoreComponent::DurableContext),
            cause: DefectCause::SuspendTokenWithoutSuspend,
        }
        .raise(),
        (
            HostBodyEnd::Raised {
                error_type,
                message,
            },
            BodySeal::Open,
        ) => Err(DurableBodyError::Quarantine(QuarantineDetail::code_raised(
            CodePlace::DurableFunctionBody,
            &format!("{}: {}", error_type.as_str(), message.as_str()),
        ))),
        (HostBodyEnd::ReturnRefused { fault, message }, BodySeal::Open) => Err(
            DurableBodyError::Quarantine(QuarantineDetail::return_refused(fault, message.as_str())),
        ),
    }
}

/// The quarantine of a record that does not decode into its declared type.
/// Pure.
pub(crate) fn unreadable_record_detail(
    record: UnreadableRecord,
    place: RecordUnreadablePlace,
    declared_type: &BoundedText,
    cause: &BoundedText,
) -> QuarantineDetail {
    QuarantineDetail::record_unreadable(
        record,
        &format!(
            "{} does not decode into its declared type {}: {}",
            unreadable_subject(record, place),
            declared_type.as_str(),
            cause.as_str()
        ),
    )
}

/// The record that did not read, in words: the stored input belongs to the
/// run, every other record to the step of the last context call. Pure.
fn unreadable_subject(record: UnreadableRecord, place: RecordUnreadablePlace) -> String {
    match record {
        UnreadableRecord::RunInput => format!("run {}: the stored input", place.workflow_run_id),
        UnreadableRecord::EngineRow => {
            format!("run {}: a row of the engine", place.workflow_run_id)
        }
        UnreadableRecord::StepInput
        | UnreadableRecord::StepOutcome
        | UnreadableRecord::RecordedValue
        | UnreadableRecord::RecordedCall
        | UnreadableRecord::WaitAnswer
        | UnreadableRecord::ValueToStore => format!(
            "run {} step {}: the stored value",
            place.workflow_run_id, place.step_seq
        ),
    }
}

/// The quarantine of a body that returned (or raised another error) after it
/// was armed with a suspend: `DURABLE_SUSPEND_SWALLOWED`, detail: the step of
/// the suspend, and that the body returned.
fn swallowed_by_return(signal: &DurableSuspendSignal) -> DurableBodyError {
    DurableBodyError::Quarantine(QuarantineDetail::DurableSuspendSwallowed {
        suspended_step: signal.step_seq,
        next_call: NextCall::BodyReturned,
    })
}

#[cfg(test)]
mod tests;
