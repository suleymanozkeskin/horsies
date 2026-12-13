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

use crate::refusal::{BoundedText, CoreComponent, DefectCause, DefectSubject, HorsiesDefect};
use crate::workflow_engine::durable::{
    DeferredCallCause, DurableBodyError, DurableBodyResult, DurableSuspendSignal, MoveDifference,
};
use crate::workflow_engine::quarantine::{CodePlace, NextCall, QuarantineDetail};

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
}

/// A failure of a context call that ends the wake-up whatever the body does
/// next: the body sees it as the reply of its call, and a body that returns,
/// raises, or stays pending afterwards does not change it. The first such
/// failure of a wake-up is kept in the seal.
///
/// `Broker` failures are not here: a [`BrokerError`](crate::broker::BrokerError)
/// has no copy to keep, and its end is the engine's retry of the wake-up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndingFailure {
    /// The wake-up claim fence was lost.
    LostClaim,
    /// The workflow run or its retention leaf no longer exists.
    RunAbsent,
    /// A recorded call to another run is deferred to the next wake-up.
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
}

impl EndingFailure {
    /// The failure that `error` is, when it ends the wake-up and a seal can
    /// keep it. The two errors that the seal keeps in other forms
    /// (`Suspend`, a swallowed suspend, the time limit) and the errors that
    /// the body handles (`NewSegment`, `WorkflowFailed`, `InvalidCall`) are
    /// not failures of this kind. Pure.
    pub fn of_error(error: &DurableBodyError) -> Option<Self> {
        match error {
            DurableBodyError::LostClaim => Some(Self::LostClaim),
            DurableBodyError::RunAbsent => Some(Self::RunAbsent),
            DurableBodyError::CallDeferred { step_seq, cause } => Some(Self::CallDeferred {
                step_seq: *step_seq,
                cause: *cause,
            }),
            DurableBodyError::Quarantine(QuarantineDetail::DurableSuspendSwallowed { .. }) => None,
            DurableBodyError::Quarantine(detail) => Some(Self::Quarantine(detail.clone())),
            DurableBodyError::VersionMoveRefused(difference) => {
                Some(Self::VersionMoveRefused(*difference))
            }
            DurableBodyError::VersionMoveSuperseded => Some(Self::VersionMoveSuperseded),
            DurableBodyError::Suspend(_)
            | DurableBodyError::NewSegment(_)
            | DurableBodyError::WorkflowFailed { .. }
            | DurableBodyError::InvalidCall(_)
            | DurableBodyError::WakeUpTimeLimit { .. }
            | DurableBodyError::Broker(_) => None,
        }
    }

    /// The error that the engine ends the wake-up with. Pure.
    pub fn into_error(self) -> DurableBodyError {
        match self {
            Self::LostClaim => DurableBodyError::LostClaim,
            Self::RunAbsent => DurableBodyError::RunAbsent,
            Self::CallDeferred { step_seq, cause } => {
                DurableBodyError::CallDeferred { step_seq, cause }
            }
            Self::Quarantine(detail) => DurableBodyError::Quarantine(detail),
            Self::VersionMoveRefused(difference) => {
                DurableBodyError::VersionMoveRefused(difference)
            }
            Self::VersionMoveSuperseded => DurableBodyError::VersionMoveSuperseded,
        }
    }
}

/// What the core knows of the context when the body ended.
#[derive(Debug, Clone, PartialEq, Eq)]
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
) -> Result<DurableBodyResult, DurableBodyError> {
    match (end, seal) {
        (_, BodySeal::Failed(failure)) => Err(failure.into_error()),
        (HostBodyEnd::Returned(result), BodySeal::Open) => Ok(result),
        (
            HostBodyEnd::Returned(_) | HostBodyEnd::Raised { .. },
            BodySeal::Suspended { signal, .. },
        ) => Err(swallowed_by_return(&signal)),
        (
            HostBodyEnd::Returned(_) | HostBodyEnd::Suspended | HostBodyEnd::Raised { .. },
            BodySeal::Stopped { step_seq },
        ) => Err(DurableBodyError::WakeUpTimeLimit { step_seq }),
        (HostBodyEnd::Suspended, BodySeal::Suspended { signal, swallowed }) => match swallowed {
            Some(detail) => Err(DurableBodyError::Quarantine(detail)),
            None => Err(DurableBodyError::Suspend(signal)),
        },
        (HostBodyEnd::Suspended, BodySeal::Open) => HorsiesDefect {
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
