//! How a durable body ends, and the one rule that decides what the end means.
//!
//! A host gives one fact: how its body ended ([`HostBodyEnd`]). The core knows
//! the seal of the context ([`BodySeal`]): open, armed with a suspend, or
//! sealed by a stop. [`settle_by_seal`] is the one rule over both.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::refusal::{BoundedText, CoreComponent, DefectCause, DefectSubject, HorsiesDefect};
use crate::workflow_engine::durable::{DurableBodyError, DurableBodyResult, DurableSuspendSignal};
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
}

/// The meaning of a body end over a seal. Exhaustive: nine cells.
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
