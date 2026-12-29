//! The rule of a signal for the match key of its sends and its waits.

use serde::{Deserialize, Serialize};

use crate::catalog::InvalidCallCode;

/// Whether the sends and the waits of a signal give a match key, as the
/// declaration of the signal says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MatchKeyRule {
    /// No send and no wait of the signal gives a match key.
    NotTaken,
    /// Each send and each wait of the signal gives a match key.
    Required,
}

/// Why a send or a wait does not have the match key form of its signal. A send
/// of the wrong form reaches no wait: the signal stays in the buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MatchKeyRefused {
    #[error("the declaration of the signal requires a match key, and none is given")]
    Missing,
    #[error("the declaration of the signal takes no match key, and one is given")]
    NotTaken,
}

impl MatchKeyRefused {
    /// The `InvalidCall` code of the refusal. Pure.
    pub const fn invalid_call(self) -> InvalidCallCode {
        match self {
            Self::Missing => InvalidCallCode::SignalMatchKeyMissing,
            Self::NotTaken => InvalidCallCode::SignalMatchKeyNotTaken,
        }
    }
}

impl MatchKeyRule {
    /// The code of `perennial_signal_names.match_key_rule`. Pure.
    pub(crate) const fn stored_code(self) -> i16 {
        match self {
            Self::NotTaken => 1,
            Self::Required => 2,
        }
    }

    /// The rule of a stored code. Pure.
    ///
    /// Errors: the text of the shape error for a code that is no rule.
    pub(crate) fn of_stored_code(code: i16) -> Result<Self, String> {
        match code {
            1 => Ok(Self::NotTaken),
            2 => Ok(Self::Required),
            other => Err(format!(
                "a signal name has the match key rule {other}, which is not 1 (not taken) or 2 (required)"
            )),
        }
    }

    /// The word of the rule, as the declarations of the clients write it. Pure.
    pub(crate) const fn word(self) -> &'static str {
        match self {
            Self::NotTaken => "NOT_TAKEN",
            Self::Required => "REQUIRED",
        }
    }

    /// The match key `given` by one send or one wait of the signal, when it has
    /// the form of the declaration. Pure.
    ///
    /// Errors: [`MatchKeyRefused::Missing`] for a required key that is absent;
    /// [`MatchKeyRefused::NotTaken`] for a key that the signal does not take.
    pub fn take<Key>(self, given: Option<Key>) -> Result<Option<Key>, MatchKeyRefused> {
        match (self, given) {
            (Self::NotTaken, None) => Ok(None),
            (Self::Required, Some(key)) => Ok(Some(key)),
            (Self::Required, None) => Err(MatchKeyRefused::Missing),
            (Self::NotTaken, Some(_)) => Err(MatchKeyRefused::NotTaken),
        }
    }
}
