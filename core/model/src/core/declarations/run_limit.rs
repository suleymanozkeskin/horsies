//! The run limits of an app: their scope, their places and what a full limit does.

use std::time::Duration;

use super::UnknownStoredCode;

/// Upper bound on `perennial_run_limits.max_open`.
pub const RUN_LIMIT_MAXIMUM: i32 = 10_000;

/// Keying scope of a run limit binding (`run_limit_scope`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum RunLimitScope {
    WholeLimit = 1,
    InputField = 2,
    CreatingRun = 3,
}

impl RunLimitScope {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    pub fn from_i16(code: i16) -> Result<Self, UnknownStoredCode> {
        match code {
            1 => Ok(Self::WholeLimit),
            2 => Ok(Self::InputField),
            3 => Ok(Self::CreatingRun),
            other => Err(UnknownStoredCode {
                column: "run_limit_scope",
                code: other,
            }),
        }
    }
}

/// Behavior when a run limit key has no free place (`perennial_run_limits.when_full`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum RunLimitWhenFull {
    Wait = 1,
    Refuse = 2,
}

impl RunLimitWhenFull {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    pub fn from_i16(code: i16) -> Result<Self, UnknownStoredCode> {
        match code {
            1 => Ok(Self::Wait),
            2 => Ok(Self::Refuse),
            other => Err(UnknownStoredCode {
                column: "when_full",
                code: other,
            }),
        }
    }
}

/// The point from which the reuse delay of a run limit counts
/// (`perennial_run_limits.place_reuse_from`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum PlaceReuseStart {
    /// The take of the place: the delay is the least time from one take to the
    /// next, a rate.
    Take = 1,
    /// The end of the holder: the delay is the least time from the end of a run
    /// to the next take, a gap.
    HolderEnd = 2,
}

impl PlaceReuseStart {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    /// The start that the stored `code` names. `None`: no start has that code.
    pub const fn of_stored(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Take),
            2 => Some(Self::HolderEnd),
            _ => None,
        }
    }
}

/// When a place of a run limit that has a reuse delay is free again: `delay`
/// after the point that `counts_from` names, and not before its holder's end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlaceReuse {
    /// Above 0, in whole microseconds.
    pub delay: Duration,
    pub counts_from: PlaceReuseStart,
}

impl PlaceReuse {
    /// A rate: `delay` from one take of a place to the next.
    pub const fn from_take(delay: Duration) -> Self {
        Self {
            delay,
            counts_from: PlaceReuseStart::Take,
        }
    }

    /// A gap: `delay` from the end of a holder to the next take of its place.
    pub const fn from_end(delay: Duration) -> Self {
        Self {
            delay,
            counts_from: PlaceReuseStart::HolderEnd,
        }
    }
}

/// Run limit declaration for `perennial_run_limits`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunLimitDeclaration {
    pub name: String,
    /// Seed written on first registration only; live `max_open` is never overwritten.
    pub initial_max_open: i32,
    /// `None`: a place is free again at its holder's end.
    pub place_reuse: Option<PlaceReuse>,
    pub when_full: RunLimitWhenFull,
    /// The top-level input field that keys the limit; `Some` exactly when
    /// `scope` is [`RunLimitScope::InputField`]. Part of the limit's
    /// definition: a registration that finds another value is refused.
    pub key_field: Option<String>,
    /// The keying scope of the limit, the one scope of every binding of it.
    /// Part of the limit's definition: a registration that finds another
    /// value is refused, and so is a binding of another scope.
    pub scope: RunLimitScope,
}

/// Binding from a task name or workflow version to a run limit and keying scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunLimitBinding {
    pub limit_name: String,
    pub scope: RunLimitScope,
}
