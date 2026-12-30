//! The faults that a test armed and that never happened. A test that arms a
//! fault proves something only when the fault happens, so the end of a test
//! runtime names each one that did not.

use std::fmt;

use crate::catalog::CodeEnum;
use crate::core::call_name::CallName;
use crate::core::crash_points::CrashPoint;

/// A fault that a test armed and that did not happen: the runtime ended, or
/// another armed fault of its kind took its place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultNotMet {
    /// No pass of the engine reached the crash point.
    Crash(CrashPoint),
    /// No call of this name lost its reply.
    LostReply(CallName),
}

impl fmt::Display for FaultNotMet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Crash(point) => write!(
                f,
                "no pass of the engine reached the crash point {}",
                point.wire_text()
            ),
            Self::LostReply(call) => write!(f, "no {} call lost its reply", call.wire_value()),
        }
    }
}

/// Every fault that a test armed and that did not happen: at least one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultsNotMet(Vec<FaultNotMet>);

impl FaultsNotMet {
    /// `faults`; `None` when each armed fault happened. Pure.
    pub(crate) fn of(faults: Vec<FaultNotMet>) -> Option<Self> {
        match faults.is_empty() {
            true => None,
            false => Some(Self(faults)),
        }
    }

    /// The faults, in the order in which the runtime gave up on them.
    pub fn faults(&self) -> &[FaultNotMet] {
        &self.0
    }
}

impl fmt::Display for FaultsNotMet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the test armed a fault that never happened: ")?;
        for (index, fault) in self.0.iter().enumerate() {
            if index > 0 {
                f.write_str("; ")?;
            }
            write!(f, "{fault}")?;
        }
        f.write_str(
            ". Arm a fault only before the work that meets it; when the test failed before that \
             work, read its own failure first",
        )
    }
}

/// Adds `fault` to `not_met`, once: a list never grows above the number of
/// the crash points and the calls.
pub(crate) fn note_not_met<T: Copy + PartialEq>(not_met: &mut Vec<T>, fault: T) {
    if !not_met.contains(&fault) {
        not_met.push(fault);
    }
}
