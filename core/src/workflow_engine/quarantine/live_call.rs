//! What the code of a durable run does at a step where the record of the run
//! differs ([`CodeAtStep`]). The detail of a replay mismatch holds it beside its
//! text, in the form in which the record names a step: the kind, the name and the
//! steps that the call names. So a page shows both calls side by side.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde::{Deserialize, Serialize};

use super::detail::{
    DetailText, DETAIL_TEXT_CUT_MARKER, QUARANTINE_DETAIL_PROBLEMS_KEPT,
    QUARANTINE_DETAIL_TEXT_MAXIMUM,
};
use crate::workflow_engine::stored_run::DurableStepKind;
use perennial_core_model::core::defaults::QUARANTINE_DETAIL_MAXIMUM;

/// The most steps of a stop that a detail keeps; its count holds them all. It is
/// the number of the kept problems of a refused graph build: enough to compare two
/// calls, and far below the bound of the column.
pub const LIVE_CALL_STEPS_KEPT: usize = QUARANTINE_DETAIL_PROBLEMS_KEPT;

/// The JSON bytes of one kept step number with its comma (`i32` has at most 11).
const STEP_NUMBER_JSON_BYTES: usize = 12;

const _: () = assert!(
    2 * (QUARANTINE_DETAIL_TEXT_MAXIMUM + DETAIL_TEXT_CUT_MARKER.len())
        + LIVE_CALL_STEPS_KEPT * STEP_NUMBER_JSON_BYTES
        + 512
        <= QUARANTINE_DETAIL_MAXIMUM,
    "the detail of a replay mismatch with its texts and its steps must fit the column bound"
);

/// What the code of a run does at a step where the record differs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "does", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CodeAtStep {
    /// It makes this call.
    MakesCall { call: LiveCall },
    /// It returned before the step.
    Returned,
    /// It made the context call `call`, which took the step and left no record.
    LeftNoRecord { call: DetailText },
}

/// The call that the code makes now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveCall {
    pub step_kind: DurableStepKind,
    pub names: LiveCallNames,
}

/// What a call names, as its record would hold it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "names", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum LiveCallNames {
    /// Nothing: a sleep or a wait.
    Nothing,
    /// A definition, a published value, a patch, another run, or the kind of a
    /// recorded value.
    Name { name: DetailText },
    /// A child workflow with the version that the code asks for.
    WorkflowVersion { name: DetailText, version: i16 },
    /// The steps of a stop: their count, and the first
    /// [`LIVE_CALL_STEPS_KEPT`].
    Steps { count: u32, first: Vec<i32> },
}

impl LiveCallNames {
    /// The name `name`. Pure.
    pub fn name(name: &str) -> Self {
        Self::Name {
            name: DetailText::cut(name),
        }
    }

    /// The steps `steps`. Pure.
    ///
    /// Panics (a defect): more steps than a `u32` counts. A stop names at most
    /// `STOP_STEPS_MAXIMUM`.
    pub fn steps(steps: &[i32]) -> Self {
        let count = u32::try_from(steps.len()).unwrap_or_else(|_| {
            panic!("a stop names {} steps, more than a u32 holds", steps.len())
        });
        Self::Steps {
            count,
            first: steps.iter().take(LIVE_CALL_STEPS_KEPT).copied().collect(),
        }
    }
}

impl CodeAtStep {
    /// The code makes a call of `step_kind` that names `names`. Pure.
    pub const fn makes(step_kind: DurableStepKind, names: LiveCallNames) -> Self {
        Self::MakesCall {
            call: LiveCall { step_kind, names },
        }
    }
}
