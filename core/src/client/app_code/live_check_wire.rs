//! The answer of the live check on the wire.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub use perennial_core_model::wire::forms::live_check_wire::CheckCodeWire;
use serde_json::Value;
use uuid::Uuid;

use perennial_core_store::broker::installation::{InstallationId, RecordedInstallation};

use crate::check::{
    CheckPassed, CheckProblem, LiveCheckProblems, ProblemList, CHECK_PROBLEM_LIST_MAXIMUM,
    CHECK_TEXT_MAXIMUM_BYTES,
};
use crate::live_check::call::{LiveCheck, LiveCheckReach};
use crate::live_check::findings::ShortSample;
use perennial_core_model::wire::forms::feed_ops_kit::bounded_text;
use perennial_core_model::wire::forms::sends_answers::{raise_unreadable, u32_of};
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use perennial_core_model::wire::scalars::{Items, Text};
use perennial_core_model::wire::shape::{WireShape, WireType};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use perennial_core_model::{wire_answer_rw, wire_union_rw};
use perennial_core_store::broker::wire_forms::feed_ops_kit::{count, cut_text, UnsignedCount};

wire_answer_rw!(ShortSample {
    values_of: Text<CHECK_TEXT_MAXIMUM_BYTES> = |sample| cut_text(&sample.values_of),
    judged: UnsignedCount = |sample| size_count(sample.judged),
    wanted: UnsignedCount = |sample| size_count(sample.wanted),
    rows_read: UnsignedCount = |sample| {
        count(u32::try_from(sample.rows_read).unwrap_or(u32::MAX))
    },
} reads ShortSample { values_of: values_of.0, judged: size_of_count(judged), wanted: size_of_count(wanted), rows_read: u64::from(u32_of(rows_read)) });

/// The problems of a check that found one: 1 to [`CHECK_PROBLEM_LIST_MAXIMUM`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProblemsWire(pub ProblemList);

type ProblemItems = Items<CheckProblem, CHECK_PROBLEM_LIST_MAXIMUM>;

impl WireShape for ProblemsWire {
    const SHAPE: WireType = <ProblemItems as WireShape>::SHAPE;
}

impl WriteWire for ProblemsWire {
    fn write(&self, out: &mut WireOut) -> Value {
        let problems: ProblemItems = Items(self.0.problems().to_vec());
        problems.write(out)
    }
}

impl ReadWire for ProblemsWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        ProblemList::new(ProblemItems::read(from)?.0)
            .map(Self)
            .map_err(|_no_problem| from.shape(ShapeCause::CountBelowShape))
    }
}

/// What a database records about its installation, as the text of the line
/// `installation id:` of `check --live`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstallationWire(pub RecordedInstallation);

impl WireShape for InstallationWire {
    const SHAPE: WireType = <Text<CHECK_TEXT_MAXIMUM_BYTES> as WireShape>::SHAPE;
}

impl WriteWire for InstallationWire {
    fn write(&self, out: &mut WireOut) -> Value {
        bounded_text::<CHECK_TEXT_MAXIMUM_BYTES>(&self.0.to_string()).write(out)
    }
}

impl ReadWire for InstallationWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = from.text()?;
        [
            RecordedInstallation::NotRecorded,
            RecordedInstallation::NoInstallationTable,
        ]
        .into_iter()
        .find(|absent| absent.to_string() == text)
        .map_or_else(
            || {
                Uuid::read(from)
                    .map(|id| RecordedInstallation::Recorded(InstallationId::from_uuid(id)))
            },
            Ok,
        )
        .map(Self)
    }
}

/// The number of values that a count of the wire holds.
fn size_of_count(values: UnsignedCount) -> usize {
    match usize::try_from(u32_of(values)) {
        Ok(size) => size,
        Err(_) => raise_unreadable(),
    }
}

/// A number of values of a sample, which its size bounds far below `u32`.
fn size_count(values: usize) -> UnsignedCount {
    count(u32::try_from(values).unwrap_or(u32::MAX))
}

wire_union_rw!(LiveCheck, "kind", {
    LiveCheck::Passed(passed, reach) => "passed" {
        definitions: UnsignedCount = count(passed.definitions),
        builders_run: UnsignedCount = count(passed.builders_run),
        installation: InstallationWire = InstallationWire(reach.installation),
        short_samples: Items<ShortSample, CHECK_PROBLEM_LIST_MAXIMUM> = {
            Items(reach.short_samples.clone())
        },
    } => LiveCheck::Passed(CheckPassed { definitions: u32_of(definitions), builders_run: u32_of(builders_run), findings: Vec::new(), defaults: Vec::new() }, LiveCheckReach { installation: installation.0, short_samples: short_samples.0 }),
    LiveCheck::Problems(found, reach) => "problems" {
        problems: ProblemsWire = ProblemsWire(found.problems.clone()),
        installation: InstallationWire = InstallationWire(reach.installation),
        short_samples: Items<ShortSample, CHECK_PROBLEM_LIST_MAXIMUM> = {
            Items(reach.short_samples.clone())
        },
    } => LiveCheck::Problems(LiveCheckProblems { problems: problems.0 }, LiveCheckReach { installation: installation.0, short_samples: short_samples.0 }),
});
