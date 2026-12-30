//! The answer of the live check on the wire.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::Value;
use uuid::Uuid;

use crate::broker::installation::{InstallationId, RecordedInstallation};
use crate::broker::ops::check_live::ShortSample;
use crate::catalog::CodeEnum;
use crate::check::{
    CheckPassed, CheckProblem, CheckProblemCode, CheckSeverity, CheckText, LiveCheckProblems,
    NoSourceCause, ProblemList, ProblemLocation, SourceLocation, CHECK_PROBLEM_LIST_MAXIMUM,
    CHECK_REMEDY_MAXIMUM_BYTES, CHECK_TEXT_MAXIMUM_BYTES,
};
use crate::operations::ops::check_live::{LiveCheck, LiveCheckReach};
use crate::operations::wire::families::feed_ops::kit::{
    bounded_text, closed_choice, count, cut_text, UnsignedCount, UNSIGNED_COUNT_MAXIMUM,
};
use crate::operations::wire::families::sends::answers::{raise_unreadable, u32_of};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::scalars::{Int, Items, Text};
use crate::operations::wire::shape::{Presence, WireField, WireShape, WireType, WireVariant};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::{wire_answer_rw, wire_union_rw};

closed_choice!(
    /// Whether a problem blocks a check.
    SeverityWire(CheckSeverity) {
        CheckSeverity::Problem => "PROBLEM",
        CheckSeverity::Finding => "FINDING",
    }
);

/// The count of the check problem codes.
const CHECK_CODE_COUNT: usize = <CheckProblemCode as CodeEnum>::VARIANTS.len();

/// The wire text of every check problem code, in the order of the catalog.
const CHECK_CODE_TEXTS: [&str; CHECK_CODE_COUNT] = {
    let members = <CheckProblemCode as CodeEnum>::CATALOG.members;
    let mut texts = [""; CHECK_CODE_COUNT];
    let mut index = 0;
    while index < CHECK_CODE_COUNT {
        texts[index] = members[index].value;
        index += 1;
    }
    texts
};

/// A check problem code on the wire: its catalog text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckCodeWire(pub CheckProblemCode);

impl WireShape for CheckCodeWire {
    const SHAPE: WireType = WireType::Choice(&CHECK_CODE_TEXTS);
}

impl ReadWire for CheckCodeWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = from.text()?;
        <CheckProblemCode as CodeEnum>::VARIANTS
            .iter()
            .find(|code| code.wire_value() == text)
            .map(|code| Self(*code))
            .ok_or_else(|| from.shape(ShapeCause::VariantUnknown))
    }
}

impl WriteWire for CheckCodeWire {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.wire_value().to_owned())
    }
}

/// The wire texts of the causes of a problem with no source.
const NO_SOURCE_CAUSE_TEXTS: [&str; 5] = [
    "SERVER_SETTING",
    "RUNTIME_STATE",
    "REMOVED_FROM_THIS_BUILD",
    "BUILD_SETTING",
    "NOT_CAPTURED",
];

/// The causes of [`NO_SOURCE_CAUSE_TEXTS`], in the same order.
const NO_SOURCE_CAUSES: [NoSourceCause; 5] = [
    NoSourceCause::ServerSetting,
    NoSourceCause::RuntimeState,
    NoSourceCause::RemovedFromThisBuild,
    NoSourceCause::BuildSetting,
    NoSourceCause::NotCaptured,
];

/// A line or a column of a source file, from 1.
type SourcePlace = Int<1, UNSIGNED_COUNT_MAXIMUM>;

const AT_SOURCE_FIELDS: &[WireField] = &[
    WireField {
        name: "file",
        ty: WireType::Text {
            max_bytes: CHECK_TEXT_MAXIMUM_BYTES,
        },
        presence: Presence::Required,
    },
    WireField {
        name: "line",
        ty: WireType::Integer {
            min: 1,
            max: 4_294_967_295,
        },
        presence: Presence::Required,
    },
    WireField {
        name: "column",
        ty: WireType::Integer {
            min: 1,
            max: 4_294_967_295,
        },
        presence: Presence::Required,
    },
];

const NO_SOURCE_FIELDS: &[WireField] = &[WireField {
    name: "cause",
    ty: WireType::Choice(&NO_SOURCE_CAUSE_TEXTS),
    presence: Presence::Required,
}];

const PROBLEM_LOCATION_VARIANTS: &[WireVariant] = &[
    WireVariant {
        tag: "AT_SOURCE",
        fields: AT_SOURCE_FIELDS,
    },
    WireVariant {
        tag: "NO_SOURCE",
        fields: NO_SOURCE_FIELDS,
    },
];

impl WireShape for ProblemLocation {
    const SHAPE: WireType = WireType::Tagged {
        tag: "kind",
        variants: PROBLEM_LOCATION_VARIANTS,
    };
}

impl WriteWire for ProblemLocation {
    fn write(&self, out: &mut WireOut) -> Value {
        let mut members = serde_json::Map::new();
        match self {
            ProblemLocation::AtSource(source) => {
                members.insert("kind".to_owned(), Value::String("AT_SOURCE".to_owned()));
                members.insert(
                    "file".to_owned(),
                    bounded_text::<CHECK_TEXT_MAXIMUM_BYTES>(source.file()).write(out),
                );
                members.insert("line".to_owned(), Value::from(source.line()));
                members.insert("column".to_owned(), Value::from(source.column()));
            }
            ProblemLocation::NoSource(cause) => {
                members.insert("kind".to_owned(), Value::String("NO_SOURCE".to_owned()));
                members.insert(
                    "cause".to_owned(),
                    Value::String(cause_text(*cause).to_owned()),
                );
            }
        }
        Value::Object(members)
    }
}

impl ReadWire for ProblemLocation {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let kind = from.member("kind")?;
        match kind.text()? {
            "AT_SOURCE" => {
                from.only_members(&["kind", "file", "line", "column"])?;
                let file = Text::<CHECK_TEXT_MAXIMUM_BYTES>::read(&from.member("file")?)?;
                let line = SourcePlace::read(&from.member("line")?)?;
                let column = SourcePlace::read(&from.member("column")?)?;
                SourceLocation::new(file.as_str(), u32_of(line), u32_of(column))
                    .map(Self::AtSource)
                    .map_err(|_empty_file| from.shape(ShapeCause::TextNotOfItsType))
            }
            "NO_SOURCE" => {
                from.only_members(&["kind", "cause"])?;
                let cause = from.member("cause")?;
                let text = cause.text()?;
                NO_SOURCE_CAUSES
                    .into_iter()
                    .find(|one| cause_text(*one) == text)
                    .map(Self::NoSource)
                    .ok_or_else(|| cause.shape(ShapeCause::VariantUnknown))
            }
            _ => Err(kind.shape(ShapeCause::VariantUnknown)),
        }
    }
}

/// The wire text of a no-source cause. Pure.
const fn cause_text(cause: NoSourceCause) -> &'static str {
    match cause {
        NoSourceCause::ServerSetting => NO_SOURCE_CAUSE_TEXTS[0],
        NoSourceCause::RuntimeState => NO_SOURCE_CAUSE_TEXTS[1],
        NoSourceCause::RemovedFromThisBuild => NO_SOURCE_CAUSE_TEXTS[2],
        NoSourceCause::BuildSetting => NO_SOURCE_CAUSE_TEXTS[3],
        NoSourceCause::NotCaptured => NO_SOURCE_CAUSE_TEXTS[4],
    }
}

wire_answer_rw!(CheckProblem {
    code: CheckCodeWire = |problem| CheckCodeWire(problem.code),
    severity: SeverityWire = |problem| SeverityWire(problem.severity),
    subject: Text<CHECK_TEXT_MAXIMUM_BYTES> = |problem| bounded_text(problem.subject.as_str()),
    detail: Text<CHECK_TEXT_MAXIMUM_BYTES> = |problem| bounded_text(problem.detail.as_str()),
    location: ProblemLocation = |problem| problem.location.clone(),
    remedy: Text<CHECK_REMEDY_MAXIMUM_BYTES> = |problem| bounded_text(problem.remedy()),
} reads { let _text_of_the_code = remedy; CheckProblem { code: code.0, severity: severity.0, subject: CheckText::new(&subject.0), detail: CheckText::new(&detail.0), location } });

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
