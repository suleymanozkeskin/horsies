//! How types of this layer stand on the wire.

use crate::catalog::CodeEnum;
use crate::check_words::problem::{
    CheckProblem, CheckSeverity, CheckText, NoSourceCause, ProblemLocation, SourceLocation,
    CHECK_REMEDY_MAXIMUM_BYTES, CHECK_TEXT_MAXIMUM_BYTES,
};
use crate::check_words::problem_code::CheckProblemCode;
use crate::wire::forms::feed_ops_kit::{bounded_text, UNSIGNED_COUNT_MAXIMUM};
use crate::wire::forms::sends_answers::u32_of;
use crate::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::wire::scalars::{Int, Text};
use crate::wire::shape::{Presence, WireField, WireShape, WireType, WireVariant};
use crate::wire::write::{WireOut, WriteWire};
use crate::{closed_choice, wire_answer_rw};
use serde_json::Value;

closed_choice!(
    /// Whether a problem blocks a check.
    SeverityWire(CheckSeverity) {
        CheckSeverity::Problem => "PROBLEM",
        CheckSeverity::Finding => "FINDING",
    }
);

/// The count of the check problem codes.
pub(crate) const CHECK_CODE_COUNT: usize = <CheckProblemCode as CodeEnum>::VARIANTS.len();

/// The wire text of every check problem code, in the order of the catalog.
pub(crate) const CHECK_CODE_TEXTS: [&str; CHECK_CODE_COUNT] = {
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
pub(crate) const NO_SOURCE_CAUSE_TEXTS: [&str; 5] = [
    "SERVER_SETTING",
    "RUNTIME_STATE",
    "REMOVED_FROM_THIS_BUILD",
    "BUILD_SETTING",
    "NOT_CAPTURED",
];

/// The causes of [`NO_SOURCE_CAUSE_TEXTS`], in the same order.
pub(crate) const NO_SOURCE_CAUSES: [NoSourceCause; 5] = [
    NoSourceCause::ServerSetting,
    NoSourceCause::RuntimeState,
    NoSourceCause::RemovedFromThisBuild,
    NoSourceCause::BuildSetting,
    NoSourceCause::NotCaptured,
];

/// A line or a column of a source file, from 1.
pub(crate) type SourcePlace = Int<1, UNSIGNED_COUNT_MAXIMUM>;

pub(crate) const AT_SOURCE_FIELDS: &[WireField] = &[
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

pub(crate) const NO_SOURCE_FIELDS: &[WireField] = &[WireField {
    name: "cause",
    ty: WireType::Choice(&NO_SOURCE_CAUSE_TEXTS),
    presence: Presence::Required,
}];

pub(crate) const PROBLEM_LOCATION_VARIANTS: &[WireVariant] = &[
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
pub(crate) const fn cause_text(cause: NoSourceCause) -> &'static str {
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
