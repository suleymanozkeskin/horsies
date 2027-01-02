//! Shared wire-reply and check-problem N-API records for the v9 bridge.

use crate::values::js_bytes::JsBytes;
use napi::bindgen_prelude::Uint8Array;
use napi_derive::napi;
use perennial_core::catalog::CodeEnum;
use perennial_core::check::{CheckProblem, CheckSeverity, DefinitionDefaults, ProblemLocation};
use perennial_core::client::ClientFamily;
use perennial_core::operations::wire::refusal_record::refusal_record;
use perennial_core::operations::wire::{WireCall, WireReply};
use perennial_core::refusal::Refusal;

/// Wire reply returned across N-API: `{ answered, meta, values }`.
#[napi(object)]
pub struct NativeWireReply {
    pub answered: bool,
    pub meta: Uint8Array,
    pub values: Uint8Array,
}

impl From<WireReply> for NativeWireReply {
    fn from(reply: WireReply) -> Self {
        match reply {
            WireReply::Answered { meta, values } => Self {
                answered: true,
                meta: Uint8Array::new(meta),
                values: Uint8Array::new(values),
            },
            WireReply::Refused { meta } => Self {
                answered: false,
                meta: Uint8Array::new(meta),
                values: Uint8Array::new(Vec::new()),
            },
        }
    }
}

/// Build a core `WireCall` from N-API `Uint8Array` buffers.
/// The call of the two buffers of the package. Copies nothing: [`JsBytes`]
/// copied them at the boundary.
pub fn wire_call_of(meta: JsBytes, values: JsBytes) -> WireCall {
    WireCall {
        meta: meta.into_vec(),
        values: values.into_vec(),
    }
}

/// Serialize one refusal record into JSON bytes. A failure is a client defect of the bridge's record
/// shape: it crashes loud instead of crossing as an empty meta buffer.
fn serialize_refusal_meta<T: serde::Serialize>(record: &T) -> Vec<u8> {
    match serde_json::to_vec(record) {
        Ok(bytes) => bytes,
        Err(err) => panic!("client defect: a refusal record does not serialize to JSON: {err}"),
    }
}

/// Serialize a core `Refusal` into JSON bytes using the TypeScript client family.
pub fn refusal_meta_bytes(refusal: &Refusal) -> Vec<u8> {
    let record = refusal_record(refusal, ClientFamily::TypeScript);
    serialize_refusal_meta(&record)
}

/// One static or live check problem returned to TypeScript.
#[napi(object)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeCheckProblem {
    pub code: String,
    pub severity: String,
    pub subject: String,
    pub detail: String,
    pub location_kind: Option<String>,
    pub location_file: Option<String>,
    pub location_line: Option<u32>,
    pub location_column: Option<u32>,
    pub location_cause: Option<String>,
}

impl From<&CheckProblem> for NativeCheckProblem {
    fn from(problem: &CheckProblem) -> Self {
        let severity = match problem.severity {
            CheckSeverity::Problem => "PROBLEM",
            CheckSeverity::Finding => "FINDING",
        };
        let (location_kind, location_file, location_line, location_column, location_cause) =
            match &problem.location {
                ProblemLocation::AtSource(source) => (
                    Some("AT_SOURCE".to_owned()),
                    Some(source.file().to_owned()),
                    Some(source.line()),
                    Some(source.column()),
                    None,
                ),
                ProblemLocation::NoSource(cause) => (
                    Some("NO_SOURCE".to_owned()),
                    None,
                    None,
                    None,
                    Some(cause.as_text().to_owned()),
                ),
            };
        Self {
            code: problem.code.wire_value().to_owned(),
            severity: severity.to_owned(),
            subject: problem.subject.as_str().to_owned(),
            detail: problem.detail.as_str().to_owned(),
            location_kind,
            location_file,
            location_line,
            location_column,
            location_cause,
        }
    }
}

/// One default that a definition uses: the wire text of its option and its value as `check` prints it.
#[napi(object)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeUsedDefault {
    pub option: String,
    pub value: String,
}

/// The defaults that one definition uses: the text of its subject, and at least one default.
#[napi(object)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeDefinitionDefaults {
    pub subject: String,
    pub used: Vec<NativeUsedDefault>,
}

/// Convert the defaults that the core lists into N-API objects.
pub fn native_definition_defaults(
    defaults: &[DefinitionDefaults],
) -> Vec<NativeDefinitionDefaults> {
    defaults
        .iter()
        .map(|definition| NativeDefinitionDefaults {
            subject: definition.subject.rendered(),
            used: definition
                .used
                .iter()
                .map(|used| NativeUsedDefault {
                    option: used.option().as_text().to_owned(),
                    value: used.value_text(),
                })
                .collect(),
        })
        .collect()
}

/// Convert a slice of core `CheckProblem`s into N-API objects.
pub fn native_check_problems(problems: &[CheckProblem]) -> Vec<NativeCheckProblem> {
    problems.iter().map(NativeCheckProblem::from).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Failing;

    impl serde::Serialize for Failing {
        fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom(
                "planned refusal serialization failure",
            ))
        }
    }

    #[test]
    #[should_panic(expected = "client defect: a refusal record does not serialize to JSON")]
    fn a_refusal_record_that_cannot_serialize_is_a_defect() {
        let _bytes = serialize_refusal_meta(&Failing);
    }
}
