//! Shared wire-reply and check-problem N-API records for the v9 bridge.

use horsies_core::catalog::CodeEnum;
use horsies_core::check::{CheckProblem, CheckSeverity};
use horsies_core::client::ClientFamily;
use horsies_core::operations::wire::refusal_record::refusal_record;
use horsies_core::operations::wire::{WireCall, WireReply};
use horsies_core::refusal::Refusal;
use napi::bindgen_prelude::Uint8Array;
use napi_derive::napi;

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
pub fn wire_call_of(meta: &Uint8Array, values: &Uint8Array) -> WireCall {
    WireCall {
        meta: meta.to_vec(),
        values: values.to_vec(),
    }
}

/// Serialize a core `Refusal` into JSON bytes using the TypeScript client family.
pub fn refusal_meta_bytes(refusal: &Refusal) -> Vec<u8> {
    let record = refusal_record(refusal, ClientFamily::TypeScript);
    serde_json::to_vec(&record).unwrap_or_default()
}

/// One static or live check problem returned to TypeScript.
#[napi(object)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeCheckProblem {
    pub code: String,
    pub severity: String,
    pub subject: String,
    pub detail: String,
}

impl From<&CheckProblem> for NativeCheckProblem {
    fn from(problem: &CheckProblem) -> Self {
        let severity = match problem.severity {
            CheckSeverity::Problem => "PROBLEM",
            CheckSeverity::Finding => "FINDING",
        };
        Self {
            code: problem.code.wire_value().to_owned(),
            severity: severity.to_owned(),
            subject: problem.subject.as_str().to_owned(),
            detail: problem.detail.as_str().to_owned(),
        }
    }
}

/// Convert a slice of core `CheckProblem`s into N-API objects.
pub fn native_check_problems(problems: &[CheckProblem]) -> Vec<NativeCheckProblem> {
    problems.iter().map(NativeCheckProblem::from).collect()
}
