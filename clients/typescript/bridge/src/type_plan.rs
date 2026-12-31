//! Node-API export of the shared core `CompiledTypePlan` and byte checker for
//! the TypeScript client (`api-par-ts`).
//!
//! TypeScript compiles each `Schema` once via `NativeTypePlan.compile(descJson)`
//! and validates incoming stored bytes in a single Rust pass via
//! `plan.checkBytes(stored, mode)`. When `ok` is true and `hazards` is empty,
//! TypeScript runs native `JSON.parse` directly; any `BIG_INT`,
//! `INDEX_KEY_ORDER`, or `INTEGRAL_FLOAT` hazard names the exact path and byte
//! range `[offset, offset + len)` so only those nodes take the slow path.

use std::sync::Arc;

use napi::bindgen_prelude::{Either, Error, Status};
use napi_derive::napi;
use perennial_core::values::{
    CheckFailureCode, CheckMode, CompiledTypePlan, HazardPathSeg, JsonParseHazard,
};

use crate::values::js_bytes::JsByteView;

/// One exact place in `stored` that JS `JSON.parse` cannot preserve faithfully.
#[napi(object)]
pub struct NativeJsonParseHazard {
    /// `"BIG_INT" | "INDEX_KEY_ORDER" | "INTEGRAL_FLOAT"`.
    pub kind: String,
    /// Path from root into the parsed JS value (object keys as strings, array indices as numbers).
    pub path: Vec<Either<String, u32>>,
    /// Byte offset in `stored`.
    pub offset: u32,
    /// Byte length in `stored`.
    pub len: u32,
}

/// Answer of `NativeTypePlan.checkBytes(stored, mode)`.
#[napi(object)]
pub struct NativeCheckBytesResult {
    pub ok: bool,
    /// Present when `ok` is true: empty for almost all values.
    pub hazards: Option<Vec<NativeJsonParseHazard>>,
    /// Present when `ok` is false: closed `CheckFailureCode` string.
    pub code: Option<String>,
    /// Present when `ok` is false: safe path without user values.
    pub path: Option<String>,
    /// Present when `ok` is false: safe refusal text without user values.
    pub reason: Option<String>,
}

/// Immutable compiled type plan handle held per TypeScript `Schema`.
/// Zero internal locks.
#[napi]
pub struct NativeTypePlan {
    plan: Arc<CompiledTypePlan>,
}

#[napi]
impl NativeTypePlan {
    /// Compile a plain JSON `{ root, nodes }` `TypePlanDesc` once per schema.
    #[napi(factory)]
    pub fn compile(desc_json: String) -> napi::Result<Self> {
        let compiled = CompiledTypePlan::from_json(&desc_json)
            .map_err(|err| Error::new(Status::InvalidArg, err.to_string()))?;
        Ok(Self {
            plan: Arc::new(compiled),
        })
    }

    #[napi(getter)]
    pub fn node_count(&self) -> u32 {
        u32::try_from(self.plan.node_count()).unwrap_or(u32::MAX)
    }

    /// Validate `stored` UTF-8 JSON bytes against this compiled type plan in
    /// one streaming pass. `mode` is `"stored"` (default, depth 300) or
    /// `"user_value"` (depth 200, no engine keys).
    #[napi]
    pub fn check_bytes(
        &self,
        #[napi(ts_arg_type = "Buffer")] stored: JsByteView<'_>,
        mode: Option<String>,
    ) -> napi::Result<NativeCheckBytesResult> {
        let check_mode = match mode.as_deref() {
            None | Some("stored") => CheckMode::Stored,
            Some("user_value") => CheckMode::UserValue,
            Some(other) => {
                return Err(Error::new(
                    Status::InvalidArg,
                    format!("mode must be 'stored' or 'user_value', not {other:?}"),
                ));
            }
        };
        match self.plan.check_bytes(stored.as_slice(), check_mode) {
            Ok(ok) => {
                let hazards = ok.hazards.into_iter().map(hazard_to_native).collect();
                Ok(NativeCheckBytesResult {
                    ok: true,
                    hazards: Some(hazards),
                    code: None,
                    path: None,
                    reason: None,
                })
            }
            Err(fail) => Ok(NativeCheckBytesResult {
                ok: false,
                hazards: None,
                code: Some(code_str(fail.code).to_owned()),
                path: Some(fail.path),
                reason: Some(fail.reason),
            }),
        }
    }
}

fn code_str(code: CheckFailureCode) -> &'static str {
    code.as_str()
}

fn hazard_to_native(h: JsonParseHazard) -> NativeJsonParseHazard {
    let path = h
        .path
        .into_iter()
        .map(|seg| match seg {
            HazardPathSeg::Key(k) => Either::A(k),
            HazardPathSeg::Index(i) => Either::B(u32::try_from(i).unwrap_or(u32::MAX)),
        })
        .collect();
    NativeJsonParseHazard {
        kind: h.kind.as_str().to_owned(),
        path,
        offset: u32::try_from(h.offset).unwrap_or(u32::MAX),
        len: u32::try_from(h.len).unwrap_or(u32::MAX),
    }
}
