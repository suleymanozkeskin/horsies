//! The type plan of a schema, and the check of stored bytes against it, for the TypeScript client.
//!
//! The client makes one [`NativeTypePlan`] for each schema. `checkBytesPacked` checks the bytes of a value in one pass.
//! `startCheckPacked` gives a check in steps for a long value, so that the event loop turns between them. Each call only
//! reads the bytes before it returns, so it borrows them ([`JsByteView`]).
//!
//! The answer names each place that `JSON.parse` does not keep, in one list of bytes with the member names in a table.
//! `parse_hazards.ts` of the client states the form of that list.

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use napi::bindgen_prelude::{Error, Status, Uint32Array, Uint8Array};
use napi_derive::napi;
use perennial_core::values::{
    ByteCheckStepper, CheckFailure, CheckFailureCode, CheckMode, CompiledTypePlan, PackedCheckOk,
    PackedCheckStep, ParseRanges,
};

use crate::values::js_bytes::JsByteView;

/// Default per-slice time budget for `NativeCheckStepper.step` (5 ms).
const DEFAULT_STEP_BUDGET_US: u32 = 5_000;

/// The fields of the answer of `NativeTypePlan.checkBytesPacked` and `NativeCheckStepper.step`. JavaScript reads them as
/// `NativePackedCheckResult` of `dts-header.d.ts`: a closed union of the passed check and each kind of refusal.
#[napi(object, object_from_js = false)]
pub struct NativePackedCheckFields {
    pub ok: bool,
    /// Packed binary hazard stream when `ok` is true and at least one hazard exists.
    pub hazards_buf: Option<Uint8Array>,
    /// The member names that `hazards_buf` and `splits` name by index, when one of them is there.
    pub path_keys: Option<Vec<String>>,
    /// The split points for a parse in ranges, as `ParseRanges` of the core states them, when there is at least one.
    pub splits: Option<Uint32Array>,
    /// `true` when a record of the text has its members in another order than its schema.
    pub other_member_order: Option<bool>,
    /// Failure metadata (present only when `ok` is false).
    pub code: Option<String>,
    pub path: Option<String>,
    pub reason: Option<String>,
    pub node_id: Option<u32>,
    pub member: Option<String>,
    pub ambiguous: Option<bool>,
    pub byte_offset: Option<u32>,
}

/// Time-budgeted resumable byte checker over a caller-held `Uint8Array`.
#[napi]
pub struct NativeCheckStepper {
    inner: Mutex<Option<ByteCheckStepper>>,
}

#[napi]
impl NativeCheckStepper {
    /// Goes on with the check for at most `budget_us` microseconds (default 5,000). `null`: it paused, and the next step
    /// goes on. The caller gives the same bytes to each step, and nothing writes them until the check ends.
    #[napi(ts_return_type = "NativePackedCheckResult | null")]
    pub fn step(
        &self,
        #[napi(ts_arg_type = "Uint8Array")] stored: JsByteView<'_>,
        budget_us: Option<u32>,
    ) -> napi::Result<Option<NativePackedCheckFields>> {
        let mut stepper = self
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| {
                Error::new(
                    Status::GenericFailure,
                    "NativeCheckStepper is already running or finished",
                )
            })?;
        let budget = Duration::from_micros(u64::from(budget_us.unwrap_or(DEFAULT_STEP_BUDGET_US)));
        match stepper.step(stored.as_slice(), budget) {
            PackedCheckStep::Paused => {
                let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
                *guard = Some(stepper);
                Ok(None)
            }
            PackedCheckStep::Done(outcome) => Ok(Some(packed_outcome_to_native(outcome))),
        }
    }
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

    /// Checks the UTF-8 JSON bytes `stored` in one pass. `mode` is `"stored"` (default: at most 300 levels) or
    /// `"user_value"` (at most 200 levels, and no key of the engine).
    #[napi(ts_return_type = "NativePackedCheckResult")]
    pub fn check_bytes_packed(
        &self,
        #[napi(ts_arg_type = "Uint8Array")] stored: JsByteView<'_>,
        mode: Option<String>,
        emit_integral_float_in_any: Option<bool>,
    ) -> napi::Result<NativePackedCheckFields> {
        let check_mode = parse_mode(mode.as_deref())?;
        let emit_if = emit_integral_float_in_any.unwrap_or(false);
        let outcome = self
            .plan
            .check_bytes_packed(stored.as_slice(), check_mode, emit_if);
        Ok(packed_outcome_to_native(outcome))
    }

    /// Starts a check in steps of `expected_len` bytes. Its answer gives split points for ranges of at most
    /// `range_maximum` bytes.
    #[napi]
    pub fn start_check_packed(
        &self,
        expected_len: u32,
        range_maximum: u32,
        mode: Option<String>,
        emit_integral_float_in_any: Option<bool>,
    ) -> napi::Result<NativeCheckStepper> {
        let range_maximum = NonZeroUsize::new(range_maximum as usize)
            .ok_or_else(|| Error::new(Status::InvalidArg, "range_maximum must not be 0"))?;
        let check_mode = parse_mode(mode.as_deref())?;
        let emit_if = emit_integral_float_in_any.unwrap_or(false);
        let stepper = ByteCheckStepper::new(
            Arc::clone(&self.plan),
            expected_len as usize,
            check_mode,
            emit_if,
            ParseRanges::AtMost(range_maximum),
        );
        Ok(NativeCheckStepper {
            inner: Mutex::new(Some(stepper)),
        })
    }
}

fn parse_mode(mode: Option<&str>) -> napi::Result<CheckMode> {
    match mode {
        None | Some("stored") => Ok(CheckMode::Stored),
        Some("user_value") => Ok(CheckMode::UserValue),
        Some(other) => Err(Error::new(
            Status::InvalidArg,
            format!("mode must be 'stored' or 'user_value', not {other:?}"),
        )),
    }
}

fn packed_outcome_to_native(
    outcome: Result<PackedCheckOk, CheckFailure>,
) -> NativePackedCheckFields {
    match outcome {
        Ok(packed) => {
            let has_hazards = !packed.hazards_buf.is_empty();
            let has_splits = !packed.splits.is_empty();
            NativePackedCheckFields {
                ok: true,
                hazards_buf: has_hazards.then(|| Uint8Array::new(packed.hazards_buf)),
                path_keys: (has_hazards || has_splits).then_some(packed.path_keys),
                splits: has_splits.then(|| Uint32Array::new(packed.splits)),
                other_member_order: packed.other_member_order.then_some(true),
                code: None,
                path: None,
                reason: None,
                node_id: None,
                member: None,
                ambiguous: None,
                byte_offset: None,
            }
        }
        Err(fail) => NativePackedCheckFields {
            ok: false,
            hazards_buf: None,
            path_keys: None,
            splits: None,
            other_member_order: None,
            code: Some(code_str(fail.code).to_owned()),
            path: Some(fail.path),
            reason: Some(fail.reason),
            node_id: fail.node_id.map(|id| u32::try_from(id).unwrap_or(u32::MAX)),
            member: fail.member,
            ambiguous: Some(fail.ambiguous),
            byte_offset: fail
                .byte_offset
                .map(|off| u32::try_from(off).unwrap_or(u32::MAX)),
        },
    }
}

fn code_str(code: CheckFailureCode) -> &'static str {
    code.as_str()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The code after `code`, in the order of the enum: the match has no wildcard, so a new code must take its place.
    fn code_after(code: CheckFailureCode) -> Option<CheckFailureCode> {
        match code {
            CheckFailureCode::NotUtf8 => Some(CheckFailureCode::BytesNotJson),
            CheckFailureCode::BytesNotJson => Some(CheckFailureCode::DuplicateKey),
            CheckFailureCode::DuplicateKey => Some(CheckFailureCode::LoneSurrogate),
            CheckFailureCode::LoneSurrogate => Some(CheckFailureCode::NonStandardConstant),
            CheckFailureCode::NonStandardConstant => Some(CheckFailureCode::NonFiniteFloat),
            CheckFailureCode::NonFiniteFloat => Some(CheckFailureCode::IntegerTooLong),
            CheckFailureCode::IntegerTooLong => Some(CheckFailureCode::TooDeep),
            CheckFailureCode::TooDeep => Some(CheckFailureCode::EngineKey),
            CheckFailureCode::EngineKey => Some(CheckFailureCode::WrongKind),
            CheckFailureCode::WrongKind => Some(CheckFailureCode::MemberMissing),
            CheckFailureCode::MemberMissing => Some(CheckFailureCode::MemberNotInType),
            CheckFailureCode::MemberNotInType => Some(CheckFailureCode::ValueRefused),
            CheckFailureCode::ValueRefused => Some(CheckFailureCode::NoUnionBranch),
            CheckFailureCode::NoUnionBranch => None,
        }
    }

    /// The declaration of the answer names every failure code of the core, and no other one.
    #[test]
    fn type_plan_declaration_names_each_failure_code() {
        let header = include_str!("../dts-header.d.ts");
        let declared = header
            .split("export type NativePackedCheckResult =")
            .nth(1)
            .expect("the declaration of the answer");
        let mut names: Vec<&str> = declared.split('\'').skip(1).step_by(2).collect();
        let mut codes: Vec<&str> =
            std::iter::successors(Some(CheckFailureCode::NotUtf8), |code| code_after(*code))
                .map(CheckFailureCode::as_str)
                .collect();
        names.sort_unstable();
        codes.sort_unstable();

        assert_eq!(names, codes);
    }
}
