//! Type-erased declared-error codecs and wire serde for `NodeOutcome`,
//! `RunEndHookInput`, and `StepEndHookInput`.
//!
//! Those three v9 types keep `E: Send + Sync + 'static` on their `Serialize`
//! and `Deserialize` implementations because `E` may be either a `HorsiesError`
//! enum (including `NoError`) or `ChildError<InnerE>`. Whenever a task or
//! workflow definition or call is constructed (where `E: HorsiesError` is
//! known), its codec and `ChildError<E>` codec are registered here by `TypeId`.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::{OnceLock, RwLock};

use chrono::{DateTime, SecondsFormat, Utc};
use serde::de::{self, DeserializeOwned};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use uuid::Uuid;

use crate::context::{
    ChildError, NodeOutcome, RunEnd, RunEndHookInput, StepEnd, StepEndHookInput, StepError,
};
use crate::definitions::{HorsiesError, NoError};
use crate::runs::{
    CancelCause, Cancelled, DeadlineCause, DeadlinePassed, EndJoinNotMet, FailureCode, NodeSkipped,
    OutcomePlaceholder, RefCodec, SystemFailure, WorkflowRunId, WorkflowRunRef,
};

const END_JOIN_NOT_MET_CODE: &str = "END_JOIN_NOT_MET";
const END_HOOK_INPUT_VERSION: u8 = 2;
pub(crate) const OUTCOME_PLACEHOLDER_KEY: &str = "__horsies_outcome_placeholder__";

#[derive(Debug, Clone)]
pub(crate) struct EncodedErrorEnvelope {
    pub(crate) code: String,
    pub(crate) message: Option<String>,
    pub(crate) data: Option<serde_json::Value>,
}

struct ErrorCodecEntry {
    is_declared_code: fn(&str) -> bool,
    encode: fn(&dyn Any) -> Result<EncodedErrorEnvelope, String>,
    decode: fn(
        code: &str,
        message: Option<&str>,
        data: Option<&serde_json::Value>,
        ended_at: Option<DateTime<Utc>>,
    ) -> Result<Box<dyn Any + Send + Sync>, String>,
    decode_str: fn(&str) -> Result<Box<dyn Any + Send + Sync>, String>,
}

fn registry() -> &'static RwLock<HashMap<TypeId, ErrorCodecEntry>> {
    static TABLE: OnceLock<RwLock<HashMap<TypeId, ErrorCodecEntry>>> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut map = HashMap::new();
        insert_for_error::<NoError>(&mut map);
        RwLock::new(map)
    })
}

fn insert_for_error<E: HorsiesError>(map: &mut HashMap<TypeId, ErrorCodecEntry>) {
    map.entry(TypeId::of::<E>()).or_insert(ErrorCodecEntry {
        is_declared_code: is_declared::<E>,
        encode: encode_declared::<E>,
        decode: decode_declared::<E>,
        decode_str: decode_declared_str::<E>,
    });
    map.entry(TypeId::of::<ChildError<E>>())
        .or_insert(ErrorCodecEntry {
            is_declared_code: is_child_error_code::<E>,
            encode: encode_child_error::<E>,
            decode: decode_child_error::<E>,
            decode_str: decode_child_error_str::<E>,
        });
}

/// Registers codecs for `E` and `ChildError<E>` in the process-wide lookup table.
pub(crate) fn register_error<E: HorsiesError>() {
    let table = registry();
    if let Ok(guard) = table.read() {
        if guard.contains_key(&TypeId::of::<E>())
            && guard.contains_key(&TypeId::of::<ChildError<E>>())
        {
            return;
        }
    }
    if let Ok(mut guard) = table.write() {
        insert_for_error::<E>(&mut guard);
    }
}

fn is_declared<E: HorsiesError>(code: &str) -> bool {
    E::CODES.contains(&code)
}

fn encode_declared<E: HorsiesError>(value: &dyn Any) -> Result<EncodedErrorEnvelope, String> {
    let err = value
        .downcast_ref::<E>()
        .ok_or_else(|| "error type mismatch while encoding declared error".to_owned())?;
    let data = serde_json::to_value(err).map_err(|cause| cause.to_string())?;
    Ok(EncodedErrorEnvelope {
        code: err.code().to_owned(),
        message: None,
        data: Some(data),
    })
}

fn decode_declared<E: HorsiesError>(
    code: &str,
    _message: Option<&str>,
    data: Option<&serde_json::Value>,
    _ended_at: Option<DateTime<Utc>>,
) -> Result<Box<dyn Any + Send + Sync>, String> {
    if !E::CODES.contains(&code) {
        return Err(format!(
            "error code `{code}` is not declared on this error type"
        ));
    }
    let data = data.ok_or_else(|| format!("declared error `{code}` has no stored data"))?;
    let err: E = serde_json::from_value(data.clone())
        .map_err(|cause| format!("declared error `{code}` did not decode: {cause}"))?;
    Ok(Box::new(err))
}

fn decode_declared_str<E: HorsiesError>(text: &str) -> Result<Box<dyn Any + Send + Sync>, String> {
    let err: E = serde_json::from_str(text).map_err(|cause| cause.to_string())?;
    Ok(Box::new(err))
}

fn is_child_error_code<E: HorsiesError>(code: &str) -> bool {
    code == END_JOIN_NOT_MET_CODE || E::CODES.contains(&code)
}

#[derive(Debug, Serialize, Deserialize)]
struct EndJoinNotMetJson {
    not_completed_node_ids: Vec<String>,
    total_not_completed: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ended_at: Option<DateTime<Utc>>,
}

fn encode_child_error<E: HorsiesError>(value: &dyn Any) -> Result<EncodedErrorEnvelope, String> {
    let err = value
        .downcast_ref::<ChildError<E>>()
        .ok_or_else(|| "error type mismatch while encoding ChildError".to_owned())?;
    match err {
        ChildError::Failed(inner) => encode_declared::<E>(inner),
        ChildError::EndJoinNotMet(not_met) => {
            let payload = EndJoinNotMetJson {
                not_completed_node_ids: not_met.not_completed.clone(),
                total_not_completed: not_met.total as usize,
                ended_at: Some(not_met.ended_at),
            };
            let data = serde_json::to_value(&payload).map_err(|cause| cause.to_string())?;
            Ok(EncodedErrorEnvelope {
                code: END_JOIN_NOT_MET_CODE.to_owned(),
                message: None,
                data: Some(data),
            })
        }
    }
}

fn decode_end_join_not_met(
    data: Option<&serde_json::Value>,
    ended_at: Option<DateTime<Utc>>,
) -> Result<EndJoinNotMet, String> {
    let data = data.ok_or_else(|| "END_JOIN_NOT_MET error has no stored detail".to_owned())?;
    let parsed: EndJoinNotMetJson = serde_json::from_value(data.clone())
        .map_err(|cause| format!("END_JOIN_NOT_MET detail did not decode: {cause}"))?;
    let ended_at = ended_at.or(parsed.ended_at).ok_or_else(|| {
        "END_JOIN_NOT_MET outcome is missing ended_at (awaiting core NodeOutcome ended_at support)"
            .to_owned()
    })?;
    let total = u32::try_from(parsed.total_not_completed).map_err(|_| {
        format!(
            "END_JOIN_NOT_MET total {} exceeds u32",
            parsed.total_not_completed
        )
    })?;
    Ok(EndJoinNotMet {
        not_completed: parsed.not_completed_node_ids,
        total,
        ended_at,
    })
}

fn decode_child_error<E: HorsiesError>(
    code: &str,
    message: Option<&str>,
    data: Option<&serde_json::Value>,
    ended_at: Option<DateTime<Utc>>,
) -> Result<Box<dyn Any + Send + Sync>, String> {
    if code == END_JOIN_NOT_MET_CODE {
        let not_met = decode_end_join_not_met(data, ended_at)?;
        return Ok(Box::new(ChildError::<E>::EndJoinNotMet(not_met)));
    }
    let boxed = decode_declared::<E>(code, message, data, ended_at)?;
    let inner = *boxed
        .downcast::<E>()
        .map_err(|_| "internal downcast failure for ChildError".to_owned())?;
    Ok(Box::new(ChildError::Failed(inner)))
}

fn decode_child_error_str<E: HorsiesError>(
    text: &str,
) -> Result<Box<dyn Any + Send + Sync>, String> {
    let inner: E = serde_json::from_str(text).map_err(|cause| cause.to_string())?;
    Ok(Box::new(ChildError::Failed(inner)))
}

pub(crate) fn encode_any_error<E: Send + Sync + 'static>(
    err: &E,
) -> Result<EncodedErrorEnvelope, String> {
    let table = registry()
        .read()
        .map_err(|_| "error codec registry lock poisoned".to_owned())?;
    let entry = table.get(&TypeId::of::<E>()).ok_or_else(|| {
        format!(
            "error type `{}` is not registered in Definitions",
            std::any::type_name::<E>()
        )
    })?;
    (entry.encode)(err)
}

pub(crate) fn decode_any_error<E: Send + Sync + 'static>(
    code: &str,
    message: Option<&str>,
    data: Option<&serde_json::Value>,
    ended_at: Option<DateTime<Utc>>,
) -> Result<Option<E>, String> {
    let table = registry()
        .read()
        .map_err(|_| "error codec registry lock poisoned".to_owned())?;
    let Some(entry) = table.get(&TypeId::of::<E>()) else {
        return Ok(None);
    };
    if !(entry.is_declared_code)(code) {
        return Ok(None);
    }
    let boxed = (entry.decode)(code, message, data, ended_at)?;
    let err = *boxed
        .downcast::<E>()
        .map_err(|_| "internal downcast failure for registered error".to_owned())?;
    Ok(Some(err))
}

pub(crate) fn decode_any_error_str<E: Send + Sync + 'static>(text: &str) -> Result<E, String> {
    let table = registry()
        .read()
        .map_err(|_| "error codec registry lock poisoned".to_owned())?;
    let entry = table.get(&TypeId::of::<E>()).ok_or_else(|| {
        format!(
            "error type `{}` is not registered in Definitions",
            std::any::type_name::<E>()
        )
    })?;
    let boxed = (entry.decode_str)(text)?;
    let err = *boxed
        .downcast::<E>()
        .map_err(|_| "internal downcast failure for registered error".to_owned())?;
    Ok(err)
}

// ---------------------------------------------------------------------------------------------------------------------
// Closed catalog string conversions
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) fn failure_code_from_str(code: &str) -> Option<FailureCode> {
    if let Some(built_in) = horsies_core::catalog::BuiltInCode::from_str_code(code) {
        return Some(FailureCode::BuiltIn(crate::mirror::built_in_code_of_core(
            built_in,
        )));
    }
    if let Some(wf) = horsies_core::catalog::WorkflowFailureCause::from_str_code(code) {
        return Some(FailureCode::Workflow(
            crate::mirror::workflow_failure_cause_of_core(wf),
        ));
    }
    None
}

pub(crate) fn failure_code_as_str(code: FailureCode) -> &'static str {
    match code {
        FailureCode::BuiltIn(c) => crate::mirror::built_in_code_to_core(c).as_str(),
        FailureCode::Workflow(c) => crate::mirror::workflow_failure_cause_to_core(c).as_str(),
    }
}

pub(crate) fn cancel_cause_from_str(code: &str) -> Option<CancelCause> {
    horsies_core::catalog::CancelCause::from_str_code(code).map(crate::mirror::cancel_cause_of_core)
}

pub(crate) fn cancel_cause_as_str(cause: CancelCause) -> &'static str {
    crate::mirror::cancel_cause_to_core(cause).as_str()
}

pub(crate) fn deadline_cause_from_str(code: &str) -> Option<DeadlineCause> {
    horsies_core::catalog::DeadlineCause::from_str_code(code)
        .map(crate::mirror::deadline_cause_of_core)
}

pub(crate) fn deadline_cause_as_str(cause: DeadlineCause) -> &'static str {
    crate::mirror::deadline_cause_to_core(cause).as_str()
}

// ---------------------------------------------------------------------------------------------------------------------
// NodeOutcome<T, E> serde (matches core args_merge::write_plain_outcome_json + GraphBuilder placeholders)
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct OutcomePlaceholderMarker {
    pub(crate) builder_id: u64,
    pub(crate) step_seq: i32,
}

#[derive(Debug, Serialize)]
struct OutcomePlaceholderEnvelope {
    #[serde(rename = "__horsies_outcome_placeholder__")]
    placeholder: OutcomePlaceholderMarker,
}

pub(crate) fn serialize_node_outcome<T: Serialize, E: Send + Sync + 'static, S: Serializer>(
    outcome: &NodeOutcome<T, E>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match outcome {
        NodeOutcome::NodeSkipped(skipped) => {
            if let Some(placeholder) = skipped.placeholder {
                let marker = OutcomePlaceholderEnvelope {
                    placeholder: OutcomePlaceholderMarker {
                        builder_id: placeholder.builder_id,
                        step_seq: placeholder.step_seq,
                    },
                };
                return marker.serialize(serializer);
            }
            let obj = serde_json::json!({
                "kind": "skipped",
                "code": "NODE_SKIPPED",
                "node_id": skipped.node,
                "step_seq": 0,
            });
            obj.serialize(serializer)
        }
        NodeOutcome::Completed(value) => {
            #[derive(Serialize)]
            struct OkWire<'a, V: Serialize> {
                kind: &'static str,
                value: &'a V,
            }
            OkWire { kind: "ok", value }.serialize(serializer)
        }
        NodeOutcome::Failed(err) => {
            let env = encode_any_error(err).map_err(serde::ser::Error::custom)?;
            let obj = serde_json::json!({
                "kind": "err",
                "code": env.code,
                "message": env.message,
                "data": env.data,
            });
            obj.serialize(serializer)
        }
        NodeOutcome::SystemFailure(failure) => {
            let obj = serde_json::json!({
                "kind": "err",
                "code": failure_code_as_str(failure.code),
                "message": failure.detail,
                "data": serde_json::Value::Null,
                "ended_at": failure.ended_at.to_rfc3339_opts(SecondsFormat::Micros, true),
            });
            obj.serialize(serializer)
        }
        NodeOutcome::Cancelled(cancelled) => {
            let obj = serde_json::json!({
                "kind": "cancelled",
                "code": "STEP_CANCELLED",
                "cancel_cause": cancel_cause_as_str(cancelled.cause),
                "ended_at": cancelled.ended_at.to_rfc3339_opts(SecondsFormat::Micros, true),
            });
            obj.serialize(serializer)
        }
        NodeOutcome::DeadlinePassed(passed) => {
            let obj = serde_json::json!({
                "kind": "err",
                "code": deadline_cause_as_str(passed.cause),
                "message": serde_json::Value::Null,
                "data": serde_json::Value::Null,
                "ended_at": passed.ended_at.to_rfc3339_opts(SecondsFormat::Micros, true),
            });
            obj.serialize(serializer)
        }
    }
}

fn option_none<T>() -> Option<T> {
    None
}

#[derive(Debug, Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct RawNodeOutcome<T> {
    kind: String,
    #[serde(default = "option_none")]
    value: Option<T>,
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    data: Option<serde_json::Value>,
    #[serde(default)]
    node_id: Option<String>,
    #[serde(default)]
    cancel_cause: Option<String>,
    #[serde(default)]
    ended_at: Option<DateTime<Utc>>,
}

pub(crate) fn deserialize_node_outcome<
    'de,
    T: Deserialize<'de>,
    E: Send + Sync + 'static,
    D: Deserializer<'de>,
>(
    deserializer: D,
) -> Result<NodeOutcome<T, E>, D::Error> {
    let raw = RawNodeOutcome::<T>::deserialize(deserializer)?;
    match raw.kind.as_str() {
        "ok" => {
            let value = raw.value.ok_or_else(|| de::Error::missing_field("value"))?;
            Ok(NodeOutcome::Completed(value))
        }
        "skipped" => {
            let node = raw.node_id.unwrap_or_default();
            Ok(NodeOutcome::NodeSkipped(NodeSkipped::of_node(node)))
        }
        "err" => {
            let code = raw
                .code
                .as_deref()
                .ok_or_else(|| de::Error::missing_field("code"))?;
            let data = raw.data.as_ref().filter(|v| !v.is_null());
            if let Some(err) =
                decode_any_error::<E>(code, raw.message.as_deref(), data, raw.ended_at)
                    .map_err(de::Error::custom)?
            {
                return Ok(NodeOutcome::Failed(err));
            }
            if let Some(dc) = deadline_cause_from_str(code) {
                let ended_at = raw.ended_at.ok_or_else(|| {
                    de::Error::custom(
                        "NodeOutcome::DeadlinePassed missing ended_at (awaiting core support)",
                    )
                })?;
                return Ok(NodeOutcome::DeadlinePassed(DeadlinePassed {
                    cause: dc,
                    ended_at,
                }));
            }
            if let Some(fc) = failure_code_from_str(code) {
                let ended_at = raw.ended_at.ok_or_else(|| {
                    de::Error::custom(
                        "NodeOutcome::SystemFailure missing ended_at (awaiting core support)",
                    )
                })?;
                return Ok(NodeOutcome::SystemFailure(SystemFailure {
                    code: fc,
                    detail: raw.message.unwrap_or_default(),
                    ended_at,
                }));
            }
            Err(de::Error::custom(format!(
                "unknown NodeOutcome error code `{code}`"
            )))
        }
        "cancelled" => {
            let cause_str = raw.cancel_cause.as_deref().ok_or_else(|| {
                de::Error::custom(
                    "NodeOutcome::Cancelled missing cancel_cause (awaiting core support)",
                )
            })?;
            let cause = cancel_cause_from_str(cause_str).ok_or_else(|| {
                de::Error::custom(format!("unknown NodeOutcome cancel cause `{cause_str}`"))
            })?;
            let ended_at = raw.ended_at.ok_or_else(|| {
                de::Error::custom("NodeOutcome::Cancelled missing ended_at (awaiting core support)")
            })?;
            Ok(NodeOutcome::Cancelled(Cancelled { cause, ended_at }))
        }
        other => Err(de::Error::custom(format!(
            "unsupported NodeOutcome kind `{other}`"
        ))),
    }
}

pub(crate) fn placeholder_outcome<T, E>(builder_id: u64, step_seq: i32) -> NodeOutcome<T, E> {
    NodeOutcome::NodeSkipped(NodeSkipped::of_placeholder(OutcomePlaceholder {
        builder_id,
        step_seq,
    }))
}

// ---------------------------------------------------------------------------------------------------------------------
// RunEndHookInput & StepEndHookInput wire serde (matches core hooks::input_text v2)
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct EndCauseWire {
    kind: String,
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct HookOutcomeWire<T> {
    kind: String,
    #[serde(default = "option_none")]
    value: Option<T>,
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    data: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct RunEndHookWire<In, T> {
    end_hook_input: u8,
    subject: String,
    run_id: String,
    workflow_name: String,
    workflow_version: u16,
    input: In,
    end_kind: String,
    end_cause: EndCauseWire,
    outcome: HookOutcomeWire<T>,
    ended_at: DateTime<Utc>,
}

pub(crate) fn serialize_run_end_hook_input<
    In: Serialize,
    T: Serialize,
    E: Send + Sync + 'static,
    S: Serializer,
>(
    hook: &RunEndHookInput<In, T, E>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let (end_kind, end_cause, outcome, ended_at) = match &hook.end {
        RunEnd::Completed(value) => (
            "COMPLETED",
            serde_json::json!({"kind": "NONE"}),
            serde_json::json!({"kind": "VALUE", "value": value}),
            Utc::now(),
        ),
        RunEnd::Failed(err) => {
            let env = encode_any_error(err).map_err(serde::ser::Error::custom)?;
            let mut out = serde_json::Map::new();
            out.insert("kind".to_owned(), serde_json::json!("ERROR"));
            out.insert("code".to_owned(), serde_json::json!(env.code));
            if let Some(msg) = env.message {
                out.insert("message".to_owned(), serde_json::json!(msg));
            }
            if let Some(data) = env.data {
                out.insert("data".to_owned(), data);
            }
            (
                "FAILED",
                serde_json::json!({"kind": "STORED_ERROR"}),
                serde_json::Value::Object(out),
                Utc::now(),
            )
        }
        RunEnd::SystemFailure(failure) => match failure.code {
            FailureCode::Workflow(wf) => (
                "FAILED",
                serde_json::json!({
                    "kind": "WORKFLOW_FAILURE",
                    "code": crate::mirror::workflow_failure_cause_to_core(wf).as_str(),
                    "reason": failure.detail,
                }),
                serde_json::json!({"kind": "NONE"}),
                failure.ended_at,
            ),
            FailureCode::BuiltIn(bi) => (
                "FAILED",
                serde_json::json!({"kind": "STORED_ERROR"}),
                serde_json::json!({
                    "kind": "ERROR",
                    "code": crate::mirror::built_in_code_to_core(bi).as_str(),
                    "message": failure.detail,
                }),
                failure.ended_at,
            ),
        },
        RunEnd::Cancelled(cancelled) => (
            "CANCELLED",
            serde_json::json!({"kind": "CANCEL", "code": cancel_cause_as_str(cancelled.cause)}),
            serde_json::json!({"kind": "NONE"}),
            cancelled.ended_at,
        ),
        RunEnd::DeadlinePassed(passed) => (
            "DEADLINE_PASSED",
            serde_json::json!({"kind": "DEADLINE", "code": deadline_cause_as_str(passed.cause)}),
            serde_json::json!({"kind": "NONE"}),
            passed.ended_at,
        ),
        RunEnd::ChildStepReleased { .. } => crate::link::defect(
            "run end hook input".to_owned(),
            "a run end hook input never holds a released child step".to_owned(),
        ),
        RunEnd::EndJoinNotMet(not_met) => (
            "FAILED",
            serde_json::json!({"kind": "STORED_ERROR"}),
            serde_json::json!({
                "kind": "ERROR",
                "code": END_JOIN_NOT_MET_CODE,
                "data": {
                    "not_completed_node_ids": not_met.not_completed,
                    "total_not_completed": not_met.total,
                },
            }),
            not_met.ended_at,
        ),
    };
    let input_val = serde_json::to_value(&hook.input).map_err(serde::ser::Error::custom)?;
    let obj = serde_json::json!({
        "end_hook_input": END_HOOK_INPUT_VERSION,
        "subject": "RUN_END",
        "run_id": hook.run.id().to_core().uuid().to_string(),
        "workflow_name": hook.run.workflow_name(),
        "workflow_version": hook.run.workflow_version(),
        "input": input_val,
        "end_kind": end_kind,
        "end_cause": end_cause,
        "outcome": outcome,
        "ended_at": ended_at.to_rfc3339_opts(SecondsFormat::Micros, true),
        "end_request": {"kind": "NOT_REQUESTED"},
    });
    obj.serialize(serializer)
}

pub(crate) fn deserialize_run_end_hook_input<
    'de,
    In: DeserializeOwned,
    T: DeserializeOwned,
    E: Send + Sync + 'static,
    D: Deserializer<'de>,
>(
    deserializer: D,
) -> Result<RunEndHookInput<In, T, E>, D::Error> {
    let raw = RunEndHookWire::<In, T>::deserialize(deserializer)?;
    if raw.end_hook_input != END_HOOK_INPUT_VERSION {
        return Err(de::Error::custom(format!(
            "unsupported end_hook_input version {}",
            raw.end_hook_input
        )));
    }
    if raw.subject != "RUN_END" {
        return Err(de::Error::custom(format!(
            "expected RUN_END hook subject, got `{}`",
            raw.subject
        )));
    }
    let uuid = Uuid::parse_str(&raw.run_id)
        .map_err(|cause| de::Error::custom(format!("invalid run_id: {cause}")))?;
    let run = WorkflowRunRef::of_parts(
        WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(uuid)),
        raw.workflow_name,
        raw.workflow_version,
        RefCodec::<In, T, E>::for_hook(),
    );
    let end = decode_run_end_wire(
        raw.end_kind.as_str(),
        raw.end_cause,
        raw.outcome,
        raw.ended_at,
    )
    .map_err(de::Error::custom)?;
    Ok(RunEndHookInput {
        run,
        input: raw.input,
        end,
    })
}

fn decode_run_end_wire<T, E: Send + Sync + 'static>(
    end_kind: &str,
    end_cause: EndCauseWire,
    outcome: HookOutcomeWire<T>,
    ended_at: DateTime<Utc>,
) -> Result<RunEnd<T, E>, String> {
    match end_kind {
        "COMPLETED" => {
            if outcome.kind != "VALUE" {
                return Err(format!(
                    "COMPLETED run end hook had outcome `{}`",
                    outcome.kind
                ));
            }
            let value = outcome
                .value
                .ok_or_else(|| "COMPLETED run end hook missing value".to_owned())?;
            Ok(RunEnd::Completed(value))
        }
        "CANCELLED" => {
            let code = end_cause
                .code
                .as_deref()
                .ok_or_else(|| "CANCELLED run end hook missing cancel code".to_owned())?;
            let cause = cancel_cause_from_str(code)
                .ok_or_else(|| format!("unknown cancel cause `{code}`"))?;
            Ok(RunEnd::Cancelled(Cancelled { cause, ended_at }))
        }
        "DEADLINE_PASSED" => {
            let code = end_cause
                .code
                .as_deref()
                .ok_or_else(|| "DEADLINE_PASSED run end hook missing deadline code".to_owned())?;
            let cause = deadline_cause_from_str(code)
                .ok_or_else(|| format!("unknown deadline cause `{code}`"))?;
            Ok(RunEnd::DeadlinePassed(DeadlinePassed { cause, ended_at }))
        }
        "FAILED" => {
            if end_cause.kind == "WORKFLOW_FAILURE" {
                let code = end_cause
                    .code
                    .as_deref()
                    .ok_or_else(|| "WORKFLOW_FAILURE missing code".to_owned())?;
                let wf = horsies_core::catalog::WorkflowFailureCause::from_str_code(code)
                    .ok_or_else(|| format!("unknown workflow failure cause `{code}`"))?;
                return Ok(RunEnd::SystemFailure(SystemFailure {
                    code: FailureCode::Workflow(crate::mirror::workflow_failure_cause_of_core(wf)),
                    detail: end_cause.reason.unwrap_or_default(),
                    ended_at,
                }));
            }
            let code = outcome
                .code
                .as_deref()
                .ok_or_else(|| "FAILED run end hook missing error code".to_owned())?;
            let data = outcome.data.as_ref().filter(|v| !v.is_null());
            if code == END_JOIN_NOT_MET_CODE {
                let not_met = decode_end_join_not_met(data, Some(ended_at))?;
                return Ok(RunEnd::EndJoinNotMet(not_met));
            }
            if let Some(err) =
                decode_any_error::<E>(code, outcome.message.as_deref(), data, Some(ended_at))?
            {
                return Ok(RunEnd::Failed(err));
            }
            if let Some(fc) = failure_code_from_str(code) {
                return Ok(RunEnd::SystemFailure(SystemFailure {
                    code: fc,
                    detail: outcome.message.unwrap_or_default(),
                    ended_at,
                }));
            }
            Err(format!("unknown run failure code `{code}`"))
        }
        other => Err(format!("unknown run end_kind `{other}`")),
    }
}

#[derive(Debug, Deserialize)]
struct StepWorkWire {
    kind: String,
    id: String,
}

#[derive(Debug, Deserialize)]
struct StepEndHookWire<In, T> {
    end_hook_input: u8,
    subject: String,
    run_id: String,
    step_seq: i32,
    step_state: String,
    end_cause: EndCauseWire,
    work: StepWorkWire,
    input: In,
    outcome: HookOutcomeWire<T>,
    ended_at: DateTime<Utc>,
}

pub(crate) fn serialize_step_end_hook_input<
    In: Serialize,
    T: Serialize,
    E: Send + Sync + 'static,
    S: Serializer,
>(
    hook: &StepEndHookInput<In, T, E>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let (step_state, end_cause, work, outcome, ended_at) = match &hook.end {
        StepEnd::ChildReleased { child, released_at } => (
            "RELEASED",
            serde_json::json!({"kind": "CHILD_RELEASED"}),
            serde_json::json!({"kind": "CHILD_RUN", "id": child.to_core().uuid().to_string()}),
            serde_json::json!({"kind": "NONE"}),
            *released_at,
        ),
        StepEnd::Ended(Ok(value)) => (
            "SUCCEEDED",
            serde_json::json!({"kind": "NONE"}),
            serde_json::json!({"kind": "TASK_RUN", "id": Uuid::nil().to_string(), "superseded_attempts": 0}),
            serde_json::json!({"kind": "VALUE", "value": value}),
            Utc::now(),
        ),
        StepEnd::Ended(Err(StepError::Failed(err))) => {
            let env = encode_any_error(err).map_err(serde::ser::Error::custom)?;
            let mut out = serde_json::Map::new();
            out.insert("kind".to_owned(), serde_json::json!("ERROR"));
            out.insert("code".to_owned(), serde_json::json!(env.code));
            if let Some(msg) = env.message {
                out.insert("message".to_owned(), serde_json::json!(msg));
            }
            if let Some(data) = env.data {
                out.insert("data".to_owned(), data);
            }
            (
                "FAILED",
                serde_json::json!({"kind": "STORED_ERROR"}),
                serde_json::json!({"kind": "TASK_RUN", "id": Uuid::nil().to_string(), "superseded_attempts": 0}),
                serde_json::Value::Object(out),
                Utc::now(),
            )
        }
        StepEnd::Ended(Err(StepError::SystemFailure(failure))) => match failure.code {
            FailureCode::Workflow(wf) => (
                "FAILED",
                serde_json::json!({
                    "kind": "WORKFLOW_FAILURE",
                    "code": crate::mirror::workflow_failure_cause_to_core(wf).as_str(),
                    "reason": failure.detail,
                }),
                serde_json::json!({"kind": "CHILD_RUN", "id": Uuid::nil().to_string()}),
                serde_json::json!({"kind": "NONE"}),
                failure.ended_at,
            ),
            FailureCode::BuiltIn(bi) => (
                "FAILED",
                serde_json::json!({"kind": "STORED_ERROR"}),
                serde_json::json!({"kind": "TASK_RUN", "id": Uuid::nil().to_string(), "superseded_attempts": 0}),
                serde_json::json!({
                    "kind": "ERROR",
                    "code": crate::mirror::built_in_code_to_core(bi).as_str(),
                    "message": failure.detail,
                }),
                failure.ended_at,
            ),
        },
        StepEnd::Ended(Err(StepError::Cancelled(cancelled))) => (
            "CANCELLED",
            serde_json::json!({"kind": "CANCEL", "code": cancel_cause_as_str(cancelled.cause)}),
            serde_json::json!({"kind": "TASK_RUN", "id": Uuid::nil().to_string(), "superseded_attempts": 0}),
            serde_json::json!({"kind": "NONE"}),
            cancelled.ended_at,
        ),
        StepEnd::Ended(Err(StepError::DeadlinePassed(passed))) => (
            "FAILED",
            serde_json::json!({"kind": "DEADLINE", "code": deadline_cause_as_str(passed.cause)}),
            serde_json::json!({"kind": "TASK_RUN", "id": Uuid::nil().to_string(), "superseded_attempts": 0}),
            serde_json::json!({"kind": "NONE"}),
            passed.ended_at,
        ),
    };
    let input_val = serde_json::to_value(&hook.input).map_err(serde::ser::Error::custom)?;
    let obj = serde_json::json!({
        "end_hook_input": END_HOOK_INPUT_VERSION,
        "subject": "STEP_END",
        "run_id": hook.run.to_core().uuid().to_string(),
        "step_seq": hook.step,
        "step_state": step_state,
        "end_cause": end_cause,
        "work": work,
        "input": input_val,
        "outcome": outcome,
        "ended_at": ended_at.to_rfc3339_opts(SecondsFormat::Micros, true),
    });
    obj.serialize(serializer)
}

pub(crate) fn deserialize_step_end_hook_input<
    'de,
    In: Deserialize<'de>,
    T: Deserialize<'de>,
    E: Send + Sync + 'static,
    D: Deserializer<'de>,
>(
    deserializer: D,
) -> Result<StepEndHookInput<In, T, E>, D::Error> {
    let raw = StepEndHookWire::<In, T>::deserialize(deserializer)?;
    if raw.end_hook_input != END_HOOK_INPUT_VERSION {
        return Err(de::Error::custom(format!(
            "unsupported end_hook_input version {}",
            raw.end_hook_input
        )));
    }
    if raw.subject != "STEP_END" {
        return Err(de::Error::custom(format!(
            "expected STEP_END hook subject, got `{}`",
            raw.subject
        )));
    }
    let run_uuid = Uuid::parse_str(&raw.run_id)
        .map_err(|cause| de::Error::custom(format!("invalid run_id: {cause}")))?;
    let step = u32::try_from(raw.step_seq)
        .map_err(|_| de::Error::custom(format!("invalid step_seq {}", raw.step_seq)))?;
    let end = decode_step_end_wire(
        raw.step_state.as_str(),
        raw.end_cause,
        &raw.work,
        raw.outcome,
        raw.ended_at,
    )
    .map_err(de::Error::custom)?;
    Ok(StepEndHookInput {
        run: WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(run_uuid)),
        step,
        input: raw.input,
        end,
    })
}

fn decode_step_end_wire<T, E: Send + Sync + 'static>(
    step_state: &str,
    end_cause: EndCauseWire,
    work: &StepWorkWire,
    outcome: HookOutcomeWire<T>,
    ended_at: DateTime<Utc>,
) -> Result<StepEnd<T, E>, String> {
    match step_state {
        "SUCCEEDED" => {
            if outcome.kind != "VALUE" {
                return Err(format!(
                    "SUCCEEDED step end hook had outcome `{}`",
                    outcome.kind
                ));
            }
            let value = outcome
                .value
                .ok_or_else(|| "SUCCEEDED step end hook missing value".to_owned())?;
            Ok(StepEnd::Ended(Ok(value)))
        }
        "RELEASED" => {
            let child_uuid = Uuid::parse_str(&work.id)
                .map_err(|cause| format!("invalid child run id: {cause}"))?;
            Ok(StepEnd::ChildReleased {
                child: WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(
                    child_uuid,
                )),
                released_at: ended_at,
            })
        }
        "CANCELLED" => {
            let code = end_cause
                .code
                .as_deref()
                .ok_or_else(|| "CANCELLED step end hook missing cancel code".to_owned())?;
            let cause = cancel_cause_from_str(code)
                .ok_or_else(|| format!("unknown cancel cause `{code}`"))?;
            Ok(StepEnd::Ended(Err(StepError::Cancelled(Cancelled {
                cause,
                ended_at,
            }))))
        }
        "FAILED" => {
            if end_cause.kind == "DEADLINE" {
                let code = end_cause
                    .code
                    .as_deref()
                    .ok_or_else(|| "DEADLINE step end hook missing deadline code".to_owned())?;
                let cause = deadline_cause_from_str(code)
                    .ok_or_else(|| format!("unknown deadline cause `{code}`"))?;
                return Ok(StepEnd::Ended(Err(StepError::DeadlinePassed(
                    DeadlinePassed { cause, ended_at },
                ))));
            }
            if end_cause.kind == "WORKFLOW_FAILURE" {
                let code = end_cause
                    .code
                    .as_deref()
                    .ok_or_else(|| "WORKFLOW_FAILURE missing code".to_owned())?;
                let wf = horsies_core::catalog::WorkflowFailureCause::from_str_code(code)
                    .ok_or_else(|| format!("unknown workflow failure cause `{code}`"))?;
                return Ok(StepEnd::Ended(Err(StepError::SystemFailure(
                    SystemFailure {
                        code: FailureCode::Workflow(crate::mirror::workflow_failure_cause_of_core(
                            wf,
                        )),
                        detail: end_cause.reason.unwrap_or_default(),
                        ended_at,
                    },
                ))));
            }
            let code = outcome
                .code
                .as_deref()
                .ok_or_else(|| "FAILED step end hook missing error code".to_owned())?;
            let data = outcome.data.as_ref().filter(|v| !v.is_null());
            if let Some(err) =
                decode_any_error::<E>(code, outcome.message.as_deref(), data, Some(ended_at))?
            {
                return Ok(StepEnd::Ended(Err(StepError::Failed(err))));
            }
            if let Some(fc) = failure_code_from_str(code) {
                return Ok(StepEnd::Ended(Err(StepError::SystemFailure(
                    SystemFailure {
                        code: fc,
                        detail: outcome.message.unwrap_or_default(),
                        ended_at,
                    },
                ))));
            }
            if let Some(dc) = deadline_cause_from_str(code) {
                return Ok(StepEnd::Ended(Err(StepError::DeadlinePassed(
                    DeadlinePassed {
                        cause: dc,
                        ended_at,
                    },
                ))));
            }
            Err(format!("unknown step failure code `{code}`"))
        }
        other => Err(format!("unknown step_state `{other}`")),
    }
}
