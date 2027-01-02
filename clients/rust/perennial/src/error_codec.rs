//! Type-erased declared-error codecs, the closed-catalog code texts, and the wire form of a step outcome.
//!
//! A step outcome that crosses the wire (`NodeOutcome`, the input of an end hook) has a declared error `E` and a set
//! of end reasons `N`. Whenever a task or workflow definition or call is built (where `E: PerennialError` is known),
//! the codec of `E` is registered here by `TypeId`, so a type that holds only `E: Send + Sync + 'static` can still
//! write and read it. An end reason set `N` takes part through [`EndReasonWire`].
//!
//! The wire form is the one of the core (`args_merge::write_plain_outcome_json` and the end hook input text), so a
//! change here is a change of the stored format.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::{OnceLock, RwLock};

use chrono::{DateTime, SecondsFormat, Utc};
use serde::de::{self, DeserializeOwned};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;

use crate::code_sets::*;
use crate::definitions::{NoError, PerennialError};
use crate::json_values::{boxed_value_of_json, present, record_text_of, value_of_json};
use crate::outcomes::{NotCompleted, StepError};
use crate::reasons::*;
use crate::runs::WorkflowRunId;

/// The key of the JSON member that a graph builder writes in place of the outcome of a node that has not run yet.
pub(crate) const OUTCOME_PLACEHOLDER_KEY: &str = "__perennial_outcome_placeholder__";

#[derive(Debug, Clone)]
pub(crate) struct EncodedErrorEnvelope {
    pub(crate) code: String,
    pub(crate) message: Option<String>,
    pub(crate) data: Option<Box<RawValue>>,
}

struct ErrorCodecEntry {
    is_declared_code: fn(&str) -> bool,
    encode: fn(&dyn Any) -> Result<EncodedErrorEnvelope, String>,
    decode: fn(code: &str, data: Option<&str>) -> Result<Box<dyn Any + Send + Sync>, String>,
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

fn insert_for_error<E: PerennialError>(map: &mut HashMap<TypeId, ErrorCodecEntry>) {
    let _ = map.entry(TypeId::of::<E>()).or_insert(ErrorCodecEntry {
        is_declared_code: is_declared::<E>,
        encode: encode_declared::<E>,
        decode: decode_declared::<E>,
        decode_str: decode_declared_str::<E>,
    });
}

/// Registers the codec of `E` in the process-wide lookup table. A second registration of the same type changes
/// nothing.
pub(crate) fn register_error<E: PerennialError>() {
    let table = registry();
    if let Ok(guard) = table.read()
        && guard.contains_key(&TypeId::of::<E>())
    {
        return;
    }
    if let Ok(mut guard) = table.write() {
        insert_for_error::<E>(&mut guard);
    }
}

fn is_declared<E: PerennialError>(code: &str) -> bool {
    E::CODES.contains(&code)
}

fn encode_declared<E: PerennialError>(value: &dyn Any) -> Result<EncodedErrorEnvelope, String> {
    let err = value
        .downcast_ref::<E>()
        .ok_or_else(|| "error type mismatch while encoding declared error".to_owned())?;
    let data = raw_json_of(err)?;
    Ok(EncodedErrorEnvelope {
        code: err.code().to_owned(),
        message: None,
        data: Some(data),
    })
}

fn decode_declared<E: PerennialError>(
    code: &str,
    data: Option<&str>,
) -> Result<Box<dyn Any + Send + Sync>, String> {
    if !E::CODES.contains(&code) {
        return Err(format!(
            "error code `{code}` is not declared on this error type"
        ));
    }
    let data = data.ok_or_else(|| format!("declared error `{code}` has no stored data"))?;
    let err = value_of_json::<E>(data.as_bytes())
        .map_err(|cause| format!("declared error `{code}` did not decode: {cause}"))?;
    Ok(Box::new(err))
}

fn decode_declared_str<E: PerennialError>(
    text: &str,
) -> Result<Box<dyn Any + Send + Sync>, String> {
    let err = value_of_json::<E>(text.as_bytes())?;
    Ok(Box::new(err))
}

fn entry_error<E>() -> String {
    format!(
        "error type `{}` is not registered in Definitions",
        std::any::type_name::<E>()
    )
}

/// The envelope (code, message, data) of a declared error. Refuses a type that no definition registered.
pub(crate) fn encode_any_error<E: Send + Sync + 'static>(
    err: &E,
) -> Result<EncodedErrorEnvelope, String> {
    let table = registry()
        .read()
        .map_err(|_| "error codec registry lock poisoned".to_owned())?;
    let entry = table.get(&TypeId::of::<E>()).ok_or_else(entry_error::<E>)?;
    (entry.encode)(err)
}

/// The declared error `E` of a stored code and its raw JSON data, without a `serde_json::Value` intermediate (every
/// digit of a wide integer stays). `Ok(None)`: `E` is not registered, or does not declare `code`.
pub(crate) fn decode_any_error_raw<E: Send + Sync + 'static>(
    code: &str,
    data: Option<&RawValue>,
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
    let boxed = (entry.decode)(code, data.map(RawValue::get))?;
    let err = *boxed
        .downcast::<E>()
        .map_err(|_| "internal downcast failure for registered error".to_owned())?;
    Ok(Some(err))
}

/// The declared error `E` of a stored JSON text. Refuses a type that no definition registered.
pub(crate) fn decode_any_error_str<E: Send + Sync + 'static>(text: &str) -> Result<E, String> {
    let table = registry()
        .read()
        .map_err(|_| "error codec registry lock poisoned".to_owned())?;
    let entry = table.get(&TypeId::of::<E>()).ok_or_else(entry_error::<E>)?;
    let boxed = (entry.decode_str)(text)?;
    let err = *boxed
        .downcast::<E>()
        .map_err(|_| "internal downcast failure for registered error".to_owned())?;
    Ok(err)
}

// ---------------------------------------------------------------------------------------------------------------------
// Closed catalog code texts
// ---------------------------------------------------------------------------------------------------------------------

/// The failure cause of a code text: a built-in code or a workflow failure cause. `None`: no such code.
pub(crate) fn failure_cause_from_str(code: &str) -> Option<FailureCause> {
    // The client's own list of built-in codes: it holds `UnhandledMaybeOutcome`, which the core does not list yet.
    if let Some(built_in) = crate::definitions::BuiltInCode::from_text(code) {
        return Some(FailureCause::from(built_in));
    }
    perennial_core::catalog::WorkflowFailureCause::from_str_code(code)
        .map(|cause| FailureCause::from(crate::mirror::workflow_failure_cause_of_core(cause)))
}

pub(crate) fn cancel_cause_from_str(code: &str) -> Option<CancelCause> {
    perennial_core::catalog::CancelCause::from_str_code(code)
        .map(crate::mirror::cancel_cause_of_core)
}

pub(crate) fn deadline_cause_from_str(code: &str) -> Option<DeadlineCause> {
    perennial_core::catalog::DeadlineCause::from_str_code(code)
        .map(crate::mirror::deadline_cause_of_core)
}

// ---------------------------------------------------------------------------------------------------------------------
// The end reasons on the wire
// ---------------------------------------------------------------------------------------------------------------------

/// One end reason as it crosses the wire, with the whole catalog of each coded class. A set of end reasons `N`
/// converts to and from it; a code outside the exact set of `N` is refused when it is read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndWire {
    BuiltInFailure {
        cause: FailureCause,
        detail: Option<String>,
        ended_at: Timestampz,
    },
    FailedOutcomeReturned {
        cause: ReturnedOutcome,
        detail: String,
        ended_at: Timestampz,
    },
    Cancelled {
        cause: CancelCause,
        ended_at: Timestampz,
    },
    DeadlinePassed {
        cause: DeadlineCause,
        ended_at: Timestampz,
    },
    EndJoinNotMet {
        not_completed: Vec<String>,
        total: u32,
        ended_at: Timestampz,
    },
    NodeSkipped {
        node: String,
    },
    ChildStepKeptRunning {
        child: WorkflowRunId,
        parent_ended_at: Timestampz,
    },
}

type Timestampz = DateTime<Utc>;

/// The canonical `error_data` envelope object of a returned failed outcome.
///
/// A cause nested deeper than the stored JSON nesting maximum of the core (`perennial_core::values::MAX_JSON_DEPTH`;
/// the outermost cause is level 1) is a defect of the body that built it, with the subject `failed outcome`: the core
/// would refuse the text. Nothing is written for it. The walk has no recursion: its length is at most the maximum,
/// and a deep chain does not use the stack of the thread.
pub(crate) fn returned_outcome_envelope(cause: &ReturnedOutcome) -> serde_json::Value {
    let mut chain: Vec<&ReturnedOutcome> = Vec::new();
    let mut current = cause;
    loop {
        if chain.len() >= perennial_core::values::MAX_JSON_DEPTH {
            crate::link::defect(
                "failed outcome".to_owned(),
                format!(
                    "the returned failed outcome cause nests deeper than {} levels",
                    perennial_core::values::MAX_JSON_DEPTH
                ),
            );
        }
        chain.push(current);
        match current {
            ReturnedOutcome::FailedOutcomeWithCause(outcome) => current = &outcome.cause,
            ReturnedOutcome::ReturnedDeclaredError(_) | ReturnedOutcome::FailedOutcome(_) => break,
        }
    }
    let mut nested = serde_json::Value::Null;
    for one in chain.into_iter().rev() {
        nested = returned_outcome_level(one, nested);
    }
    nested
}

/// The envelope object of one level. `nested` is the envelope of the cause of the level (`null` for the innermost).
fn returned_outcome_level(cause: &ReturnedOutcome, nested: serde_json::Value) -> serde_json::Value {
    match cause {
        ReturnedOutcome::ReturnedDeclaredError(error) => serde_json::json!({
            "v": 1,
            "kind": "DECLARED_ERROR",
            "outcome": "ReturnedDeclaredError",
            "code": error.code,
            "message": serde_json::Value::Null,
            "data_text": error.data.text,
            "ended_at_micros": serde_json::Value::Null,
            "cause": serde_json::Value::Null,
        }),
        ReturnedOutcome::FailedOutcome(outcome) => serde_json::json!({
            "v": 1,
            "kind": "FAILED_OUTCOME",
            "outcome": "FailedOutcome",
            "code": outcome.code.text(),
            "message": outcome.detail,
            "data_text": serde_json::Value::Null,
            "ended_at_micros": serde_json::Value::Null,
            "cause": serde_json::Value::Null,
        }),
        ReturnedOutcome::FailedOutcomeWithCause(outcome) => serde_json::json!({
            "v": 1,
            "kind": "FAILED_OUTCOME",
            "outcome": "FailedOutcomeWithCause",
            "code": "FAILED_OUTCOME_RETURNED",
            "message": outcome.detail,
            "data_text": serde_json::Value::Null,
            "ended_at_micros": serde_json::Value::Null,
            "cause": nested,
        }),
    }
}

/// The canonical `error_data` JSON bytes of a returned failed outcome. A cause nested beyond the bound is a defect
/// (see [`returned_outcome_envelope`]).
pub(crate) fn returned_outcome_envelope_bytes(cause: &ReturnedOutcome) -> Vec<u8> {
    match serde_json::to_vec(&returned_outcome_envelope(cause)) {
        Ok(bytes) => bytes,
        Err(failure) => crate::link::defect(
            "failed outcome".to_owned(),
            format!("the returned failed outcome envelope did not write as JSON text: {failure}"),
        ),
    }
}

/// Reads a returned failed outcome from its canonical `error_data` envelope value.
pub(crate) fn returned_outcome_from_value(
    value: &serde_json::Value,
) -> Result<ReturnedOutcome, String> {
    let Some(envelope) = value.as_object() else {
        return Err("the returned failed outcome envelope is not an object".to_owned());
    };
    let Some(kind) = envelope.get("kind").and_then(serde_json::Value::as_str) else {
        return Err("the returned failed outcome envelope has no kind".to_owned());
    };
    let Some(code) = envelope.get("code").and_then(serde_json::Value::as_str) else {
        return Err("the returned failed outcome envelope has no code".to_owned());
    };
    if envelope.get("v").and_then(serde_json::Value::as_u64) != Some(1) {
        return Err("the returned failed outcome envelope has no v=1".to_owned());
    }
    let message = envelope
        .get("message")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    let data_text = match envelope.get("data_text") {
        Some(serde_json::Value::String(text)) => {
            let _strict = perennial_core::values::JsonText::parse(text)
                .map_err(|cause| format!("the returned outcome data_text is not JSON: {cause}"))?;
            Some(text.clone())
        }
        Some(serde_json::Value::Null) | None => None,
        Some(_) => return Err("the returned outcome data_text is not text".to_owned()),
    };
    match kind {
        "DECLARED_ERROR" => {
            let Some(data_text) = data_text else {
                return Err(
                    "the declared error cause has no data_text; absent data is not the JSON value null"
                        .to_owned(),
                );
            };
            let size_bytes = u64::try_from(data_text.len()).unwrap_or(u64::MAX);
            Ok(ReturnedOutcome::ReturnedDeclaredError(
                ReturnedDeclaredError {
                    code: code.to_owned(),
                    data: crate::runs::EncodedValue {
                        text: data_text,
                        size_bytes,
                    },
                },
            ))
        }
        "FAILED_OUTCOME" if code == "FAILED_OUTCOME_RETURNED" => {
            let Some(cause) = envelope.get("cause") else {
                return Err("the nested returned outcome cause is missing".to_owned());
            };
            let nested = returned_outcome_from_value(cause)?;
            Ok(ReturnedOutcome::FailedOutcomeWithCause(
                FailedOutcomeWithCause {
                    detail: message,
                    cause: Box::new(nested),
                },
            ))
        }
        "FAILED_OUTCOME" => {
            let reason_code = reason_code_of_text(code)
                .ok_or_else(|| format!("{code} is not a reason code of a returned outcome"))?;
            Ok(ReturnedOutcome::FailedOutcome(FailedOutcome {
                code: reason_code,
                detail: message,
            }))
        }
        other => Err(format!("unknown returned failed outcome kind `{other}`")),
    }
}

/// Reads a returned failed outcome from its canonical `error_data` JSON bytes.
///
/// The nesting bound is the stored JSON nesting maximum of the core
/// (`perennial_core::core::codec::MAX_JSON_DEPTH`, 300 levels), checked by the
/// core's strict reader (`JsonText::parse`) before the decode, which turns
/// `serde_json`'s own recursion limit (128 levels) off. A text that breaks the
/// strict rule, or nests deeper, is refused with the cause.
pub(crate) fn returned_outcome_from_bytes(bytes: &[u8]) -> Result<ReturnedOutcome, String> {
    let text = std::str::from_utf8(bytes).map_err(|cause| format!("not UTF-8: {cause}"))?;
    let checked = perennial_core::values::JsonText::parse(text)
        .map_err(|cause| format!("not strict stored JSON: {cause}"))?;
    let value: serde_json::Value = checked
        .decode()
        .map_err(|cause| format!("not JSON: {cause}"))?;
    returned_outcome_from_value(&value)
}

/// The returned outcome value of a reason: a `FailedOutcomeWithCause` for a `FailedOutcomeReturned` reason, or a
/// `FailedOutcome` of its code and text for every other reason.
pub(crate) fn returned_outcome_of_reason<R: Reason>(reason: &R) -> ReturnedOutcome {
    if let Some(cause) = reason.returned_outcome() {
        ReturnedOutcome::FailedOutcomeWithCause(FailedOutcomeWithCause {
            detail: reason.detail().map(str::to_owned),
            cause: Box::new(cause),
        })
    } else {
        ReturnedOutcome::FailedOutcome(FailedOutcome {
            code: reason.code(),
            detail: reason.detail().map(str::to_owned),
        })
    }
}

/// The subject of an end reason that was read from the wire: no call read it yet, so it names the step read. A read of
/// the client puts its own name there ([`EndReasonWire::read_by`]).
pub(crate) fn wire_subject() -> ReasonSubject {
    ReasonSubject {
        call: CallName::Step,
        target: None,
    }
}

/// A set of end reasons that crosses the wire.
pub trait EndReasonWire: Sized {
    fn to_wire(&self) -> EndWire;
    /// Reads the end reason. Refuses a reason or a code that the set does not list.
    fn from_wire(wire: EndWire) -> Result<Self, String>;
    /// The end reason with the name of the call that read it in its subject.
    fn read_by(self, call: CallName) -> Self;
}

/// `value` in a narrower code set. A code that the set does not list is refused with its text.
pub(crate) fn narrow_code<A, B: TryFrom<A>>(value: A) -> Result<B, String>
where
    B::Error: std::fmt::Display,
{
    B::try_from(value).map_err(|refused| refused.to_string())
}

pub(crate) fn outside<A: std::fmt::Debug>(set: &str, found: &A) -> String {
    format!("the end reason {found:?} is outside the end reasons {set}")
}

/// The variants of an end reason set, written once for each set by `end_reason_wire!`.
macro_rules! end_arm_to_wire {
    (BuiltInFailure, $v:expr) => {
        $crate::error_codec::EndWire::BuiltInFailure {
            cause: $v.code.into(),
            detail: $v.detail.clone(),
            ended_at: $v.ended_at,
        }
    };
    (FailedOutcomeReturned, $v:expr) => {
        $crate::error_codec::EndWire::FailedOutcomeReturned {
            cause: $crate::reasons::ReturnedOutcome::clone(&$v.cause),
            detail: $v.detail.clone(),
            ended_at: $v.ended_at,
        }
    };
    (Cancelled, $v:expr) => {
        $crate::error_codec::EndWire::Cancelled {
            cause: $v.code.into(),
            ended_at: $v.ended_at,
        }
    };
    (DeadlinePassed, $v:expr) => {
        $crate::error_codec::EndWire::DeadlinePassed {
            cause: $v.code.into(),
            ended_at: $v.ended_at,
        }
    };
    (EndJoinNotMet, $v:expr) => {
        $crate::error_codec::EndWire::EndJoinNotMet {
            not_completed: $v.not_completed.clone(),
            total: $v.total,
            ended_at: $v.ended_at,
        }
    };
    (NodeSkipped, $v:expr) => {
        $crate::error_codec::EndWire::NodeSkipped {
            node: $v.node.clone(),
        }
    };
    (ChildStepKeptRunning, $v:expr) => {
        $crate::error_codec::EndWire::ChildStepKeptRunning {
            child: $v.child.clone(),
            parent_ended_at: $v.parent_ended_at,
        }
    };
}

macro_rules! end_arm_from_wire {
    ($set:ident, BuiltInFailure, $w:expr) => {
        match $w {
            $crate::error_codec::EndWire::BuiltInFailure {
                cause,
                detail,
                ended_at,
            } => Ok($crate::error_codec::narrow_code(cause).map(|code| {
                $set::BuiltInFailure(BuiltInFailure {
                    code,
                    ended_at,
                    subject: $crate::error_codec::wire_subject(),
                    detail,
                })
            })),
            other => Err(other),
        }
    };
    ($set:ident, FailedOutcomeReturned, $w:expr) => {
        match $w {
            $crate::error_codec::EndWire::FailedOutcomeReturned {
                cause,
                detail,
                ended_at,
            } => Ok(Ok($set::FailedOutcomeReturned(FailedOutcomeReturned {
                cause: Box::new(cause),
                ended_at,
                subject: $crate::error_codec::wire_subject(),
                detail,
            }))),
            other => Err(other),
        }
    };
    ($set:ident, Cancelled, $w:expr) => {
        match $w {
            $crate::error_codec::EndWire::Cancelled { cause, ended_at } => {
                Ok($crate::error_codec::narrow_code(cause).map(|code| {
                    $set::Cancelled(Cancelled {
                        code,
                        ended_at,
                        subject: $crate::error_codec::wire_subject(),
                        detail: String::new(),
                    })
                }))
            }
            other => Err(other),
        }
    };
    ($set:ident, DeadlinePassed, $w:expr) => {
        match $w {
            $crate::error_codec::EndWire::DeadlinePassed { cause, ended_at } => {
                Ok($crate::error_codec::narrow_code(cause).map(|code| {
                    $set::DeadlinePassed(DeadlinePassed {
                        code,
                        ended_at,
                        subject: $crate::error_codec::wire_subject(),
                        detail: String::new(),
                    })
                }))
            }
            other => Err(other),
        }
    };
    ($set:ident, EndJoinNotMet, $w:expr) => {
        match $w {
            $crate::error_codec::EndWire::EndJoinNotMet {
                not_completed,
                total,
                ended_at,
            } => Ok(Ok($set::EndJoinNotMet(EndJoinNotMet {
                not_completed,
                total,
                ended_at,
                subject: $crate::error_codec::wire_subject(),
                detail: String::new(),
            }))),
            other => Err(other),
        }
    };
    ($set:ident, NodeSkipped, $w:expr) => {
        match $w {
            $crate::error_codec::EndWire::NodeSkipped { node } => {
                Ok(Ok($set::NodeSkipped(NodeSkipped {
                    node,
                    subject: $crate::error_codec::wire_subject(),
                    detail: String::new(),
                })))
            }
            other => Err(other),
        }
    };
    ($set:ident, ChildStepKeptRunning, $w:expr) => {
        match $w {
            $crate::error_codec::EndWire::ChildStepKeptRunning {
                child,
                parent_ended_at,
            } => Ok(Ok($set::ChildStepKeptRunning(ChildStepKeptRunning {
                child,
                parent_ended_at,
                subject: $crate::error_codec::wire_subject(),
                detail: String::new(),
            }))),
            other => Err(other),
        }
    };
}

/// `EndReasonWire` for an end reason set: its variants are the reasons named. The set also reads and writes itself
/// as the JSON object of the core.
macro_rules! end_reason_wire {
    ($($set:ident { $($variant:ident),* $(,)? })*) => {$(
        impl $crate::error_codec::EndReasonWire for $set {
            fn to_wire(&self) -> $crate::error_codec::EndWire {
                match self { $($set::$variant(reason) => $crate::error_codec::end_arm_to_wire!($variant, reason),)* }
            }
            fn from_wire(mut wire: $crate::error_codec::EndWire) -> Result<$set, String> {
                $(wire = match $crate::error_codec::end_arm_from_wire!($set, $variant, wire) {
                    Ok(matched) => return matched,
                    Err(other) => other,
                };)*
                Err($crate::error_codec::outside(stringify!($set), &wire))
            }
            fn read_by(mut self, call: $crate::CallName) -> $set {
                match &mut self { $($set::$variant(reason) => reason.subject.call = call,)* }
                self
            }
        }
        impl serde::Serialize for $set {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                $crate::error_codec::serialize_end(self, serializer)
            }
        }
        impl<'de> serde::Deserialize<'de> for $set {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<$set, D::Error> {
                $crate::error_codec::deserialize_end(deserializer)
            }
        }
    )*};
}

pub(crate) use {end_arm_from_wire, end_arm_to_wire, end_reason_wire};

// ---------------------------------------------------------------------------------------------------------------------
// A step outcome on the wire (matches core args_merge::write_plain_outcome_json)
// ---------------------------------------------------------------------------------------------------------------------

fn micros(instant: &DateTime<Utc>) -> String {
    instant.to_rfc3339_opts(SecondsFormat::Micros, true)
}

/// The JSON object of an end reason, as the core writes it.
fn end_wire_json(wire: &EndWire) -> serde_json::Value {
    match wire {
        EndWire::NodeSkipped { node } => {
            serde_json::json!({ "kind": "skipped", "code": "NODE_SKIPPED", "node_id": node, "step_seq": 0 })
        }
        EndWire::BuiltInFailure {
            cause,
            detail,
            ended_at,
        } => serde_json::json!({
            "kind": "err",
            "code": ReasonCode::from(*cause).text(),
            "message": detail,
            "data": serde_json::Value::Null,
            "ended_at": micros(ended_at),
        }),
        EndWire::FailedOutcomeReturned {
            cause,
            detail,
            ended_at,
        } => serde_json::json!({
            "kind": "err",
            "code": "FAILED_OUTCOME_RETURNED",
            "message": detail,
            "data": returned_outcome_envelope(cause),
            "ended_at": micros(ended_at),
        }),
        EndWire::Cancelled { cause, ended_at } => serde_json::json!({
            "kind": "cancelled",
            "code": "STEP_CANCELLED",
            "cancel_cause": ReasonCode::from(*cause).text(),
            "ended_at": micros(ended_at),
        }),
        EndWire::DeadlinePassed { cause, ended_at } => serde_json::json!({
            "kind": "err",
            "code": ReasonCode::from(*cause).text(),
            "message": serde_json::Value::Null,
            "data": serde_json::Value::Null,
            "ended_at": micros(ended_at),
        }),
        EndWire::EndJoinNotMet {
            not_completed,
            total,
            ended_at,
        } => serde_json::json!({
            "kind": "err",
            "code": "END_JOIN_NOT_MET",
            "message": serde_json::Value::Null,
            "data": { "not_completed_node_ids": not_completed, "total_not_completed": total, "ended_at": micros(ended_at) },
            "ended_at": micros(ended_at),
        }),
        EndWire::ChildStepKeptRunning {
            child,
            parent_ended_at,
        } => serde_json::json!({
            "kind": "kept_running",
            "code": "CHILD_STEP_KEPT_RUNNING",
            "child": child.to_string(),
            "parent_ended_at": micros(parent_ended_at),
        }),
    }
}

/// Writes an end reason set as the JSON object of the core.
pub(crate) fn serialize_end<N: EndReasonWire, S: Serializer>(
    end: &N,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    end_wire_json(&end.to_wire()).serialize(serializer)
}

/// Reads an end reason set written by [`serialize_end`] or by the core.
pub(crate) fn deserialize_end<'de, N: EndReasonWire, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<N, D::Error> {
    let raw = RawStepOutcome::<serde::de::IgnoredAny>::deserialize(deserializer)?;
    let wire = end_wire_of_raw(raw)?;
    N::from_wire(wire).map_err(de::Error::custom)
}

/// The end reason of a raw outcome that is not `"ok"` and not a declared error.
fn end_wire_of_raw<T, Er: de::Error>(raw: RawStepOutcome<T>) -> Result<EndWire, Er> {
    match raw.kind.as_str() {
        "skipped" => Ok(EndWire::NodeSkipped {
            node: raw.node_id.ok_or_else(|| Er::missing_field("node_id"))?,
        }),
        "err" => {
            let code = raw
                .code
                .as_deref()
                .ok_or_else(|| Er::missing_field("code"))?;
            let data = raw
                .data
                .as_deref()
                .filter(|data| data.get().trim() != "null");
            end_wire_of_err(code, raw.message, data, raw.ended_at)
        }
        "cancelled" => {
            let text = need(raw.cancel_cause, "cancel_cause")?;
            let cause = cancel_cause_from_str(&text)
                .ok_or_else(|| Er::custom(format!("unknown step outcome cancel cause `{text}`")))?;
            Ok(EndWire::Cancelled {
                cause,
                ended_at: need(raw.ended_at, "ended_at")?,
            })
        }
        "kept_running" => {
            let text = need(raw.child, "child")?;
            let child = text.parse::<WorkflowRunId>().map_err(Er::custom)?;
            Ok(EndWire::ChildStepKeptRunning {
                child,
                parent_ended_at: need(raw.parent_ended_at, "parent_ended_at")?,
            })
        }
        other => Err(Er::custom(format!("unsupported end kind `{other}`"))),
    }
}

/// Writes a step outcome: `Ok(value)`, a declared error, or an end reason.
pub(crate) fn serialize_step_outcome<T, E, N, S>(
    outcome: &Result<T, StepError<E, N>>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    T: Serialize,
    E: Send + Sync + 'static,
    N: EndReasonWire,
    S: Serializer,
{
    match outcome {
        Ok(value) => {
            #[derive(Serialize)]
            struct OkWire<'a, V: Serialize> {
                kind: &'static str,
                value: &'a V,
            }
            OkWire { kind: "ok", value }.serialize(serializer)
        }
        Err(StepError::Failed(err)) => {
            let env = encode_any_error(err).map_err(serde::ser::Error::custom)?;
            DeclaredErrorWire::of(&env).serialize(serializer)
        }
        Err(StepError::NotCompleted(not_completed)) => {
            end_wire_json(&not_completed.reason.to_wire()).serialize(serializer)
        }
    }
}

#[derive(Serialize)]
struct DeclaredErrorWire<'a> {
    kind: &'static str,
    code: &'a str,
    message: Option<&'a str>,
    data: Option<&'a RawValue>,
}

impl<'a> DeclaredErrorWire<'a> {
    fn of(env: &'a EncodedErrorEnvelope) -> DeclaredErrorWire<'a> {
        DeclaredErrorWire {
            kind: "err",
            code: &env.code,
            message: env.message.as_deref(),
            data: env.data.as_deref(),
        }
    }
}

/// Writes a declared error as the failed half of an outcome (`kind: "err"` with the code of `E`).
pub(crate) fn serialize_failed_error<E: Send + Sync + 'static, S: Serializer>(
    err: &E,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let env = encode_any_error(err).map_err(serde::ser::Error::custom)?;
    DeclaredErrorWire::of(&env).serialize(serializer)
}

/// Writes a step error: the failed half of a step outcome (a declared error, or an end reason).
pub(crate) fn serialize_step_error<E, N, S>(
    error: &StepError<E, N>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    E: Send + Sync + 'static,
    N: EndReasonWire,
    S: Serializer,
{
    match error {
        StepError::Failed(err) => {
            let env = encode_any_error(err).map_err(serde::ser::Error::custom)?;
            DeclaredErrorWire::of(&env).serialize(serializer)
        }
        StepError::NotCompleted(not_completed) => {
            end_wire_json(&not_completed.reason.to_wire()).serialize(serializer)
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct RawStepOutcome<T> {
    kind: String,
    #[serde(default = "Option::default", deserialize_with = "present")]
    value: Option<T>,
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    data: Option<Box<RawValue>>,
    #[serde(default)]
    node_id: Option<String>,
    #[serde(default)]
    cancel_cause: Option<String>,
    #[serde(default)]
    ended_at: Option<DateTime<Utc>>,
    #[serde(default)]
    child: Option<String>,
    #[serde(default)]
    parent_ended_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
struct EndJoinNotMetJson {
    not_completed_node_ids: Vec<String>,
    total_not_completed: u32,
    #[serde(default)]
    ended_at: Option<DateTime<Utc>>,
}

fn need<A, Er: de::Error>(value: Option<A>, what: &str) -> Result<A, Er> {
    value.ok_or_else(|| Er::custom(format!("the step outcome has no {what}")))
}

/// Reads an `"err"` outcome that is not a declared error: an end reason by its code.
pub(crate) fn end_wire_of_err<Er: de::Error>(
    code: &str,
    message: Option<String>,
    data: Option<&RawValue>,
    ended_at: Option<DateTime<Utc>>,
) -> Result<EndWire, Er> {
    if let Some(cause) = cancel_cause_from_str(code) {
        return Ok(EndWire::Cancelled {
            cause,
            ended_at: need(ended_at, "ended_at")?,
        });
    }
    if let Some(cause) = deadline_cause_from_str(code) {
        return Ok(EndWire::DeadlinePassed {
            cause,
            ended_at: need(ended_at, "ended_at")?,
        });
    }
    if code == "END_JOIN_NOT_MET" {
        let data = need(data, "END_JOIN_NOT_MET detail")?;
        let parsed: EndJoinNotMetJson = serde_json::from_str(data.get()).map_err(Er::custom)?;
        let ended_at = need(ended_at.or(parsed.ended_at), "ended_at")?;
        return Ok(EndWire::EndJoinNotMet {
            not_completed: parsed.not_completed_node_ids,
            total: parsed.total_not_completed,
            ended_at,
        });
    }
    if code == "FAILED_OUTCOME_RETURNED" {
        let data = need(data, "FAILED_OUTCOME_RETURNED cause")?;
        let cause = returned_outcome_from_bytes(data.get().as_bytes()).map_err(Er::custom)?;
        return Ok(EndWire::FailedOutcomeReturned {
            cause,
            detail: need(message, "FAILED_OUTCOME_RETURNED message")?,
            ended_at: need(ended_at, "ended_at")?,
        });
    }
    if let Some(cause) = failure_cause_from_str(code) {
        return Ok(EndWire::BuiltInFailure {
            cause,
            detail: message,
            ended_at: need(ended_at, "ended_at")?,
        });
    }
    Err(Er::custom(format!(
        "unknown step outcome error code `{code}`"
    )))
}

/// Reads a step outcome written by [`serialize_step_outcome`] or by the core.
pub(crate) fn deserialize_step_outcome<'de, T, E, N, D>(
    deserializer: D,
) -> Result<Result<T, StepError<E, N>>, D::Error>
where
    T: Deserialize<'de>,
    E: Send + Sync + 'static,
    N: EndReasonWire,
    D: Deserializer<'de>,
{
    let raw = RawStepOutcome::<T>::deserialize(deserializer)?;
    let not_completed = |wire: EndWire| -> Result<Result<T, StepError<E, N>>, D::Error> {
        let reason = N::from_wire(wire).map_err(de::Error::custom)?;
        Ok(Err(StepError::NotCompleted(NotCompleted { reason })))
    };
    match raw.kind.as_str() {
        "ok" => Ok(Ok(raw
            .value
            .ok_or_else(|| de::Error::missing_field("value"))?)),
        "err" => {
            let code = raw
                .code
                .as_deref()
                .ok_or_else(|| de::Error::missing_field("code"))?;
            let data = raw
                .data
                .as_deref()
                .filter(|data| data.get().trim() != "null");
            if let Some(err) = decode_any_error_raw::<E>(code, data).map_err(de::Error::custom)? {
                return Ok(Err(StepError::Failed(err)));
            }
            not_completed(end_wire_of_raw(raw)?)
        }
        _ => not_completed(end_wire_of_raw(raw)?),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The placeholder of a node value in a graph node input
// ---------------------------------------------------------------------------------------------------------------------

/// What a stand-in of the graph build binds: the value of a node, or its outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PlaceholderOf {
    Value,
    Outcome,
}

/// The JSON that a stand-in writes under [`OUTCOME_PLACEHOLDER_KEY`]: which builder and which node it names.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct OutcomePlaceholderMarker {
    pub(crate) builder_id: u64,
    pub(crate) step_seq: i32,
    pub(crate) of: PlaceholderOf,
}

// ---------------------------------------------------------------------------------------------------------------------
// The input of an end hook on the wire (the core's `hooks::input_text`, version 2)
// ---------------------------------------------------------------------------------------------------------------------

const END_HOOK_INPUT_VERSION: u8 = 2;
const END_JOIN_NOT_MET_CODE: &str = "END_JOIN_NOT_MET";

/// Which end a hook input describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HookSubject {
    Run,
    Step,
}

#[derive(Debug, Deserialize)]
struct EndCauseWire {
    kind: String,
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct HookOutcomeWire {
    kind: String,
    #[serde(default, deserialize_with = "present")]
    value: Option<Box<RawValue>>,
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    data: Option<Box<RawValue>>,
}

/// The end state, end cause, outcome and end time of an end that gave no value and no declared error.
fn hook_fields_of_end(
    wire: &EndWire,
    subject: HookSubject,
) -> Result<
    (
        &'static str,
        serde_json::Value,
        serde_json::Value,
        DateTime<Utc>,
    ),
    String,
> {
    let none = serde_json::json!({ "kind": "NONE" });
    let stored_error = serde_json::json!({ "kind": "STORED_ERROR" });
    match wire {
        EndWire::FailedOutcomeReturned {
            cause,
            detail,
            ended_at,
        } => Ok((
            "FAILED",
            stored_error,
            serde_json::json!({
                "kind": "ERROR",
                "code": "FAILED_OUTCOME_RETURNED",
                "message": detail,
                "data": returned_outcome_envelope(cause),
            }),
            *ended_at,
        )),
        EndWire::BuiltInFailure {
            cause,
            detail,
            ended_at,
        } => {
            let text = ReasonCode::from(*cause).text();
            if crate::definitions::BuiltInCode::from_text(text).is_some() {
                Ok((
                    "FAILED",
                    stored_error,
                    serde_json::json!({ "kind": "ERROR", "code": text, "message": detail }),
                    *ended_at,
                ))
            } else {
                Ok((
                    "FAILED",
                    serde_json::json!({ "kind": "WORKFLOW_FAILURE", "code": text, "reason": detail }),
                    none,
                    *ended_at,
                ))
            }
        }
        EndWire::Cancelled { cause, ended_at } => Ok((
            "CANCELLED",
            serde_json::json!({ "kind": "CANCEL", "code": ReasonCode::from(*cause).text() }),
            none,
            *ended_at,
        )),
        EndWire::DeadlinePassed { cause, ended_at } => {
            let end_cause =
                serde_json::json!({ "kind": "DEADLINE", "code": ReasonCode::from(*cause).text() });
            let state = match subject {
                HookSubject::Run => "DEADLINE_PASSED",
                HookSubject::Step => "FAILED",
            };
            Ok((state, end_cause, none, *ended_at))
        }
        EndWire::EndJoinNotMet {
            not_completed,
            total,
            ended_at,
        } => Ok((
            "FAILED",
            stored_error,
            serde_json::json!({
                "kind": "ERROR",
                "code": END_JOIN_NOT_MET_CODE,
                "data": { "not_completed_node_ids": not_completed, "total_not_completed": total },
            }),
            *ended_at,
        )),
        EndWire::NodeSkipped { node } => {
            Err(format!("a skipped node (`{node}`) has no end hook input"))
        }
        EndWire::ChildStepKeptRunning { .. } => {
            Err("a kept child step is written as KEPT_RUNNING, not as a failure".to_owned())
        }
    }
}

fn raw_json_of<T: Serialize>(value: &T) -> Result<Box<RawValue>, String> {
    let text = record_text_of(value)?;
    RawValue::from_string(text.get().to_owned()).map_err(|cause| cause.to_string())
}

#[derive(Serialize)]
struct ValueOutcome<'a, T: Serialize> {
    kind: &'static str,
    value: &'a T,
}

#[derive(Serialize)]
struct DeclaredErrorOutcome<'a> {
    kind: &'static str,
    code: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<&'a RawValue>,
}

/// The outcome object of a declared error.
fn declared_error_outcome<E: Send + Sync + 'static>(err: &E) -> Result<Box<RawValue>, String> {
    let env = encode_any_error(err)?;
    raw_json_of(&DeclaredErrorOutcome {
        kind: "ERROR",
        code: &env.code,
        message: env.message.as_deref(),
        data: env.data.as_deref(),
    })
}

/// The end state, end cause, outcome and end time of an end that is a value, a declared error or an end reason.
fn hook_fields_of_outcome<T: Serialize, E: Send + Sync + 'static, N: EndReasonWire>(
    end: &Result<T, StepError<E, N>>,
    subject: HookSubject,
) -> Result<
    (
        &'static str,
        serde_json::Value,
        Box<RawValue>,
        DateTime<Utc>,
    ),
    String,
> {
    match end {
        Ok(value) => {
            let state = match subject {
                HookSubject::Run => "COMPLETED",
                HookSubject::Step => "SUCCEEDED",
            };
            let outcome = raw_json_of(&ValueOutcome {
                kind: "VALUE",
                value,
            })?;
            Ok((
                state,
                serde_json::json!({ "kind": "NONE" }),
                outcome,
                Utc::now(),
            ))
        }
        Err(StepError::Failed(err)) => Ok((
            "FAILED",
            serde_json::json!({ "kind": "STORED_ERROR" }),
            declared_error_outcome(err)?,
            Utc::now(),
        )),
        Err(StepError::NotCompleted(not_completed)) => {
            let (state, cause, outcome, ended_at) =
                hook_fields_of_end(&not_completed.reason.to_wire(), subject)?;
            Ok((state, cause, raw_json_of(&outcome)?, ended_at))
        }
    }
}

#[derive(Serialize)]
struct RunEndHookOut<'a, In: Serialize> {
    end_hook_input: u8,
    subject: &'static str,
    run_id: String,
    workflow_name: &'a str,
    workflow_version: u16,
    input: &'a In,
    end_kind: &'static str,
    end_cause: serde_json::Value,
    outcome: &'a RawValue,
    ended_at: String,
    end_request: serde_json::Value,
}

/// Writes the end hook input of a workflow run end.
pub(crate) fn serialize_run_end_hook<In, T, E, N, S>(
    run: (&WorkflowRunId, &str, u16),
    input: &In,
    end: &Result<T, StepError<E, N>>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    In: Serialize,
    T: Serialize,
    E: Send + Sync + 'static,
    N: EndReasonWire,
    S: Serializer,
{
    let (end_kind, end_cause, outcome, ended_at) =
        hook_fields_of_outcome(end, HookSubject::Run).map_err(serde::ser::Error::custom)?;
    RunEndHookOut {
        end_hook_input: END_HOOK_INPUT_VERSION,
        subject: "RUN_END",
        run_id: run.0.to_core().uuid().to_string(),
        workflow_name: run.1,
        workflow_version: run.2,
        input,
        end_kind,
        end_cause,
        outcome: outcome.as_ref(),
        ended_at: micros(&ended_at),
        end_request: serde_json::json!({ "kind": "NOT_REQUESTED" }),
    }
    .serialize(serializer)
}

#[derive(Debug, Deserialize)]
struct RunEndHookWire {
    end_hook_input: u8,
    subject: String,
    run_id: String,
    workflow_name: String,
    workflow_version: u16,
    input: Box<RawValue>,
    end_kind: String,
    end_cause: EndCauseWire,
    outcome: HookOutcomeWire,
    ended_at: DateTime<Utc>,
}

/// The parts of a run end hook input that was read from the wire.
pub(crate) struct RunEndHookParts<In, T, E, N> {
    pub(crate) run_id: WorkflowRunId,
    pub(crate) workflow_name: String,
    pub(crate) workflow_version: u16,
    pub(crate) input: In,
    pub(crate) end: Result<T, StepError<E, N>>,
}

/// The facts of a run end hook input without its input, which is still a text.
struct RunEndFacts<T, E, N> {
    run_id: WorkflowRunId,
    workflow_name: String,
    workflow_version: u16,
    end: Result<T, StepError<E, N>>,
    input: Box<RawValue>,
}

/// Reads the facts of `raw`, on the heap: the read of the input that follows can hold a hook input again, and each level
/// keeps its facts while the next one reads.
#[inline(never)]
fn read_run_end_facts<T, E, N, Er>(raw: &RawValue) -> Result<Box<RunEndFacts<T, E, N>>, Er>
where
    T: DeserializeOwned,
    E: Send + Sync + 'static,
    N: EndReasonWire,
    Er: de::Error,
{
    let header: RunEndHookWire = serde_json::from_str(raw.get()).map_err(Er::custom)?;
    check_hook_envelope::<Er>(header.end_hook_input, &header.subject, "RUN_END")?;
    let run_id = parse_hook_run_id::<Er>(&header.run_id)?;
    let end = decode_hook_end::<T, E, N, Er>(
        header.end_kind.as_str(),
        HookSubject::Run,
        header.end_cause,
        header.outcome,
        header.ended_at,
    )?;
    Ok(Box::new(RunEndFacts {
        run_id,
        workflow_name: header.workflow_name,
        workflow_version: header.workflow_version,
        end,
        input: header.input,
    }))
}

/// Reads the end hook input of a workflow run end.
pub(crate) fn deserialize_run_end_hook<'de, In, T, E, N, D>(
    deserializer: D,
) -> Result<RunEndHookParts<In, T, E, N>, D::Error>
where
    In: DeserializeOwned,
    T: DeserializeOwned,
    E: Send + Sync + 'static,
    N: EndReasonWire,
    D: Deserializer<'de>,
{
    let raw = Box::<RawValue>::deserialize(deserializer)?;
    let facts = read_run_end_facts::<T, E, N, D::Error>(&raw)?;
    let input =
        boxed_value_of_json::<In>(facts.input.get().as_bytes()).map_err(de::Error::custom)?;
    let RunEndFacts {
        run_id,
        workflow_name,
        workflow_version,
        end,
        input: _text,
    } = *facts;
    Ok(RunEndHookParts {
        run_id,
        workflow_name,
        workflow_version,
        input: *input,
        end,
    })
}

fn check_hook_envelope<Er: de::Error>(
    version: u8,
    subject: &str,
    expected: &str,
) -> Result<(), Er> {
    if version != END_HOOK_INPUT_VERSION {
        return Err(Er::custom(format!(
            "unsupported end_hook_input version {version}"
        )));
    }
    if subject != expected {
        return Err(Er::custom(format!(
            "expected {expected} hook subject, got `{subject}`"
        )));
    }
    Ok(())
}

fn parse_hook_run_id<Er: de::Error>(text: &str) -> Result<WorkflowRunId, Er> {
    uuid::Uuid::parse_str(text)
        .map(|uuid| WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(uuid)))
        .map_err(|cause| Er::custom(format!("invalid run_id: {cause}")))
}

/// The end of a hook input as the value, the declared error or the end reason it holds.
fn decode_hook_end<
    T: DeserializeOwned,
    E: Send + Sync + 'static,
    N: EndReasonWire,
    Er: de::Error,
>(
    state: &str,
    subject: HookSubject,
    end_cause: EndCauseWire,
    outcome: HookOutcomeWire,
    ended_at: DateTime<Utc>,
) -> Result<Result<T, StepError<E, N>>, Er> {
    let value_state = match subject {
        HookSubject::Run => "COMPLETED",
        HookSubject::Step => "SUCCEEDED",
    };
    let not_completed = |wire: EndWire| -> Result<Result<T, StepError<E, N>>, Er> {
        let reason = N::from_wire(wire).map_err(Er::custom)?;
        Ok(Err(StepError::NotCompleted(NotCompleted { reason })))
    };
    if state == value_state {
        if outcome.kind != "VALUE" {
            return Err(Er::custom(format!(
                "{state} end hook had outcome `{}`",
                outcome.kind
            )));
        }
        let value = outcome
            .value
            .ok_or_else(|| Er::custom(format!("{state} end hook has no value")))?;
        return value_of_json::<T>(value.get().as_bytes())
            .map(Ok)
            .map_err(Er::custom);
    }
    match (state, end_cause.kind.as_str()) {
        ("CANCELLED", _) => {
            let text = need(end_cause.code, "cancel code")?;
            let cause = cancel_cause_from_str(&text)
                .ok_or_else(|| Er::custom(format!("unknown cancel cause `{text}`")))?;
            not_completed(EndWire::Cancelled { cause, ended_at })
        }
        ("DEADLINE_PASSED", _) | ("FAILED", "DEADLINE") => {
            let text = need(end_cause.code, "deadline code")?;
            let cause = deadline_cause_from_str(&text)
                .ok_or_else(|| Er::custom(format!("unknown deadline cause `{text}`")))?;
            not_completed(EndWire::DeadlinePassed { cause, ended_at })
        }
        ("FAILED", "WORKFLOW_FAILURE") => {
            let text = need(end_cause.code, "workflow failure code")?;
            let cause = failure_cause_from_str(&text)
                .ok_or_else(|| Er::custom(format!("unknown workflow failure cause `{text}`")))?;
            not_completed(EndWire::BuiltInFailure {
                cause,
                detail: end_cause.reason,
                ended_at,
            })
        }
        ("FAILED", _) => {
            let code = need(outcome.code.clone(), "error code")?;
            let raw_data = outcome.data;
            let data = raw_data
                .as_deref()
                .filter(|data| data.get().trim() != "null");
            if let Some(err) = decode_any_error_raw::<E>(&code, data).map_err(Er::custom)? {
                return Ok(Err(StepError::Failed(err)));
            }
            not_completed(end_wire_of_err(
                &code,
                outcome.message,
                data,
                Some(ended_at),
            )?)
        }
        (other, _) => Err(Er::custom(format!("unknown end hook state `{other}`"))),
    }
}

#[derive(Serialize)]
struct StepEndHookOut<'a, In: Serialize> {
    end_hook_input: u8,
    subject: &'static str,
    run_id: String,
    step_seq: u32,
    step_state: &'static str,
    end_cause: serde_json::Value,
    work: serde_json::Value,
    input: &'a In,
    outcome: &'a RawValue,
    ended_at: String,
}

/// Writes the end hook input of a workflow step end.
pub(crate) fn serialize_step_end_hook<In, T, E, N, S>(
    run: &WorkflowRunId,
    step: u32,
    input: &In,
    end: &crate::context::StepEnd<T, E, N>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    In: Serialize,
    T: Serialize,
    E: Send + Sync + 'static,
    N: EndReasonWire,
    S: Serializer,
{
    let nil = uuid::Uuid::nil().to_string();
    let task_work = serde_json::json!({ "kind": "TASK_RUN", "id": nil, "superseded_attempts": 0 });
    let (state, end_cause, work, outcome, ended_at) = match end {
        crate::context::StepEnd::ChildKeptRunning {
            child,
            parent_ended_at,
        } => (
            "KEPT_RUNNING",
            serde_json::json!({ "kind": "CHILD_KEPT_RUNNING" }),
            serde_json::json!({ "kind": "CHILD_RUN", "id": child.to_core().uuid().to_string() }),
            raw_json_of(&serde_json::json!({ "kind": "NONE" }))
                .map_err(serde::ser::Error::custom)?,
            *parent_ended_at,
        ),
        crate::context::StepEnd::Ended(outcome) => {
            let (state, end_cause, outcome, ended_at) =
                hook_fields_of_outcome(outcome, HookSubject::Step)
                    .map_err(serde::ser::Error::custom)?;
            (state, end_cause, task_work, outcome, ended_at)
        }
    };
    StepEndHookOut {
        end_hook_input: END_HOOK_INPUT_VERSION,
        subject: "STEP_END",
        run_id: run.to_core().uuid().to_string(),
        step_seq: step,
        step_state: state,
        end_cause,
        work,
        input,
        outcome: outcome.as_ref(),
        ended_at: micros(&ended_at),
    }
    .serialize(serializer)
}

/// The work of an ended step.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind")]
enum StepWorkWire {
    #[serde(rename = "TASK_RUN")]
    Task {},
    #[serde(rename = "CHILD_RUN")]
    Child { id: String },
    /// The start of the step was refused, so it has no run.
    #[serde(rename = "NO_RUN")]
    Nothing {},
}

#[derive(Debug, Deserialize)]
struct StepEndHookWire {
    end_hook_input: u8,
    subject: String,
    run_id: String,
    step_seq: i32,
    step_state: String,
    end_cause: EndCauseWire,
    work: StepWorkWire,
    input: Box<RawValue>,
    outcome: HookOutcomeWire,
    ended_at: DateTime<Utc>,
}

/// Reads the end hook input of a workflow step end: the run, the step, the input and the end.
pub(crate) fn deserialize_step_end_hook<'de, In, T, E, N, D>(
    deserializer: D,
) -> Result<(WorkflowRunId, u32, In, crate::context::StepEnd<T, E, N>), D::Error>
where
    In: DeserializeOwned,
    T: DeserializeOwned,
    E: Send + Sync + 'static,
    N: EndReasonWire,
    D: Deserializer<'de>,
{
    let raw = Box::<RawValue>::deserialize(deserializer)?;
    let header: StepEndHookWire = serde_json::from_str(raw.get()).map_err(de::Error::custom)?;
    check_hook_envelope::<D::Error>(header.end_hook_input, &header.subject, "STEP_END")?;
    let run = parse_hook_run_id::<D::Error>(&header.run_id)?;
    let step = u32::try_from(header.step_seq)
        .map_err(|_| de::Error::custom(format!("invalid step_seq {}", header.step_seq)))?;
    let end = if header.step_state == "KEPT_RUNNING" {
        let StepWorkWire::Child { id } = &header.work else {
            return Err(de::Error::custom(format!(
                "a kept step has the work {:?}, which is no child run",
                header.work
            )));
        };
        let child = parse_hook_run_id::<D::Error>(id)?;
        crate::context::StepEnd::ChildKeptRunning {
            child,
            parent_ended_at: header.ended_at,
        }
    } else {
        crate::context::StepEnd::Ended(decode_hook_end::<T, E, N, D::Error>(
            header.step_state.as_str(),
            HookSubject::Step,
            header.end_cause,
            header.outcome,
            header.ended_at,
        )?)
    };
    let input =
        boxed_value_of_json::<In>(header.input.get().as_bytes()).map_err(de::Error::custom)?;
    Ok((run, step, *input, end))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(tag = "code", content = "data")]
    enum Declined {
        #[serde(rename = "CARD_DECLINED")]
        CardDeclined { reason: String },
    }

    impl PerennialError for Declined {
        const CODES: &'static [&'static str] = &["CARD_DECLINED"];
        fn code(&self) -> &'static str {
            "CARD_DECLINED"
        }
    }

    type Outcome = Result<u32, StepError<Declined, StepEndReason>>;

    struct Wrap(Outcome);

    impl Serialize for Wrap {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serialize_step_outcome(&self.0, serializer)
        }
    }

    fn read(text: &str) -> Result<Outcome, serde_json::Error> {
        let mut deserializer = serde_json::Deserializer::from_str(text);
        deserialize_step_outcome::<u32, Declined, StepEndReason, _>(&mut deserializer)
    }

    fn at() -> DateTime<Utc> {
        "2026-12-16T10:00:00.000001Z"
            .parse()
            .expect("a valid instant")
    }

    fn failure(cause: StepEndFailure) -> StepEndReason {
        StepEndReason::BuiltInFailure(BuiltInFailure {
            code: cause,
            ended_at: at(),
            subject: wire_subject(),
            detail: Some("boom".into()),
        })
    }

    #[test]
    fn a_completed_value_round_trips() {
        register_error::<Declined>();
        let text = serde_json::to_string(&Wrap(Ok(5))).expect("writes");
        assert_eq!(text, r#"{"kind":"ok","value":5}"#);
        assert_eq!(read(&text).expect("reads").expect("completed"), 5);
    }

    #[test]
    fn a_declared_error_round_trips_by_its_code() {
        register_error::<Declined>();
        let error = Declined::CardDeclined {
            reason: "no funds".into(),
        };
        let text =
            serde_json::to_string(&Wrap(Err(StepError::Failed(error.clone())))).expect("writes");
        match read(&text).expect("reads") {
            Err(StepError::Failed(found)) => assert_eq!(found, error),
            other => panic!("another outcome: {other:?}"),
        }
    }

    #[test]
    fn a_system_failure_round_trips_with_its_cause_detail_and_time() {
        register_error::<Declined>();
        let end = failure(StepEndFailure::ALL[0]);
        let text = serde_json::to_string(&Wrap(Err(StepError::NotCompleted(NotCompleted {
            reason: end,
        }))))
        .expect("writes");
        match read(&text).expect("reads") {
            Err(StepError::NotCompleted(NotCompleted {
                reason: StepEndReason::BuiltInFailure(found),
            })) => {
                assert_eq!(found.code, StepEndFailure::ALL[0]);
                assert_eq!(found.detail.as_deref(), Some("boom"));
                assert_eq!(found.ended_at, at());
            }
            other => panic!("another outcome: {other:?}"),
        }
    }

    /// The core ends a run with a code of the task families (a code from the worker's resolution of the task
    /// or from the body) as well as with the task end codes: every end set of a task run reads them.
    #[test]
    fn an_end_with_a_code_of_a_task_family_reads_in_each_task_end_set() {
        for cause in [
            FailureCause::WorkerResolutionError,
            FailureCause::TaskCancelled,
            FailureCause::ValueTooLargeToRecord,
        ] {
            let wire = || EndWire::BuiltInFailure {
                cause,
                detail: Some("boom".into()),
                ended_at: at(),
            };
            assert!(
                matches!(
                    TaskRunEndReason::from_wire(wire()),
                    Ok(TaskRunEndReason::BuiltInFailure(_))
                ),
                "task run end: {cause:?}"
            );
            assert!(
                matches!(
                    StepEndReason::from_wire(wire()),
                    Ok(StepEndReason::BuiltInFailure(_))
                ),
                "step end: {cause:?}"
            );
            assert!(
                matches!(
                    NodeEndReason::from_wire(wire()),
                    Ok(NodeEndReason::BuiltInFailure(_))
                ),
                "node end: {cause:?}"
            );
        }
    }

    #[test]
    fn a_cancelled_end_and_a_passed_deadline_keep_their_own_cause() {
        register_error::<Declined>();
        let cancelled = StepEndReason::Cancelled(Cancelled {
            code: StepEndCancel::ALL[0],
            ended_at: at(),
            subject: wire_subject(),
            detail: String::new(),
        });
        let text = serde_json::to_string(&Wrap(Err(StepError::NotCompleted(NotCompleted {
            reason: cancelled,
        }))))
        .expect("writes");
        assert!(text.contains(r#""kind":"cancelled""#));
        assert!(matches!(
            read(&text).expect("reads"),
            Err(StepError::NotCompleted(NotCompleted {
                reason: StepEndReason::Cancelled(_)
            }))
        ));
        let passed = format!(
            r#"{{"kind":"err","code":"{}","ended_at":"2026-12-16T10:00:00.000001Z"}}"#,
            StepEndDeadline::ALL[0]
        );
        match read(&passed).expect("reads") {
            Err(StepError::NotCompleted(NotCompleted {
                reason: StepEndReason::DeadlinePassed(found),
            })) => {
                assert_eq!(found.code, StepEndDeadline::ALL[0]);
            }
            other => panic!("another outcome: {other:?}"),
        }
    }

    #[test]
    fn an_end_reason_that_the_set_does_not_list_is_refused() {
        register_error::<Declined>();
        let skipped = r#"{"kind":"skipped","code":"NODE_SKIPPED","node_id":"a","step_seq":0}"#;
        let refused = read(skipped).expect_err("StepEndReason has no NodeSkipped");
        assert!(
            refused
                .to_string()
                .contains("outside the end reasons StepEndReason"),
            "{refused}"
        );
    }

    #[test]
    fn an_unknown_code_and_an_unknown_kind_are_refused() {
        register_error::<Declined>();
        assert!(
            read(r#"{"kind":"err","code":"NOT_A_CODE","ended_at":"2026-12-16T10:00:00Z"}"#)
                .is_err()
        );
        assert!(read(r#"{"kind":"sideways"}"#).is_err());
    }

    #[test]
    fn an_end_without_its_time_is_refused() {
        register_error::<Declined>();
        assert!(read(r#"{"kind":"err","code":"FAILED_BY_RUN"}"#).is_err());
    }

    #[test]
    fn a_type_that_no_definition_registered_cannot_be_written() {
        struct Unregistered;
        assert!(encode_any_error(&Unregistered).is_err());
    }

    #[test]
    fn the_code_texts_of_the_catalogs_read_back_to_their_values() {
        assert_eq!(
            failure_cause_from_str("FAILED_BY_RUN"),
            Some(FailureCause::FailedByRun)
        );
        assert_eq!(
            failure_cause_from_str("TASK_TIMEOUT"),
            Some(FailureCause::TaskTimeout)
        );
        assert_eq!(
            failure_cause_from_str("END_JOIN_NOT_MET"),
            Some(FailureCause::EndJoinNotMet)
        );
        assert_eq!(
            cancel_cause_from_str("CANCELLED_BY_RUN"),
            Some(CancelCause::CancelledByRun)
        );
        assert_eq!(
            deadline_cause_from_str("WORKFLOW_RUN_DEADLINE_PASSED"),
            Some(DeadlineCause::WorkflowRunDeadlinePassed)
        );
    }

    // ---- the input of an end hook

    use crate::context::{GraphRunEndHookInput, RunEndHookInput, StepEnd, StepEndHookInput};
    use crate::runs::{DurableRunRef, GraphRunRef, RunEndKind, StepEndKind};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct OrderInput {
        order: u32,
    }

    type RunHook = RunEndHookInput<OrderInput, u32, Declined>;
    type StepHook = StepEndHookInput<OrderInput, u32, Declined, StepEndReason>;

    fn run_id() -> WorkflowRunId {
        WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(
            uuid::Uuid::from_u128(0xA11CE),
        ))
    }

    fn run_hook(end: Result<u32, StepError<Declined, DurableRunEndReason>>) -> RunHook {
        RunEndHookInput {
            run: DurableRunRef::of_parts(run_id(), "order".to_owned(), 3),
            input: OrderInput { order: 9 },
            end,
        }
    }

    fn run_round_trip(hook: &RunHook) -> RunHook {
        register_error::<Declined>();
        let text = serde_json::to_string(hook).expect("a run end hook input writes");
        serde_json::from_str::<RunHook>(&text).expect("a run end hook input reads")
    }

    fn not_completed<N>(reason: N) -> Result<u32, StepError<Declined, N>> {
        Err(StepError::NotCompleted(NotCompleted { reason }))
    }

    #[test]
    fn a_run_end_hook_input_has_the_core_shape_and_keeps_its_run_and_input() {
        register_error::<Declined>();
        let written: serde_json::Value = serde_json::to_value(run_hook(Ok(12))).expect("writes");
        assert_eq!(written["end_hook_input"], 2);
        assert_eq!(written["subject"], "RUN_END");
        assert_eq!(written["end_kind"], "COMPLETED");
        assert_eq!(written["outcome"]["kind"], "VALUE");
        assert_eq!(written["workflow_name"], "order");
        assert_eq!(written["workflow_version"], 3);
        assert_eq!(written["input"]["order"], 9);
        let back = run_round_trip(&run_hook(Ok(12)));
        assert_eq!(back.end.expect("completed"), 12);
        assert_eq!(
            (back.run.workflow_name(), back.run.workflow_version()),
            (crate::RefFact::Known("order"), crate::RefFact::Known(3))
        );
        assert_eq!(back.run.id().to_string(), run_id().to_string());
        assert_eq!(back.input, OrderInput { order: 9 });
    }

    /// The check of a graph writes its check input and gives the builder what it reads back.
    #[test]
    fn a_sample_of_an_end_hook_input_for_a_check_writes_and_reads_back() {
        register_error::<Declined>();
        let order = || OrderInput { order: 7 };
        let run = RunHook::for_check(order(), Ok(12));
        let read = run_round_trip(&run);
        assert_eq!(
            (&read.input, read.end_kind()),
            (&order(), RunEndKind::Completed)
        );
        assert_eq!(read, run);
        let failed = RunHook::for_check(
            order(),
            Err(StepError::Failed(Declined::CardDeclined {
                reason: "no funds".to_owned(),
            })),
        );
        assert_eq!(run_round_trip(&failed).end_kind(), RunEndKind::Failed);

        let graph = GraphRunEndHookInput::<OrderInput, u32>::for_check(order(), Ok(12));
        let text = serde_json::to_string(&graph).expect("writes");
        let read: GraphRunEndHookInput<OrderInput, u32> =
            serde_json::from_str(&text).expect("reads");
        assert_eq!(read, graph);

        let step = StepHook::for_check(order(), StepEnd::Ended(Ok(12)));
        let text = serde_json::to_string(&step).expect("writes");
        let read: StepHook = serde_json::from_str(&text).expect("reads");
        assert_eq!((read.step, read.end_kind()), (1, StepEndKind::Completed));
        assert_eq!(read, step);
    }

    #[test]
    fn an_end_hook_of_a_run_and_of_a_step_with_no_value_reads_as_completed() {
        register_error::<Declined>();
        type NoValueRunHook = RunEndHookInput<OrderInput, (), Declined>;
        type NoValueStepHook = StepEndHookInput<OrderInput, Option<u32>, Declined, StepEndReason>;
        let run = NoValueRunHook {
            run: DurableRunRef::of_parts(run_id(), "order".to_owned(), 3),
            input: OrderInput { order: 9 },
            end: Ok(()),
        };
        let written = serde_json::to_string(&run).expect("writes");
        assert!(written.contains(r#""value":null"#), "{written}");
        let read = serde_json::from_str::<NoValueRunHook>(&written).expect("reads");
        assert!(matches!(read.end, Ok(())), "{:?}", read.end);
        let step = NoValueStepHook {
            run_id: run_id(),
            step: 4,
            input: OrderInput { order: 2 },
            end: StepEnd::Ended(Ok(None)),
        };
        let written = serde_json::to_string(&step).expect("writes");
        let read = serde_json::from_str::<NoValueStepHook>(&written).expect("reads");
        assert!(
            matches!(read.end, StepEnd::Ended(Ok(None))),
            "{:?}",
            read.end
        );
    }

    #[test]
    fn a_step_outcome_with_the_value_null_reads_as_completed() {
        register_error::<Declined>();
        type NoValue = Result<(), StepError<Declined, StepEndReason>>;
        let mut deserializer = serde_json::Deserializer::from_str(r#"{"kind":"ok","value":null}"#);
        let read: NoValue =
            deserialize_step_outcome::<(), Declined, StepEndReason, _>(&mut deserializer)
                .expect("reads");
        assert!(matches!(read, Ok(())), "{read:?}");
        let absent = read_outcome_error(r#"{"kind":"ok"}"#);
        assert!(absent.contains("value"), "{absent}");
    }

    fn read_outcome_error(text: &str) -> String {
        match read(text) {
            Ok(outcome) => panic!("the outcome was read: {outcome:?}"),
            Err(refused) => refused.to_string(),
        }
    }

    #[test]
    fn a_declared_error_of_a_run_end_hook_round_trips_by_its_code() {
        let error = Declined::CardDeclined {
            reason: "no funds".into(),
        };
        let back = run_round_trip(&run_hook(Err(StepError::Failed(error.clone()))));
        match back.end {
            Err(StepError::Failed(found)) => assert_eq!(found, error),
            other => panic!("another end: {other:?}"),
        }
    }

    #[test]
    fn every_system_failure_code_of_a_run_end_round_trips() {
        for code in WorkflowRunEndFailure::ALL.iter() {
            let reason = DurableRunEndReason::BuiltInFailure(BuiltInFailure {
                code: *code,
                ended_at: at(),
                subject: wire_subject(),
                detail: Some("boom".into()),
            });
            match run_round_trip(&run_hook(not_completed(reason))).end {
                Err(StepError::NotCompleted(NotCompleted {
                    reason: DurableRunEndReason::BuiltInFailure(found),
                })) => {
                    assert_eq!(ReasonCode::from(found.code), ReasonCode::from(*code));
                    assert_eq!(
                        (found.detail.as_deref(), found.ended_at),
                        (Some("boom"), at())
                    );
                }
                other => panic!("{code:?} came back as {other:?}"),
            }
        }
    }

    #[test]
    fn every_cancel_and_deadline_code_of_a_run_end_round_trips() {
        for code in WorkflowRunEndCancel::ALL {
            let reason = DurableRunEndReason::Cancelled(Cancelled {
                code: *code,
                ended_at: at(),
                subject: wire_subject(),
                detail: String::new(),
            });
            match run_round_trip(&run_hook(not_completed(reason))).end {
                Err(StepError::NotCompleted(NotCompleted {
                    reason: DurableRunEndReason::Cancelled(found),
                })) => {
                    assert_eq!(ReasonCode::from(found.code), ReasonCode::from(*code));
                }
                other => panic!("{code:?} came back as {other:?}"),
            }
        }
        for code in WorkflowRunEndDeadline::ALL {
            let reason = DurableRunEndReason::DeadlinePassed(DeadlinePassed {
                code: *code,
                ended_at: at(),
                subject: wire_subject(),
                detail: String::new(),
            });
            let written =
                serde_json::to_value(run_hook(not_completed(reason.clone()))).expect("writes");
            assert_eq!(written["end_kind"], "DEADLINE_PASSED");
            match run_round_trip(&run_hook(not_completed(reason))).end {
                Err(StepError::NotCompleted(NotCompleted {
                    reason: DurableRunEndReason::DeadlinePassed(found),
                })) => {
                    assert_eq!(ReasonCode::from(found.code), ReasonCode::from(*code));
                }
                other => panic!("{code:?} came back as {other:?}"),
            }
        }
    }

    #[test]
    fn a_graph_run_end_with_an_unmet_end_join_round_trips_its_nodes() {
        register_error::<NoError>();
        let reason = GraphRunEndReason::EndJoinNotMet(EndJoinNotMet {
            not_completed: vec!["parse".to_owned(), "load".to_owned()],
            total: 2,
            ended_at: at(),
            subject: wire_subject(),
            detail: String::new(),
        });
        let hook: GraphRunEndHookInput<OrderInput, u32> = GraphRunEndHookInput {
            run: GraphRunRef::of_parts(run_id(), "nightly".to_owned(), 1),
            input: OrderInput { order: 1 },
            end: Err(StepError::NotCompleted(NotCompleted { reason })),
        };
        let written = serde_json::to_value(&hook).expect("writes");
        assert_eq!(written["end_kind"], "FAILED");
        assert_eq!(written["outcome"]["code"], "END_JOIN_NOT_MET");
        let back: GraphRunEndHookInput<OrderInput, u32> =
            serde_json::from_value(written).expect("reads");
        match back.end {
            Err(StepError::NotCompleted(NotCompleted {
                reason: GraphRunEndReason::EndJoinNotMet(found),
            })) => {
                assert_eq!(
                    (found.not_completed, found.total),
                    (vec!["parse".to_owned(), "load".to_owned()], 2)
                );
            }
            other => panic!("another end: {other:?}"),
        }
    }

    #[test]
    fn a_run_end_hook_input_of_another_version_or_subject_is_refused() {
        register_error::<Declined>();
        let mut written = serde_json::to_value(run_hook(Ok(1))).expect("writes");
        written["end_hook_input"] = serde_json::json!(3);
        let refused = serde_json::from_value::<RunHook>(written.clone()).expect_err("version 3");
        assert!(
            refused
                .to_string()
                .contains("unsupported end_hook_input version 3")
        );
        written["end_hook_input"] = serde_json::json!(2);
        written["subject"] = serde_json::json!("STEP_END");
        let refused =
            serde_json::from_value::<RunHook>(written.clone()).expect_err("another subject");
        assert!(refused.to_string().contains("expected RUN_END"));
        written["subject"] = serde_json::json!("RUN_END");
        written["end_kind"] = serde_json::json!("SIDEWAYS");
        let refused = serde_json::from_value::<RunHook>(written).expect_err("another state");
        assert!(refused.to_string().contains("SIDEWAYS"));
    }

    fn step_hook(end: StepEnd<u32, Declined, StepEndReason>) -> StepHook {
        StepEndHookInput {
            run_id: run_id(),
            step: 4,
            input: OrderInput { order: 2 },
            end,
        }
    }

    fn step_round_trip(hook: &StepHook) -> StepHook {
        register_error::<Declined>();
        let text = serde_json::to_string(hook).expect("a step end hook input writes");
        serde_json::from_str::<StepHook>(&text).expect("a step end hook input reads")
    }

    #[test]
    fn a_step_end_hook_input_has_the_core_shape_and_keeps_its_step() {
        register_error::<Declined>();
        let written = serde_json::to_value(step_hook(StepEnd::Ended(Ok(8)))).expect("writes");
        assert_eq!(written["subject"], "STEP_END");
        assert_eq!(written["step_state"], "SUCCEEDED");
        assert_eq!(written["step_seq"], 4);
        let back = step_round_trip(&step_hook(StepEnd::Ended(Ok(8))));
        assert_eq!((back.step, back.input), (4, OrderInput { order: 2 }));
        assert!(matches!(back.end, StepEnd::Ended(Ok(8))));
        assert_eq!(back.run_id.to_string(), run_id().to_string());
    }

    #[test]
    fn a_step_end_with_a_declared_error_or_an_end_reason_round_trips() {
        let error = Declined::CardDeclined {
            reason: "no funds".into(),
        };
        match step_round_trip(&step_hook(StepEnd::Ended(Err(StepError::Failed(
            error.clone(),
        )))))
        .end
        {
            StepEnd::Ended(Err(StepError::Failed(found))) => assert_eq!(found, error),
            other => panic!("another end: {other:?}"),
        }
        for code in StepEndFailure::ALL.iter() {
            let reason = failure(*code);
            match step_round_trip(&step_hook(StepEnd::Ended(not_completed(reason)))).end {
                StepEnd::Ended(Err(StepError::NotCompleted(NotCompleted {
                    reason: StepEndReason::BuiltInFailure(found),
                }))) => {
                    assert_eq!(ReasonCode::from(found.code), ReasonCode::from(*code));
                }
                other => panic!("{code:?} came back as {other:?}"),
            }
        }
    }

    #[test]
    fn a_kept_child_step_round_trips_its_child_and_time() {
        let child = WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(
            uuid::Uuid::from_u128(0xC0DE),
        ));
        let hook = step_hook(StepEnd::ChildKeptRunning {
            child: child.clone(),
            parent_ended_at: at(),
        });
        let written = serde_json::to_value(&hook).expect("writes");
        assert_eq!(written["step_state"], "KEPT_RUNNING");
        match step_round_trip(&hook).end {
            StepEnd::ChildKeptRunning {
                child: found,
                parent_ended_at,
            } => {
                assert_eq!(found.to_string(), child.to_string());
                assert_eq!(parent_ended_at, at());
            }
            other => panic!("another end: {other:?}"),
        }
    }

    /// The text that the core writes for a step whose start was refused.
    fn refused_start_text(code: &str, cause: &serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "end_hook_input": 2,
            "subject": "STEP_END",
            "run_id": uuid::Uuid::from_u128(0xC0DE).to_string(),
            "step_seq": 4,
            "step_state": "FAILED",
            "end_cause": cause,
            "work": { "kind": "NO_RUN" },
            "input": { "order": 2 },
            "outcome": { "kind": "ERROR", "code": code, "message": "refused" },
            "ended_at": "2026-12-16T10:00:00.000001Z",
        })
    }

    #[test]
    fn the_hook_input_of_a_step_whose_start_was_refused_has_the_input_and_the_code() {
        register_error::<Declined>();
        type ChildHook = StepEndHookInput<OrderInput, u32, Declined, DurableChildEndReason>;
        for code in ["RUN_LIMIT_FULL", "CHILD_DEPTH_LIMIT_REACHED"] {
            let text = refused_start_text(code, &serde_json::json!({ "kind": "STORED_ERROR" }));
            let read = serde_json::from_value::<ChildHook>(text).expect("the text reads");
            assert_eq!((read.step, read.input), (4, OrderInput { order: 2 }));
            match read.end {
                StepEnd::Ended(Err(StepError::NotCompleted(NotCompleted {
                    reason: DurableChildEndReason::BuiltInFailure(found),
                }))) => assert_eq!(ReasonCode::from(found.code).text(), code),
                other => panic!("{code}: another end: {other:?}"),
            }
        }
        let cause = "DEADLINE_PASSED_BEFORE_ATTEMPT";
        let text = refused_start_text(
            cause,
            &serde_json::json!({ "kind": "DEADLINE", "code": cause }),
        );
        let read = serde_json::from_value::<StepHook>(text).expect("the text reads");
        assert!(
            matches!(
                &read.end,
                StepEnd::Ended(Err(StepError::NotCompleted(NotCompleted {
                    reason: StepEndReason::DeadlinePassed(_),
                })))
            ),
            "{:?}",
            read.end
        );
    }

    /// The core leaves the input out when no row could hold it.
    #[test]
    fn the_hook_input_of_a_refused_start_with_no_input_is_refused() {
        let mut text = refused_start_text(
            "STEP_INPUT_REFUSED",
            &serde_json::json!({ "kind": "STORED_ERROR" }),
        );
        let _input = text.as_object_mut().expect("an object").remove("input");
        let refused = serde_json::from_value::<StepHook>(text).expect_err("no input");
        assert!(
            refused.to_string().contains("missing field `input`"),
            "{refused}"
        );
    }

    #[test]
    fn a_step_end_hook_input_with_a_wrong_subject_or_step_is_refused() {
        register_error::<Declined>();
        let mut written = serde_json::to_value(step_hook(StepEnd::Ended(Ok(1)))).expect("writes");
        written["step_seq"] = serde_json::json!(-1);
        let refused =
            serde_json::from_value::<StepHook>(written.clone()).expect_err("negative step");
        assert!(refused.to_string().contains("invalid step_seq"));
        written["step_seq"] = serde_json::json!(1);
        written["subject"] = serde_json::json!("RUN_END");
        assert!(
            serde_json::from_value::<StepHook>(written)
                .expect_err("subject")
                .to_string()
                .contains("expected STEP_END")
        );
    }

    #[test]
    fn a_skipped_node_has_no_end_hook_input() {
        let skipped = NodeEndReason::NodeSkipped(NodeSkipped {
            node: "n".into(),
            subject: wire_subject(),
            detail: String::new(),
        });
        register_error::<Declined>();
        let hook: StepEndHookInput<OrderInput, u32, Declined, NodeEndReason> = StepEndHookInput {
            run_id: run_id(),
            step: 1,
            input: OrderInput { order: 1 },
            end: StepEnd::Ended(not_completed(skipped)),
        };
        let refused = serde_json::to_string(&hook).expect_err("a skipped node has no hook input");
        assert!(refused.to_string().contains("skipped node"));
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(tag = "code", content = "data")]
    enum WideDeclined {
        #[serde(rename = "WIDE_DECLINED")]
        Wide { amount: u128, signed: i128 },
    }

    impl PerennialError for WideDeclined {
        const CODES: &'static [&'static str] = &["WIDE_DECLINED"];
        fn code(&self) -> &'static str {
            "WIDE_DECLINED"
        }
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct WideInput {
        amount: u128,
        signed: i128,
    }

    type WideRunHook = RunEndHookInput<WideInput, u128, WideDeclined>;
    type WideStepHook = StepEndHookInput<WideInput, u128, WideDeclined, StepEndReason>;

    #[test]
    fn wide_declared_error_data_decodes_and_writes_from_raw_bytes() {
        register_error::<WideDeclined>();
        let vector = r#"{"kind":"err","code":"WIDE_DECLINED","message":null,"data":{"code":"WIDE_DECLINED","data":{"amount":340282366920938463463374607431768211455,"signed":-9223372036854775809}}}"#;
        let read =
            serde_json::from_str::<StepError<WideDeclined, StepEndReason>>(vector).expect("reads");
        let error = WideDeclined::Wide {
            amount: u128::MAX,
            signed: -9223372036854775809,
        };
        assert_eq!(read, StepError::Failed(error));
        let written = serde_json::to_string(&read).expect("writes");
        assert!(
            written.contains("340282366920938463463374607431768211455"),
            "{written}"
        );
        assert!(written.contains("-9223372036854775809"), "{written}");
        let back = serde_json::from_str::<StepError<WideDeclined, StepEndReason>>(&written)
            .expect("reads back");
        assert_eq!(back, read);
    }

    #[test]
    fn wide_end_hook_input_decodes_and_writes_from_raw_bytes() {
        register_error::<WideDeclined>();
        let run = run_id();
        let vector = format!(
            r#"{{"end_hook_input":2,"subject":"RUN_END","run_id":"{}","workflow_name":"order","workflow_version":3,"input":{{"amount":340282366920938463463374607431768211455,"signed":-9223372036854775809}},"end_kind":"COMPLETED","end_cause":{{"kind":"NONE"}},"outcome":{{"kind":"VALUE","value":340282366920938463463374607431768211455}},"ended_at":"2026-12-19T10:00:00Z","end_request":{{"kind":"NOT_REQUESTED"}}}}"#,
            run.to_core().uuid()
        );
        let read: WideRunHook = serde_json::from_str(&vector).expect("reads");
        let input = WideInput {
            amount: u128::MAX,
            signed: -9223372036854775809,
        };
        assert_eq!(read.input, input);
        assert_eq!(read.end, Ok(u128::MAX));
        let hook = WideRunHook {
            run: DurableRunRef::of_parts(run_id(), "order".to_owned(), 3),
            input: input.clone(),
            end: Ok(u128::MAX),
        };
        let written = serde_json::to_string(&hook).expect("writes");
        assert!(
            written.contains("340282366920938463463374607431768211455"),
            "{written}"
        );
        assert!(written.contains("-9223372036854775809"), "{written}");
        let back: WideRunHook = serde_json::from_str(&written).expect("reads back");
        assert_eq!(back.input, input);
        assert_eq!(back.end, Ok(u128::MAX));
        let failed = WideRunHook {
            run: DurableRunRef::of_parts(run_id(), "order".to_owned(), 3),
            input,
            end: Err(StepError::Failed(WideDeclined::Wide {
                amount: u128::MAX,
                signed: -9223372036854775809,
            })),
        };
        let written = serde_json::to_string(&failed).expect("writes");
        assert!(
            written.contains("340282366920938463463374607431768211455"),
            "{written}"
        );
        let back: WideRunHook = serde_json::from_str(&written).expect("reads back");
        assert_eq!(back.end, failed.end);
        let step: WideStepHook = StepEndHookInput {
            run_id: run_id(),
            step: 1,
            input: WideInput {
                amount: u128::MAX,
                signed: -9223372036854775809,
            },
            end: StepEnd::Ended(Ok(u128::MAX)),
        };
        let written = serde_json::to_string(&step).expect("writes");
        assert!(
            written.contains("340282366920938463463374607431768211455"),
            "{written}"
        );
        let back: WideStepHook = serde_json::from_str(&written).expect("reads back");
        assert_eq!(back.input, step.input);
        assert_eq!(back.end, StepEnd::Ended(Ok(u128::MAX)));
        let failed_step: WideStepHook = StepEndHookInput {
            run_id: run_id(),
            step: 1,
            input: step.input,
            end: StepEnd::Ended(Err(StepError::Failed(WideDeclined::Wide {
                amount: u128::MAX,
                signed: -9223372036854775809,
            }))),
        };
        let written = serde_json::to_string(&failed_step).expect("writes");
        assert!(
            written.contains("340282366920938463463374607431768211455"),
            "{written}"
        );
        let back: WideStepHook = serde_json::from_str(&written).expect("reads back");
        assert_eq!(back.end, failed_step.end);
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct WorkDone {
        name: String,
    }

    type GraphChildOutcome = crate::graph::NodeOutcomeValue<WorkDone, NoError, GraphNodeEndReason>;
    type DurableChildOutcome = crate::graph::NodeOutcomeValue<WorkDone, NoError, NodeEndReason>;

    const STORED_OK: &str = r#"{"kind":"ok","value":{"name":"g_ok"}}"#;
    const STORED_END_JOIN: &str = r#"{"kind":"err","code":"END_JOIN_NOT_MET","message":"end join not met (BAD_WORK: the task failed with the declared error BAD_WORK)","data":{"not_completed_node_ids":["seal"],"total_not_completed":1,"primary_error_code":"BAD_WORK","primary_error_message":"the task failed with the declared error BAD_WORK"},"ended_at":"2026-12-19T08:22:18.910506Z","cancel_cause":null,"deadline_cause":null}"#;
    const STORED_FAILED_BY_OPERATOR: &str = r#"{"kind":"err","code":"FAILED_BY_OPERATOR","message":"audit: fail g_failed","data":null,"ended_at":"2026-12-19T08:22:19.242598Z","cancel_cause":null,"deadline_cause":null}"#;
    const STORED_DEADLINE: &str = r#"{"kind":"err","code":"WORKFLOW_RUN_DEADLINE_PASSED","message":null,"data":null,"ended_at":"2026-12-19T08:22:24.373274Z","cancel_cause":null,"deadline_cause":"WORKFLOW_RUN_DEADLINE_PASSED"}"#;
    // The `data` of a returned failed outcome is its `error_data` envelope (`returned_outcome_envelope`): here the
    // `FailedOutcome` of the step that did not complete, with no detail.
    const STORED_FAILED_OUTCOME_RETURNED: &str = r#"{"kind":"err","code":"FAILED_OUTCOME_RETURNED","message":"the code returned the failed outcome StepNotCompleted (UNHANDLED_EXCEPTION) of the call Step","data":{"cause":null,"code":"UNHANDLED_EXCEPTION","data_text":null,"ended_at_micros":null,"kind":"FAILED_OUTCOME","message":null,"outcome":"FailedOutcome","v":1},"ended_at":"2026-12-19T08:22:19.302828Z","cancel_cause":null,"deadline_cause":null}"#;
    const STORED_FAILED_OUTCOME_RETURNED_NO_MESSAGE: &str = r#"{"kind":"err","code":"FAILED_OUTCOME_RETURNED","message":null,"data":{"cause":null,"code":"UNHANDLED_EXCEPTION","data_text":null,"ended_at_micros":null,"kind":"FAILED_OUTCOME","message":null,"outcome":"FailedOutcome","v":1},"ended_at":"2026-12-19T08:22:19.302828Z","cancel_cause":null,"deadline_cause":null}"#;
    const STORED_CANCELLED: &str = r#"{"kind":"err","code":"CANCELLED_BY_OPERATOR","message":null,"data":null,"ended_at":"2026-12-19T08:22:19.278221Z","cancel_cause":"CANCELLED_BY_OPERATOR","deadline_cause":null}"#;

    #[test]
    fn the_stored_outcomes_of_a_child_run_that_ended_by_a_failure_a_deadline_or_an_end_join_decode()
    {
        for text in [
            STORED_OK,
            STORED_END_JOIN,
            STORED_FAILED_BY_OPERATOR,
            STORED_DEADLINE,
        ] {
            if let Err(error) = serde_json::from_str::<GraphChildOutcome>(text) {
                panic!("{text}: {error}");
            }
        }
        for text in [STORED_FAILED_OUTCOME_RETURNED, STORED_DEADLINE] {
            if let Err(error) = serde_json::from_str::<DurableChildOutcome>(text) {
                panic!("{text}: {error}");
            }
        }
        match serde_json::from_str::<DurableChildOutcome>(STORED_FAILED_OUTCOME_RETURNED)
            .expect("a durable child outcome decodes")
            .into_inner()
        {
            crate::outcomes::NodeOutcome::NotCompleted(NotCompleted {
                reason: NodeEndReason::FailedOutcomeReturned(returned),
            }) => assert_eq!(
                *returned.cause,
                ReturnedOutcome::FailedOutcome(FailedOutcome {
                    code: ReasonCode::UnhandledException,
                    detail: None,
                })
            ),
            other => panic!("the durable child outcome decoded to {other:?}"),
        }
    }

    #[test]
    fn the_stored_outcome_of_a_child_run_that_ended_cancelled_decodes_as_cancelled() {
        match serde_json::from_str::<GraphChildOutcome>(STORED_CANCELLED)
            .expect("a graph child outcome decodes")
            .into_inner()
        {
            crate::outcomes::NodeOutcome::NotCompleted(NotCompleted {
                reason: GraphNodeEndReason::Cancelled(cancelled),
            }) => assert_eq!(cancelled.code, NodeEndCancel::CancelledByOperator),
            other => panic!("the graph child outcome decoded to {other:?}"),
        }
        match serde_json::from_str::<DurableChildOutcome>(STORED_CANCELLED)
            .expect("a durable child outcome decodes")
            .into_inner()
        {
            crate::outcomes::NodeOutcome::NotCompleted(NotCompleted {
                reason: NodeEndReason::Cancelled(cancelled),
            }) => assert_eq!(cancelled.code, NodeEndCancel::CancelledByOperator),
            other => panic!("the durable child outcome decoded to {other:?}"),
        }
    }

    #[test]
    fn a_stand_in_marker_writes_and_reads_its_node_and_form() {
        let marker = OutcomePlaceholderMarker {
            builder_id: 7,
            step_seq: 3,
            of: PlaceholderOf::Outcome,
        };
        let text = serde_json::to_string(&marker).expect("writes");
        assert_eq!(text, r#"{"builder_id":7,"step_seq":3,"of":"outcome"}"#);
        let back: OutcomePlaceholderMarker = serde_json::from_str(&text).expect("reads");
        assert_eq!(
            (back.builder_id, back.step_seq, back.of),
            (7, 3, PlaceholderOf::Outcome)
        );
    }
    #[test]
    fn a_returned_failed_outcome_envelope_round_trips_its_typed_cause() {
        let cause = ReturnedOutcome::FailedOutcome(FailedOutcome {
            code: ReasonCode::UnhandledException,
            detail: Some("boom".to_owned()),
        });
        let envelope = returned_outcome_envelope(&cause);
        assert_eq!(envelope["v"], 1);
        assert_eq!(envelope["kind"], "FAILED_OUTCOME");
        assert_eq!(envelope["code"], "UNHANDLED_EXCEPTION");
        let decoded = returned_outcome_from_bytes(&returned_outcome_envelope_bytes(&cause))
            .expect("the envelope reads back");
        assert_eq!(decoded, cause);
    }

    /// A returned cause with `levels` levels: `levels - 1` wrappers around one failed outcome.
    fn returned_cause_of_levels(levels: usize) -> ReturnedOutcome {
        let mut cause = ReturnedOutcome::FailedOutcome(FailedOutcome {
            code: ReasonCode::UnhandledException,
            detail: Some("innermost".to_owned()),
        });
        for _ in 1..levels {
            cause = ReturnedOutcome::FailedOutcomeWithCause(FailedOutcomeWithCause {
                detail: Some("nested".to_owned()),
                cause: Box::new(cause),
            });
        }
        cause
    }

    #[test]
    fn a_returned_cause_nested_beyond_the_stored_json_bound_is_refused_as_a_defect() {
        let cause = returned_cause_of_levels(perennial_core::values::MAX_JSON_DEPTH + 1);
        let defect = std::panic::catch_unwind(|| returned_outcome_envelope_bytes(&cause))
            .expect_err("the encoder refuses a cause nested beyond the bound")
            .downcast::<crate::PerennialDefect>()
            .map(|boxed| *boxed)
            .expect("a PerennialDefect");
        assert_eq!(defect.subject, "failed outcome");
        assert_eq!(
            defect.cause,
            "the returned failed outcome cause nests deeper than 300 levels"
        );
    }

    #[test]
    fn a_returned_cause_nested_up_to_the_stored_json_bound_encodes_and_reads_back() {
        let cause = returned_cause_of_levels(perennial_core::values::MAX_JSON_DEPTH);
        let decoded = returned_outcome_from_bytes(&returned_outcome_envelope_bytes(&cause))
            .expect("the envelope at the bound reads back");
        assert_eq!(decoded, cause);
    }

    #[test]
    fn a_returned_failed_outcome_reader_decodes_a_nested_cause_into_the_typed_value() {
        let nested = ReturnedOutcome::FailedOutcomeWithCause(FailedOutcomeWithCause {
            detail: Some("outer text".to_owned()),
            cause: Box::new(ReturnedOutcome::FailedOutcomeWithCause(
                FailedOutcomeWithCause {
                    detail: Some("inner text".to_owned()),
                    cause: Box::new(ReturnedOutcome::ReturnedDeclaredError(
                        ReturnedDeclaredError {
                            code: "WHY".to_owned(),
                            data: crate::runs::EncodedValue {
                                text: r#"{"reason":"nested"}"#.to_owned(),
                                size_bytes: 19,
                            },
                        },
                    )),
                },
            )),
        });
        let envelope = returned_outcome_envelope(&nested);
        assert_eq!(envelope["code"], "FAILED_OUTCOME_RETURNED");
        let decoded = returned_outcome_from_value(&envelope).expect("the nested envelope decodes");
        let ReturnedOutcome::FailedOutcomeWithCause(outer) = decoded else {
            panic!("not a nested failed outcome: {decoded:?}");
        };
        assert_eq!(outer.detail.as_deref(), Some("outer text"));
        let ReturnedOutcome::FailedOutcomeWithCause(inner) = *outer.cause else {
            panic!("the outer cause is not nested");
        };
        assert_eq!(inner.detail.as_deref(), Some("inner text"));
        let ReturnedOutcome::ReturnedDeclaredError(declared) = *inner.cause else {
            panic!("the inner cause is not a declared error");
        };
        assert_eq!(declared.code, "WHY");
        assert_eq!(declared.data.text, r#"{"reason":"nested"}"#);
    }

    #[test]
    fn a_returned_failed_outcome_reader_refuses_an_unknown_reason_code() {
        let unknown = r#"{"v":1,"kind":"FAILED_OUTCOME","code":"NOT_A_REAL_CODE","message":"x","data_text":null,"ended_at_micros":null,"cause":null}"#;
        assert!(returned_outcome_from_bytes(unknown.as_bytes()).is_err());
    }

    #[test]
    fn a_returned_failed_outcome_reader_refuses_a_declared_error_with_no_data_text() {
        let no_data = r#"{"v":1,"kind":"DECLARED_ERROR","code":"WHY","message":null,"data_text":null,"ended_at_micros":null,"cause":null}"#;
        assert!(returned_outcome_from_bytes(no_data.as_bytes()).is_err());
    }

    #[test]
    fn a_returned_failed_outcome_reader_refuses_a_cause_nested_beyond_the_core_bound() {
        let mut deep = r#"{"v":1,"kind":"DECLARED_ERROR","code":"WHY","message":null,"data_text":"{}","ended_at_micros":null,"cause":null}"#.to_owned();
        for _ in 0..400 {
            deep = format!(
                r#"{{"v":1,"kind":"FAILED_OUTCOME","outcome":"FailedOutcomeWithCause","code":"FAILED_OUTCOME_RETURNED","message":null,"data_text":null,"ended_at_micros":null,"cause":{deep}}}"#
            );
        }
        assert!(returned_outcome_from_bytes(deep.as_bytes()).is_err());
    }

    #[test]
    fn a_returned_failed_outcome_reader_accepts_a_cause_nested_up_to_the_core_bound() {
        let mut nested = r#"{"v":1,"kind":"DECLARED_ERROR","code":"WHY","message":null,"data_text":"{}","ended_at_micros":null,"cause":null}"#.to_owned();
        for _ in 0..200 {
            nested = format!(
                r#"{{"v":1,"kind":"FAILED_OUTCOME","outcome":"FailedOutcomeWithCause","code":"FAILED_OUTCOME_RETURNED","message":null,"data_text":null,"ended_at_micros":null,"cause":{nested}}}"#
            );
        }
        assert!(returned_outcome_from_bytes(nested.as_bytes()).is_ok());
    }

    #[test]
    fn a_stored_returned_failed_outcome_with_no_message_is_refused_not_given_an_empty_message() {
        let refused =
            serde_json::from_str::<DurableChildOutcome>(STORED_FAILED_OUTCOME_RETURNED_NO_MESSAGE)
                .expect_err("the stored end has no message");
        assert!(
            refused
                .to_string()
                .contains("no FAILED_OUTCOME_RETURNED message"),
            "{refused}"
        );
    }

    #[test]
    fn a_node_whose_deadline_passed_before_an_attempt_decodes_as_deadline_passed() {
        type Outcome = crate::graph::NodeOutcomeValue<u32, NoError, NodeEndReason>;
        let text = r#"{"kind":"err","code":"DEADLINE_PASSED_BEFORE_ATTEMPT","message":"the deadline passed before the attempt","data":null,"ended_at":"2026-12-19T10:00:00Z"}"#;
        let outcome = serde_json::from_str::<Outcome>(text)
            .expect("the deadline outcome reads")
            .into_inner();
        match outcome {
            crate::outcomes::NodeOutcome::NotCompleted(NotCompleted {
                reason: NodeEndReason::DeadlinePassed(passed),
            }) => assert_eq!(passed.code, NodeEndDeadline::DeadlinePassedBeforeAttempt),
            other => panic!("another outcome: {other:?}"),
        }
    }

    fn run_end_text(input: &str) -> String {
        format!(
            r#"{{"end_hook_input":2,"subject":"RUN_END","run_id":"00000000-0000-0000-0000-000000000001","workflow_name":"chain","workflow_version":1,"input":{input},"end_kind":"COMPLETED","end_cause":{{"kind":"NONE"}},"outcome":{{"kind":"VALUE","value":7}},"ended_at":"2026-12-19T10:00:00Z"}}"#
        )
    }

    #[test]
    fn a_chain_of_run_end_hook_inputs_at_the_tree_depth_limit_encodes_and_decodes_on_a_child_stack()
    {
        use crate::context::RunEndHookInput;

        macro_rules! chain_types {
            ($previous:ident; $next:ident $(, $rest:ident)*) => {
                type $next = RunEndHookInput<$previous, u32, NoError>;
                chain_types!($next; $($rest),*);
            };
            ($previous:ident;) => {};
        }
        type C0 = u32;
        chain_types!(
            C0; C1, C2, C3, C4, C5, C6, C7, C8, C9, C10, C11, C12, C13, C14, C15, C16, C17,
            C18, C19, C20, C21, C22, C23, C24, C25, C26, C27, C28, C29, C30, C31, C32
        );
        // C32 holds 32 nested hook inputs: the deepest hook chain of a tree at the depth limit of 32.
        let mut text = "7".to_owned();
        for _ in 0..32 {
            text = run_end_text(&text);
        }
        let handle = std::thread::Builder::new()
            .name("hook-chain-decode".to_owned())
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                let parsed: C32 = serde_json::from_str(&text).expect("the chain decodes");
                let written = serde_json::to_string(&parsed).expect("the chain encodes");
                let back: C32 = serde_json::from_str(&written).expect("the chain reads back");
                assert_eq!(back, parsed);
            })
            .expect("the thread starts");
        handle
            .join()
            .expect("the chain fits the tree depth limit stack");
    }
}
