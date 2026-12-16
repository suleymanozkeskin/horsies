//! Type-erased declared-error codecs, the closed-catalog code texts, and the wire form of a step outcome.
//!
//! A step outcome that crosses the wire (`NodeOutcome`, the input of an end hook) has a declared error `E` and a set
//! of end reasons `N`. Whenever a task or workflow definition or call is built (where `E: HorsiesError` is known),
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

use crate::definitions::{HorsiesError, NoError};
use crate::outcomes::{NotCompleted, StepError};
use crate::code_sets::*;
use crate::reasons::*;
use crate::runs::WorkflowRunId;

/// The key of the JSON member that a graph builder writes in place of the outcome of a node that has not run yet.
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
    decode: fn(code: &str, data: Option<&serde_json::Value>) -> Result<Box<dyn Any + Send + Sync>, String>,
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
    let _ = map.entry(TypeId::of::<E>()).or_insert(ErrorCodecEntry {
        is_declared_code: is_declared::<E>,
        encode: encode_declared::<E>,
        decode: decode_declared::<E>,
        decode_str: decode_declared_str::<E>,
    });
}

/// Registers the codec of `E` in the process-wide lookup table. A second registration of the same type changes
/// nothing.
pub(crate) fn register_error<E: HorsiesError>() {
    let table = registry();
    if let Ok(guard) = table.read() {
        if guard.contains_key(&TypeId::of::<E>()) {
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
    Ok(EncodedErrorEnvelope { code: err.code().to_owned(), message: None, data: Some(data) })
}

fn decode_declared<E: HorsiesError>(
    code: &str,
    data: Option<&serde_json::Value>,
) -> Result<Box<dyn Any + Send + Sync>, String> {
    if !E::CODES.contains(&code) {
        return Err(format!("error code `{code}` is not declared on this error type"));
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

fn entry_error<E>() -> String {
    format!("error type `{}` is not registered in Definitions", std::any::type_name::<E>())
}

/// The envelope (code, message, data) of a declared error. Refuses a type that no definition registered.
pub(crate) fn encode_any_error<E: Send + Sync + 'static>(err: &E) -> Result<EncodedErrorEnvelope, String> {
    let table = registry().read().map_err(|_| "error codec registry lock poisoned".to_owned())?;
    let entry = table.get(&TypeId::of::<E>()).ok_or_else(entry_error::<E>)?;
    (entry.encode)(err)
}

/// The declared error `E` of a stored code and data. `Ok(None)`: `E` is not registered, or does not declare `code`.
pub(crate) fn decode_any_error<E: Send + Sync + 'static>(
    code: &str,
    data: Option<&serde_json::Value>,
) -> Result<Option<E>, String> {
    let table = registry().read().map_err(|_| "error codec registry lock poisoned".to_owned())?;
    let Some(entry) = table.get(&TypeId::of::<E>()) else {
        return Ok(None);
    };
    if !(entry.is_declared_code)(code) {
        return Ok(None);
    }
    let boxed = (entry.decode)(code, data)?;
    let err = *boxed.downcast::<E>().map_err(|_| "internal downcast failure for registered error".to_owned())?;
    Ok(Some(err))
}

/// The declared error `E` of a stored JSON text. Refuses a type that no definition registered.
pub(crate) fn decode_any_error_str<E: Send + Sync + 'static>(text: &str) -> Result<E, String> {
    let table = registry().read().map_err(|_| "error codec registry lock poisoned".to_owned())?;
    let entry = table.get(&TypeId::of::<E>()).ok_or_else(entry_error::<E>)?;
    let boxed = (entry.decode_str)(text)?;
    let err = *boxed.downcast::<E>().map_err(|_| "internal downcast failure for registered error".to_owned())?;
    Ok(err)
}

// ---------------------------------------------------------------------------------------------------------------------
// Closed catalog code texts
// ---------------------------------------------------------------------------------------------------------------------

/// The failure cause of a code text: a built-in code or a workflow failure cause. `None`: no such code.
pub(crate) fn failure_cause_from_str(code: &str) -> Option<FailureCause> {
    if let Some(built_in) = horsies_core::catalog::BuiltInCode::from_str_code(code) {
        return Some(FailureCause::from(crate::link::built_in_code_of_core(built_in)));
    }
    horsies_core::catalog::WorkflowFailureCause::from_str_code(code)
        .map(|cause| FailureCause::from(crate::mirror::workflow_failure_cause_of_core(cause)))
}

pub(crate) fn cancel_cause_from_str(code: &str) -> Option<CancelCause> {
    horsies_core::catalog::CancelCause::from_str_code(code).map(crate::mirror::cancel_cause_of_core)
}

pub(crate) fn deadline_cause_from_str(code: &str) -> Option<DeadlineCause> {
    horsies_core::catalog::DeadlineCause::from_str_code(code).map(crate::mirror::deadline_cause_of_core)
}

// ---------------------------------------------------------------------------------------------------------------------
// The end reasons on the wire
// ---------------------------------------------------------------------------------------------------------------------

/// One end reason as it crosses the wire, with the whole catalog of each coded class. A set of end reasons `N`
/// converts to and from it; a code outside the exact set of `N` is refused when it is read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EndWire {
    SystemFailure { cause: FailureCause, detail: String, ended_at: Timestampz },
    Cancelled { cause: CancelCause, ended_at: Timestampz },
    DeadlinePassed { cause: DeadlineCause, ended_at: Timestampz },
    EndJoinNotMet { not_completed: Vec<String>, total: u32, ended_at: Timestampz },
    NodeSkipped { node: String },
    ChildStepReleased { child: WorkflowRunId, released_at: Timestampz },
}

type Timestampz = DateTime<Utc>;

/// The subject of an end reason that was read from the wire: no call read it yet, so it names the step read.
pub(crate) fn wire_subject() -> ReasonSubject {
    ReasonSubject { call: CallName::Step, target: None }
}

/// A set of end reasons that crosses the wire.
pub(crate) trait EndReasonWire: Sized {
    fn to_wire(&self) -> EndWire;
    /// Reads the end reason. Refuses a reason or a code that the set does not list.
    fn from_wire(wire: EndWire) -> Result<Self, String>;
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
    (SystemFailure, $v:expr) => {
        $crate::error_codec::EndWire::SystemFailure { cause: $v.code.into(), detail: $v.detail.clone(), ended_at: $v.ended_at }
    };
    (Cancelled, $v:expr) => {
        $crate::error_codec::EndWire::Cancelled { cause: $v.code.into(), ended_at: $v.ended_at }
    };
    (DeadlinePassed, $v:expr) => {
        $crate::error_codec::EndWire::DeadlinePassed { cause: $v.code.into(), ended_at: $v.ended_at }
    };
    (EndJoinNotMet, $v:expr) => {
        $crate::error_codec::EndWire::EndJoinNotMet { not_completed: $v.not_completed.clone(), total: $v.total, ended_at: $v.ended_at }
    };
    (NodeSkipped, $v:expr) => {
        $crate::error_codec::EndWire::NodeSkipped { node: $v.node.clone() }
    };
    (ChildStepReleased, $v:expr) => {
        $crate::error_codec::EndWire::ChildStepReleased { child: $v.child.clone(), released_at: $v.released_at }
    };
}

macro_rules! end_arm_from_wire {
    ($set:ident, SystemFailure, $w:expr) => {
        if let $crate::error_codec::EndWire::SystemFailure { cause, detail, ended_at } = $w {
            let cause = $crate::error_codec::narrow_code(cause)?;
            return Ok($set::SystemFailure(SystemFailure { code: cause, ended_at, subject: $crate::error_codec::wire_subject(), detail }));
        }
    };
    ($set:ident, Cancelled, $w:expr) => {
        if let $crate::error_codec::EndWire::Cancelled { cause, ended_at } = $w {
            let cause = $crate::error_codec::narrow_code(cause)?;
            return Ok($set::Cancelled(Cancelled { code: cause, ended_at, subject: $crate::error_codec::wire_subject(), detail: String::new() }));
        }
    };
    ($set:ident, DeadlinePassed, $w:expr) => {
        if let $crate::error_codec::EndWire::DeadlinePassed { cause, ended_at } = $w {
            let cause = $crate::error_codec::narrow_code(cause)?;
            return Ok($set::DeadlinePassed(DeadlinePassed {
                code: cause,
                ended_at,
                subject: $crate::error_codec::wire_subject(),
                detail: String::new(),
            }));
        }
    };
    ($set:ident, EndJoinNotMet, $w:expr) => {
        if let $crate::error_codec::EndWire::EndJoinNotMet { not_completed, total, ended_at } = $w {
            return Ok($set::EndJoinNotMet(EndJoinNotMet {
                not_completed,
                total,
                ended_at,
                subject: $crate::error_codec::wire_subject(),
                detail: String::new(),
            }));
        }
    };
    ($set:ident, NodeSkipped, $w:expr) => {
        if let $crate::error_codec::EndWire::NodeSkipped { node } = $w {
            return Ok($set::NodeSkipped(NodeSkipped { node, subject: $crate::error_codec::wire_subject(), detail: String::new() }));
        }
    };
    ($set:ident, ChildStepReleased, $w:expr) => {
        if let $crate::error_codec::EndWire::ChildStepReleased { child, released_at } = $w {
            return Ok($set::ChildStepReleased(ChildStepReleased {
                child,
                released_at,
                subject: $crate::error_codec::wire_subject(),
                detail: String::new(),
            }));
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
            fn from_wire(wire: $crate::error_codec::EndWire) -> Result<$set, String> {
                $($crate::error_codec::end_arm_from_wire!($set, $variant, wire.clone());)*
                Err($crate::error_codec::outside(stringify!($set), &wire))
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
        EndWire::SystemFailure { cause, detail, ended_at } => serde_json::json!({
            "kind": "err",
            "code": ReasonCode::from(*cause).text(),
            "message": detail,
            "data": serde_json::Value::Null,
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
        EndWire::EndJoinNotMet { not_completed, total, ended_at } => serde_json::json!({
            "kind": "err",
            "code": "END_JOIN_NOT_MET",
            "message": serde_json::Value::Null,
            "data": { "not_completed_node_ids": not_completed, "total_not_completed": total, "ended_at": micros(ended_at) },
            "ended_at": micros(ended_at),
        }),
        EndWire::ChildStepReleased { child, released_at } => serde_json::json!({
            "kind": "released",
            "code": "CHILD_STEP_RELEASED",
            "child": child.to_string(),
            "released_at": micros(released_at),
        }),
    }
}

/// Writes an end reason set as the JSON object of the core.
pub(crate) fn serialize_end<N: EndReasonWire, S: Serializer>(end: &N, serializer: S) -> Result<S::Ok, S::Error> {
    end_wire_json(&end.to_wire()).serialize(serializer)
}

/// Reads an end reason set written by [`serialize_end`] or by the core.
pub(crate) fn deserialize_end<'de, N: EndReasonWire, D: Deserializer<'de>>(deserializer: D) -> Result<N, D::Error> {
    let raw = RawStepOutcome::<serde_json::Value>::deserialize(deserializer)?;
    let wire = end_wire_of_raw(raw)?;
    N::from_wire(wire).map_err(de::Error::custom)
}

/// The end reason of a raw outcome that is not `"ok"` and not a declared error.
fn end_wire_of_raw<T, Er: de::Error>(raw: RawStepOutcome<T>) -> Result<EndWire, Er> {
    match raw.kind.as_str() {
        "skipped" => Ok(EndWire::NodeSkipped { node: raw.node_id.unwrap_or_default() }),
        "err" => {
            let code = raw.code.as_deref().ok_or_else(|| Er::missing_field("code"))?;
            let data = raw.data.as_ref().filter(|v| !v.is_null());
            end_wire_of_err(code, raw.message, data, raw.ended_at)
        }
        "cancelled" => {
            let text = need(raw.cancel_cause, "cancel_cause")?;
            let cause = cancel_cause_from_str(&text)
                .ok_or_else(|| Er::custom(format!("unknown step outcome cancel cause `{text}`")))?;
            Ok(EndWire::Cancelled { cause, ended_at: need(raw.ended_at, "ended_at")? })
        }
        "released" => {
            let text = need(raw.child, "child")?;
            let child = text.parse::<WorkflowRunId>().map_err(Er::custom)?;
            Ok(EndWire::ChildStepReleased { child, released_at: need(raw.released_at, "released_at")? })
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
            serde_json::json!({ "kind": "err", "code": env.code, "message": env.message, "data": env.data })
                .serialize(serializer)
        }
        Err(StepError::NotCompleted(not_completed)) => {
            end_wire_json(&not_completed.reason.to_wire()).serialize(serializer)
        }
    }
}

fn option_none<T>() -> Option<T> {
    None
}

#[derive(Debug, Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct RawStepOutcome<T> {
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
    #[serde(default)]
    child: Option<String>,
    #[serde(default)]
    released_at: Option<DateTime<Utc>>,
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
    data: Option<&serde_json::Value>,
    ended_at: Option<DateTime<Utc>>,
) -> Result<EndWire, Er> {
    if code == "END_JOIN_NOT_MET" {
        let data = need(data, "END_JOIN_NOT_MET detail")?;
        let parsed: EndJoinNotMetJson = serde_json::from_value(data.clone()).map_err(Er::custom)?;
        let ended_at = need(ended_at.or(parsed.ended_at), "ended_at")?;
        return Ok(EndWire::EndJoinNotMet {
            not_completed: parsed.not_completed_node_ids,
            total: parsed.total_not_completed,
            ended_at,
        });
    }
    if let Some(cause) = deadline_cause_from_str(code) {
        return Ok(EndWire::DeadlinePassed { cause, ended_at: need(ended_at, "ended_at")? });
    }
    if let Some(cause) = failure_cause_from_str(code) {
        return Ok(EndWire::SystemFailure {
            cause,
            detail: message.unwrap_or_default(),
            ended_at: need(ended_at, "ended_at")?,
        });
    }
    Err(Er::custom(format!("unknown step outcome error code `{code}`")))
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
        "ok" => Ok(Ok(raw.value.ok_or_else(|| de::Error::missing_field("value"))?)),
        "err" => {
            let code = raw.code.as_deref().ok_or_else(|| de::Error::missing_field("code"))?;
            let data = raw.data.as_ref().filter(|v| !v.is_null());
            if let Some(err) = decode_any_error::<E>(code, data).map_err(de::Error::custom)? {
                return Ok(Err(StepError::Failed(err)));
            }
            not_completed(end_wire_of_raw(raw)?)
        }
        _ => not_completed(end_wire_of_raw(raw)?),
    }
}

/// Decodes the stored text of a run value of the type `V`.
pub(crate) fn decode_value<V: DeserializeOwned>(bytes: &[u8]) -> Result<V, String> {
    serde_json::from_slice(bytes).map_err(|cause| cause.to_string())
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

    impl HorsiesError for Declined {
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
        "2026-12-16T10:00:00.000001Z".parse().expect("a valid instant")
    }

    fn failure(cause: StepEndFailure) -> StepEndReason {
        StepEndReason::SystemFailure(SystemFailure { code: cause, ended_at: at(), subject: wire_subject(), detail: "boom".into() })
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
        let error = Declined::CardDeclined { reason: "no funds".into() };
        let text = serde_json::to_string(&Wrap(Err(StepError::Failed(error.clone())))).expect("writes");
        match read(&text).expect("reads") {
            Err(StepError::Failed(found)) => assert_eq!(found, error),
            other => panic!("another outcome: {other:?}"),
        }
    }

    #[test]
    fn a_system_failure_round_trips_with_its_cause_detail_and_time() {
        register_error::<Declined>();
        let end = failure(StepEndFailure::FailedByOperator);
        let text = serde_json::to_string(&Wrap(Err(StepError::NotCompleted(NotCompleted { reason: end })))).expect("writes");
        match read(&text).expect("reads") {
            Err(StepError::NotCompleted(NotCompleted { reason: StepEndReason::SystemFailure(found) })) => {
                assert_eq!(found.code, StepEndFailure::FailedByOperator);
                assert_eq!(found.detail, "boom");
                assert_eq!(found.ended_at, at());
            }
            other => panic!("another outcome: {other:?}"),
        }
    }

    #[test]
    fn a_cancelled_end_and_a_passed_deadline_keep_their_own_cause() {
        register_error::<Declined>();
        let cancelled = StepEndReason::Cancelled(Cancelled {
            code: StepEndCancel::CancelledByOperator,
            ended_at: at(),
            subject: wire_subject(),
            detail: String::new(),
        });
        let text = serde_json::to_string(&Wrap(Err(StepError::NotCompleted(NotCompleted { reason: cancelled })))).expect("writes");
        assert!(text.contains(r#""kind":"cancelled""#));
        assert!(matches!(
            read(&text).expect("reads"),
            Err(StepError::NotCompleted(NotCompleted { reason: StepEndReason::Cancelled(_) }))
        ));
        let passed = r#"{"kind":"err","code":"DEADLINE_PASSED_BEFORE_ATTEMPT","ended_at":"2026-12-16T10:00:00.000001Z"}"#;
        match read(passed).expect("reads") {
            Err(StepError::NotCompleted(NotCompleted { reason: StepEndReason::DeadlinePassed(found) })) => {
                assert_eq!(found.code, StepEndDeadline::DeadlinePassedBeforeAttempt);
            }
            other => panic!("another outcome: {other:?}"),
        }
    }

    #[test]
    fn an_end_reason_that_the_set_does_not_list_is_refused() {
        register_error::<Declined>();
        let skipped = r#"{"kind":"skipped","code":"NODE_SKIPPED","node_id":"a","step_seq":0}"#;
        let refused = read(skipped).expect_err("StepEndReason has no NodeSkipped");
        assert!(refused.to_string().contains("outside the end reasons StepEndReason"), "{refused}");
    }

    #[test]
    fn an_unknown_code_and_an_unknown_kind_are_refused() {
        register_error::<Declined>();
        assert!(read(r#"{"kind":"err","code":"NOT_A_CODE","ended_at":"2026-12-16T10:00:00Z"}"#).is_err());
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
        assert_eq!(failure_cause_from_str("FAILED_BY_RUN"), Some(FailureCause::FailedByRun));
        assert_eq!(
            failure_cause_from_str("TASK_TIMEOUT"),
            Some(FailureCause::TaskTimeout)
        );
        assert_eq!(failure_cause_from_str("END_JOIN_NOT_MET"), Some(FailureCause::EndJoinNotMet));
        assert_eq!(cancel_cause_from_str("CANCELLED_BY_RUN"), Some(CancelCause::CancelledByRun));
        assert_eq!(deadline_cause_from_str("WORKFLOW_RUN_DEADLINE_PASSED"), Some(DeadlineCause::WorkflowRunDeadlinePassed));
    }
}
