//! The values of the creating calls on the wire, as v9 states the call
//! arguments: the retention, the `Once` key, the due time, the deadlines, the
//! declared run limit and the trace of a send or a start.
//!
//! Each type reads into the type of the core that the prepare step of the
//! operation takes. A tagged union names its variant in its member `kind`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{Map, Value};
use uuid::Uuid;

use crate::broker::registries::{REGISTRY_NAME_MAX_BYTES, RETENTION_PERIOD_MAXIMUM};
use crate::catalog::InvalidCallCode;
use crate::core::defaults::TRACE_CARRIER_MAXIMUM;
pub use crate::core::history::enqueue::{DeclaredRunLimitBinding, TaskSendDeadline, TaskSendDue};
use crate::core::history::identity::keys::IDEMPOTENCY_KEY_MAX_BYTES;
pub use crate::core::task::{DeadlineScope, SendOnce, SendOnceError};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::scalars::{
    KeyTextWire, RawBytes, SmallInt, Span, Text, UserJson, UserJsonRefused,
};
use crate::operations::wire::shape::{
    Presence, WireField, WireShape, WireType, WireVariant, JSON_INTEGER_MAXIMUM,
};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::RegisteredName;
use crate::telemetry::trace_carrier::log_carrier_above_bound;
use crate::values::{JsonText, STORED_VALUE_MAXIMUM};
pub use crate::workflow_engine::start::{WorkflowStartDeadline, WorkflowStartDue};

/// The member that names the variant of a tagged union.
pub(crate) const TAG: &str = "kind";

/// The longest length of time on the wire, in microseconds: a JSON integer
/// holds no more (about 285 years). A protocol bound: v9 states no maximum
/// for a delay, a deadline or a key window.
pub(crate) const WIRE_DURATION_MAXIMUM_MICROS: i64 = JSON_INTEGER_MAXIMUM;

/// A member `name` of the wire type `T`.
pub(crate) const fn member<T: WireShape>(name: &'static str) -> WireField {
    WireField {
        name,
        ty: T::SHAPE,
        presence: T::PRESENCE,
    }
}

/// The object of the variant `variant` of a tagged union: the tag member and
/// then the members of the variant. Pure.
pub(crate) fn tagged_json(variant: &str, members: Vec<(&str, Value)>) -> Value {
    let mut object = Map::new();
    object.insert(TAG.to_owned(), Value::String(variant.to_owned()));
    for (name, value) in members {
        // A member that has no value is absent, as the reader takes it.
        if !value.is_null() {
            object.insert(name.to_owned(), value);
        }
    }
    Value::Object(object)
}

/// The tag of the tagged union `shape` at `from`, after the check that the
/// object holds only the tag and the members of that variant.
///
/// Errors: a shape failure for a missing or unknown tag or member.
pub(crate) fn union_tag(from: &Reader<'_>, shape: WireType) -> Result<&'static str, ReadFailure> {
    let WireType::Tagged { tag, variants } = shape else {
        return Err(from.shape(ShapeCause::ExpectedObject));
    };
    let member = from.member(tag)?;
    let text = member.text()?;
    let Some(variant) = variants.iter().find(|variant| variant.tag == text) else {
        return Err(member.shape(ShapeCause::VariantUnknown));
    };
    let mut known: Vec<&str> = variant.fields.iter().map(|field| field.name).collect();
    known.push(tag);
    from.only_members(&known)?;
    Ok(variant.tag)
}

/// The member `name` of the record at `from`, read as `W`. A value refusal
/// keeps the field that the record around it names.
pub(crate) fn inner<W: ReadWire>(from: &Reader<'_>, name: &str) -> Result<W, ReadFailure> {
    match from.optional_member(name)? {
        Some(value) => W::read(&value),
        None => W::read_absent().ok_or_else(|| from.member_missing(name)),
    }
}

/// The failure of a tag that the union of `from` does not name.
fn unknown_variant(from: &Reader<'_>) -> ReadFailure {
    from.shape(ShapeCause::VariantUnknown)
}

/// The days of a period retention: 1 to [`RETENTION_PERIOD_MAXIMUM`].
pub type RetentionDays = SmallInt<1, RETENTION_PERIOD_MAXIMUM>;

/// How long the record of an ended run is kept, as v9 `Retention` states it:
/// `{"kind": "days", "days": n}` or `{"kind": "forever"}`. The build reads
/// the id of its class from the registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RetentionWire {
    Days(RetentionDays),
    Forever,
}

impl WireShape for RetentionWire {
    const SHAPE: WireType = WireType::Tagged {
        tag: TAG,
        variants: &[
            WireVariant {
                tag: "days",
                fields: &[member::<RetentionDays>("days")],
            },
            WireVariant {
                tag: "forever",
                fields: &[],
            },
        ],
    };
}

impl ReadWire for RetentionWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        match union_tag(from, Self::SHAPE)? {
            "days" => inner::<RetentionDays>(from, "days").map(Self::Days),
            "forever" => Ok(Self::Forever),
            _ => Err(unknown_variant(from)),
        }
    }
}

impl WriteWire for RetentionWire {
    fn write(&self, out: &mut WireOut) -> Value {
        match self {
            Self::Days(days) => tagged_json("days", vec![("days", days.write(out))]),
            Self::Forever => tagged_json("forever", Vec::new()),
        }
    }
}

/// How long the record of a run at a location is kept: `{"kind": "days", "days": n}`,
/// `{"kind": "forever"}`, or `{"kind": "not_known"}` for an id-only run reference.
/// Only requests carry this type; answers always carry [`RetentionWire`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LocationRetentionWire {
    Days(RetentionDays),
    Forever,
    NotKnown,
}

impl From<RetentionWire> for LocationRetentionWire {
    fn from(retention: RetentionWire) -> Self {
        match retention {
            RetentionWire::Days(days) => Self::Days(days),
            RetentionWire::Forever => Self::Forever,
        }
    }
}

impl WireShape for LocationRetentionWire {
    const SHAPE: WireType = WireType::Tagged {
        tag: TAG,
        variants: &[
            WireVariant {
                tag: "days",
                fields: &[member::<RetentionDays>("days")],
            },
            WireVariant {
                tag: "forever",
                fields: &[],
            },
            WireVariant {
                tag: "not_known",
                fields: &[],
            },
        ],
    };
}

impl ReadWire for LocationRetentionWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        match union_tag(from, Self::SHAPE)? {
            "days" => inner::<RetentionDays>(from, "days").map(Self::Days),
            "forever" => Ok(Self::Forever),
            "not_known" => Ok(Self::NotKnown),
            _ => Err(unknown_variant(from)),
        }
    }
}

impl WriteWire for LocationRetentionWire {
    fn write(&self, out: &mut WireOut) -> Value {
        match self {
            Self::Days(days) => tagged_json("days", vec![("days", days.write(out))]),
            Self::Forever => tagged_json("forever", Vec::new()),
            Self::NotKnown => tagged_json("not_known", Vec::new()),
        }
    }
}

/// The keep window of a key: `{"kind": "window", "keep": micros}` (whole
/// microseconds) or `{"kind": "forever"}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeepWire {
    Micros(u64),
    Forever,
}

impl WireShape for KeepWire {
    const SHAPE: WireType = WireType::Tagged {
        tag: TAG,
        variants: &[
            WireVariant {
                tag: "window",
                fields: &[member::<Span<WIRE_DURATION_MAXIMUM_MICROS>>("keep")],
            },
            WireVariant {
                tag: "forever",
                fields: &[],
            },
        ],
    };
}

impl ReadWire for KeepWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        match union_tag(from, Self::SHAPE)? {
            "window" => {
                let keep: Span<WIRE_DURATION_MAXIMUM_MICROS> = inner(from, "keep")?;
                u64::try_from(keep.0.as_micros())
                    .map(Self::Micros)
                    .map_err(|_| from.shape(ShapeCause::IntegerOutsideWireRange))
            }
            "forever" => Ok(Self::Forever),
            _ => Err(unknown_variant(from)),
        }
    }
}

impl WriteWire for KeepWire {
    fn write(&self, out: &mut WireOut) -> Value {
        match self {
            Self::Micros(micros) => {
                let keep =
                    Span::<WIRE_DURATION_MAXIMUM_MICROS>(std::time::Duration::from_micros(*micros));
                tagged_json("window", vec![("keep", keep.write(out))])
            }
            Self::Forever => tagged_json("forever", Vec::new()),
        }
    }
}

/// The v9 `Once` key of a call: `{"key": text, "keep": KeepWire}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnceWire(pub SendOnce);

impl WireShape for OnceWire {
    const SHAPE: WireType = WireType::Record(&[
        member::<Text<IDEMPOTENCY_KEY_MAX_BYTES>>("key"),
        member::<KeepWire>("keep"),
    ]);
}

impl ReadWire for OnceWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.only_members(&["key", "keep"])?;
        let key: Text<IDEMPOTENCY_KEY_MAX_BYTES> = inner(from, "key")?;
        let keep: KeepWire = inner(from, "keep")
            .map_err(|failure| failure.in_field(crate::refusal::CallField::KeyKeep))?;
        let once = match keep {
            KeepWire::Micros(micros) => SendOnce::from_micros(key.0, micros),
            KeepWire::Forever => SendOnce::forever(key.0),
        };
        once.map(Self).map_err(|error| match error {
            SendOnceError::KeyLengthOutOfRange { .. } | SendOnceError::KeyHasNul(_) => {
                from.refuse(error.invalid_call(), error.to_string())
            }
            SendOnceError::KeepOverflow { .. } => from
                .refuse(error.invalid_call(), error.to_string())
                .in_field(crate::refusal::CallField::KeyKeep),
        })
    }
}

impl WriteWire for OnceWire {
    fn write(&self, out: &mut WireOut) -> Value {
        let keep = match self.0.keep_micros {
            Some(micros) => KeepWire::Micros(micros),
            None => KeepWire::Forever,
        };
        let mut object = Map::new();
        object.insert("key".to_owned(), Value::String(self.0.key.clone()));
        object.insert("keep".to_owned(), keep.write(out));
        Value::Object(object)
    }
}

/// When a run becomes due: `{"kind": "now"}`, `{"kind": "at", "at":
/// micros}` or `{"kind": "after", "delay": micros}` (v9 `delay`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DueWire(pub TaskSendDue);

impl WireShape for DueWire {
    const SHAPE: WireType = WireType::Tagged {
        tag: TAG,
        variants: &[
            WireVariant {
                tag: "now",
                fields: &[],
            },
            WireVariant {
                tag: "at",
                fields: &[member::<chrono::DateTime<chrono::Utc>>("at")],
            },
            WireVariant {
                tag: "after",
                fields: &[member::<Span<WIRE_DURATION_MAXIMUM_MICROS>>("delay")],
            },
        ],
    };
}

impl ReadWire for DueWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        match union_tag(from, Self::SHAPE)? {
            "now" => Ok(Self(TaskSendDue::Immediate)),
            "at" => inner(from, "at").map(|at| Self(TaskSendDue::At(at))),
            "after" => inner::<Span<WIRE_DURATION_MAXIMUM_MICROS>>(from, "delay")
                .map(|delay| Self(TaskSendDue::AfterDelay(delay.0))),
            _ => Err(unknown_variant(from)),
        }
    }
}

impl WriteWire for DueWire {
    fn write(&self, out: &mut WireOut) -> Value {
        match self.0 {
            TaskSendDue::Immediate => tagged_json("now", Vec::new()),
            TaskSendDue::At(at) => tagged_json("at", vec![("at", at.write(out))]),
            TaskSendDue::AfterDelay(delay) => tagged_json(
                "after",
                vec![(
                    "delay",
                    Span::<WIRE_DURATION_MAXIMUM_MICROS>(delay).write(out),
                )],
            ),
        }
    }
}

impl DueWire {
    /// The due time of a workflow start.
    pub fn of_workflow(self) -> WorkflowStartDue {
        match self.0 {
            TaskSendDue::Immediate => WorkflowStartDue::Immediate,
            TaskSendDue::At(at) => WorkflowStartDue::At(at),
            TaskSendDue::AfterDelay(delay) => WorkflowStartDue::AfterDelay(delay),
        }
    }
}

/// The texts of [`DeadlineScope`] on the wire.
const DEADLINE_SCOPES: &[&str] = &["first_attempt", "every_attempt"];

impl WireShape for DeadlineScope {
    const SHAPE: WireType = WireType::Choice(DEADLINE_SCOPES);
}

impl ReadWire for DeadlineScope {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        match from.text()? {
            "first_attempt" => Ok(Self::BeforeFirstAttempt),
            "every_attempt" => Ok(Self::BeforeEveryAttempt),
            _ => Err(unknown_variant(from)),
        }
    }
}

impl WriteWire for DeadlineScope {
    fn write(&self, _out: &mut WireOut) -> Value {
        let text = match self {
            Self::BeforeFirstAttempt => "first_attempt",
            Self::BeforeEveryAttempt => "every_attempt",
        };
        Value::String(text.to_owned())
    }
}

/// The v9 `Deadline` of a task run: `{"kind": "at", "at": micros, "scope":
/// ...}` or `{"kind": "after_due", "after": micros, "scope": ...}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskDeadlineWire(pub TaskSendDeadline);

impl WireShape for TaskDeadlineWire {
    const SHAPE: WireType = WireType::Tagged {
        tag: TAG,
        variants: &[
            WireVariant {
                tag: "at",
                fields: &[
                    member::<chrono::DateTime<chrono::Utc>>("at"),
                    member::<DeadlineScope>("scope"),
                ],
            },
            WireVariant {
                tag: "after_due",
                fields: &[
                    member::<Span<WIRE_DURATION_MAXIMUM_MICROS>>("after"),
                    member::<DeadlineScope>("scope"),
                ],
            },
        ],
    };
}

impl ReadWire for TaskDeadlineWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let tag = union_tag(from, Self::SHAPE)?;
        let scope: DeadlineScope = inner(from, "scope")?;
        match tag {
            "at" => inner(from, "at").map(|instant| Self(TaskSendDeadline::At { instant, scope })),
            "after_due" => {
                inner::<Span<WIRE_DURATION_MAXIMUM_MICROS>>(from, "after").map(|after| {
                    Self(TaskSendDeadline::AfterDue {
                        duration: after.0,
                        scope,
                    })
                })
            }
            _ => Err(unknown_variant(from)),
        }
    }
}

impl WriteWire for TaskDeadlineWire {
    fn write(&self, out: &mut WireOut) -> Value {
        match self.0 {
            TaskSendDeadline::At { instant, scope } => tagged_json(
                "at",
                vec![("at", instant.write(out)), ("scope", scope.write(out))],
            ),
            TaskSendDeadline::AfterDue { duration, scope } => tagged_json(
                "after_due",
                vec![
                    (
                        "after",
                        Span::<WIRE_DURATION_MAXIMUM_MICROS>(duration).write(out),
                    ),
                    ("scope", scope.write(out)),
                ],
            ),
        }
    }
}

/// The deadline of a workflow start: `{"kind": "of_version"}` (v9
/// `deadline=None`: the version's run deadline), `{"kind": "at", "at":
/// micros}`, `{"kind": "after_due", "after": micros}` or `{"kind":
/// "no_deadline"}` (the run has no deadline, whatever its version declares).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowDeadlineWire(pub WorkflowStartDeadline);

impl WireShape for WorkflowDeadlineWire {
    const SHAPE: WireType = WireType::Tagged {
        tag: TAG,
        variants: &[
            WireVariant {
                tag: "of_version",
                fields: &[],
            },
            WireVariant {
                tag: "at",
                fields: &[member::<chrono::DateTime<chrono::Utc>>("at")],
            },
            WireVariant {
                tag: "after_due",
                fields: &[member::<Span<WIRE_DURATION_MAXIMUM_MICROS>>("after")],
            },
            WireVariant {
                tag: "no_deadline",
                fields: &[],
            },
        ],
    };
}

impl ReadWire for WorkflowDeadlineWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        match union_tag(from, Self::SHAPE)? {
            "of_version" => Ok(Self(WorkflowStartDeadline::OfVersion)),
            "at" => inner(from, "at").map(|at| Self(WorkflowStartDeadline::At(at))),
            "after_due" => inner::<Span<WIRE_DURATION_MAXIMUM_MICROS>>(from, "after")
                .map(|after| Self(WorkflowStartDeadline::AfterDue(after.0))),
            "no_deadline" => Ok(Self(WorkflowStartDeadline::NoDeadline)),
            _ => Err(unknown_variant(from)),
        }
    }
}

impl WriteWire for WorkflowDeadlineWire {
    fn write(&self, out: &mut WireOut) -> Value {
        match self.0 {
            WorkflowStartDeadline::OfVersion => tagged_json("of_version", Vec::new()),
            WorkflowStartDeadline::At(at) => tagged_json("at", vec![("at", at.write(out))]),
            WorkflowStartDeadline::AfterDue(after) => tagged_json(
                "after_due",
                vec![(
                    "after",
                    Span::<WIRE_DURATION_MAXIMUM_MICROS>(after).write(out),
                )],
            ),
            WorkflowStartDeadline::NoDeadline => tagged_json("no_deadline", Vec::new()),
        }
    }
}

/// The run limit that the definition of the call declares:
/// `{"kind": "whole", "limit": name}`,
/// `{"kind": "input_field", "limit": name, "field": name, "value": slot}`
/// (the plain canonical JSON of the input member that keys the limit), or
/// `{"kind": "creating_run", "limit": name}`. The key of a creating-run limit
/// is the run that makes the call, which the core takes from the origin of the
/// call; the request does not name it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunLimitWire {
    /// The whole limit of the name `limit`.
    Whole { limit: RegisteredName },
    /// The limit `limit` keyed by the input member `field` whose plain
    /// canonical JSON is `value`.
    InputField {
        limit: RegisteredName,
        field: Text<REGISTRY_NAME_MAX_BYTES>,
        value: KeyTextWire,
    },
    /// The limit `limit` keyed by the creating run.
    CreatingRun { limit: RegisteredName },
}

impl RunLimitWire {
    /// The binding that the send or start carries. `creating_run` is the run
    /// that makes the call (none: the app).
    pub fn declared(&self, creating_run: Option<Uuid>) -> DeclaredRunLimitBinding {
        match self {
            Self::Whole { limit } => DeclaredRunLimitBinding::whole(limit.as_str()),
            Self::InputField {
                limit,
                field,
                value,
            } => DeclaredRunLimitBinding::input_field(limit.as_str(), &field.0, value.as_bytes()),
            Self::CreatingRun { limit } => {
                DeclaredRunLimitBinding::creating_run(limit.as_str(), creating_run)
            }
        }
    }
}

impl WireShape for RunLimitWire {
    const SHAPE: WireType = WireType::Tagged {
        tag: TAG,
        variants: &[
            WireVariant {
                tag: "whole",
                fields: &[member::<RegisteredName>("limit")],
            },
            WireVariant {
                tag: "input_field",
                fields: &[
                    member::<RegisteredName>("limit"),
                    member::<Text<REGISTRY_NAME_MAX_BYTES>>("field"),
                    member::<KeyTextWire>("value"),
                ],
            },
            WireVariant {
                tag: "creating_run",
                fields: &[member::<RegisteredName>("limit")],
            },
        ],
    };
}

impl ReadWire for RunLimitWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let tag = union_tag(from, Self::SHAPE)?;
        let limit: RegisteredName = inner(from, "limit")?;
        match tag {
            "whole" => Ok(Self::Whole { limit }),
            "input_field" => Ok(Self::InputField {
                limit,
                field: inner(from, "field")?,
                value: inner(from, "value")?,
            }),
            "creating_run" => Ok(Self::CreatingRun { limit }),
            _ => Err(unknown_variant(from)),
        }
    }
}

impl WriteWire for RunLimitWire {
    fn write(&self, out: &mut WireOut) -> Value {
        match self {
            Self::Whole { limit } => tagged_json("whole", vec![("limit", limit.write(out))]),
            Self::InputField {
                limit,
                field,
                value,
            } => tagged_json(
                "input_field",
                vec![
                    ("limit", limit.write(out)),
                    ("field", field.write(out)),
                    ("value", value.write(out)),
                ],
            ),
            Self::CreatingRun { limit } => {
                tagged_json("creating_run", vec![("limit", limit.write(out))])
            }
        }
    }
}

/// The trace of the caller's span: `{"trace_id": uuid, "carrier": slot}`.
/// The carrier is UTF-8 text of at most [`TRACE_CARRIER_MAXIMUM`] bytes in a
/// raw value slot, so the metadata bound stays small. Only
/// [`TraceWire::storable`] makes one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceWire {
    pub(crate) trace_id: Uuid,
    pub(crate) carrier: String,
}

impl TraceWire {
    /// The trace `trace_id` with the carrier text `carrier`; `None` when a
    /// row cannot store the carrier, which has more than
    /// [`TRACE_CARRIER_MAXIMUM`] bytes. A trace never refuses a call, so the
    /// call goes on with no trace. The process logs its first such carrier as
    /// one warning.
    pub fn storable(trace_id: Uuid, carrier: String) -> Option<Self> {
        match carrier.len() > TRACE_CARRIER_MAXIMUM {
            true => {
                log_carrier_above_bound(carrier.len());
                None
            }
            false => Some(Self { trace_id, carrier }),
        }
    }

    /// The trace id.
    pub const fn trace_id(&self) -> Uuid {
        self.trace_id
    }

    /// The carrier text.
    pub fn carrier(&self) -> &str {
        &self.carrier
    }
}

impl WireShape for TraceWire {
    const SHAPE: WireType = WireType::Record(&[
        member::<Uuid>("trace_id"),
        member::<RawBytes<TRACE_CARRIER_MAXIMUM>>("carrier"),
    ]);
}

impl WriteWire for TraceWire {
    fn write(&self, out: &mut WireOut) -> Value {
        let mut object = Map::new();
        object.insert("trace_id".to_owned(), self.trace_id.write(out));
        object.insert("carrier".to_owned(), out.slot(self.carrier.as_bytes()));
        Value::Object(object)
    }
}

/// The trace member of a request: a [`TraceWire`], or null for a caller with
/// no span. The reader gives no trace for a carrier that a row cannot store
/// ([`TraceWire::storable`]), so a trace never refuses a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallerTrace(Option<TraceWire>);

impl From<Option<TraceWire>> for CallerTrace {
    fn from(trace: Option<TraceWire>) -> Self {
        Self(trace)
    }
}

impl From<CallerTrace> for Option<TraceWire> {
    fn from(trace: CallerTrace) -> Self {
        trace.0
    }
}

impl WireShape for CallerTrace {
    const SHAPE: WireType = <Option<TraceWire>>::SHAPE;
    const PRESENCE: Presence = <Option<TraceWire>>::PRESENCE;
}

impl ReadWire for CallerTrace {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        if from.is_null() {
            return Ok(Self(None));
        }
        from.only_members(&["trace_id", "carrier"])?;
        let trace_id: Uuid = inner(from, "trace_id")?;
        let slot = from.member("carrier")?;
        // The slot is read at the wire maximum: the bound of the carrier
        // leaves the trace out, and it is no refusal.
        let bytes = slot.slot(usize::MAX)?;
        let carrier =
            String::from_utf8(bytes.to_vec()).map_err(|_| slot.shape(ShapeCause::SlotNotUtf8))?;
        Ok(Self(TraceWire::storable(trace_id, carrier)))
    }

    fn read_absent() -> Option<Self> {
        Some(Self(None))
    }
}

impl WriteWire for CallerTrace {
    fn write(&self, out: &mut WireOut) -> Value {
        self.0.write(out)
    }
}

/// The payload of a signal: a user value in a slot, as [`UserJson`], refused
/// with the code of a payload (`PAYLOAD_REFUSED`). Only [`PayloadWire::new`]
/// and the reader of the wire make one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PayloadWire(pub(crate) UserJson);

/// Why a text is not the payload of a signal: the refusal of a user value,
/// with the code of a payload.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(transparent)]
pub struct PayloadRefused(pub UserJsonRefused);

impl PayloadRefused {
    /// The `InvalidCall` code of the refusal: `PAYLOAD_REFUSED` for a text
    /// that is not a user value, `VALUE_TOO_LARGE` for a text above the bound,
    /// as an input has.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        match &self.0 {
            UserJsonRefused::AboveBound(_) => InvalidCallCode::ValueTooLarge,
            UserJsonRefused::NotJson(_) | UserJsonRefused::NotUserValue(_) => {
                InvalidCallCode::PayloadRefused
            }
        }
    }
}

impl PayloadWire {
    /// The payload of the JSON text `text`.
    ///
    /// Errors: [`PayloadRefused`] for a text that [`UserJson::new`] refuses.
    pub fn new(text: String) -> Result<Self, PayloadRefused> {
        UserJson::new(text).map(Self).map_err(PayloadRefused)
    }

    /// The payload of the checked text `text`: [`UserJson::of_text`].
    ///
    /// Errors: [`PayloadRefused`] for a text that [`UserJson::of_text`] refuses.
    pub fn of_text(text: &JsonText) -> Result<Self, PayloadRefused> {
        UserJson::of_text(text).map(Self).map_err(PayloadRefused)
    }

    /// The checked JSON text, as bytes.
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    /// The checked JSON text, as owned bytes: [`UserJson::into_bytes`].
    pub fn into_bytes(self) -> Vec<u8> {
        self.0.into_bytes()
    }
}

impl WireShape for PayloadWire {
    const SHAPE: WireType = UserJson::SHAPE;
}

impl ReadWire for PayloadWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        if let Some(checked) = from.kept_value() {
            return Ok(Self(UserJson(checked.clone())));
        }
        let bytes = from.value_slot(STORED_VALUE_MAXIMUM)?;
        let text = std::str::from_utf8(bytes).map_err(|_| from.shape(ShapeCause::SlotNotUtf8))?;
        Self::new(text.to_owned())
            .map_err(|refused| from.refuse(refused.invalid_call(), refused.to_string()))
    }
}

impl WriteWire for PayloadWire {
    fn write(&self, out: &mut WireOut) -> Value {
        self.0.write(out)
    }
}
