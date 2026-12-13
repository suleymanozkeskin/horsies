//! The scalar types of the wire: texts, integers, instants, ids, slots, lists.
//!
//! Each type states its bound once, in its type parameters. The reader refuses
//! a value above its bound with the v9 code of the bound.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::catalog::InvalidCallCode;
use crate::core::codec::{check_user_value_text, JsonText, MAX_VALUE_JSON_DEPTH};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::shape::{Presence, ValueSlot, WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{RegisteredName, RunId, TaskRunId, WorkflowRunId};
use crate::values::STORED_VALUE_MAXIMUM;

impl WireShape for bool {
    const SHAPE: WireType = WireType::Bool;
}

impl ReadWire for bool {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.boolean()
    }
}

impl WriteWire for bool {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::Bool(*self)
    }
}

/// A text of at most `MAX` UTF-8 bytes. A longer text is refused with
/// `TextSizeOutOfRange`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Text<const MAX: usize>(pub String);

impl<const MAX: usize> WireShape for Text<MAX> {
    const SHAPE: WireType = WireType::Text { max_bytes: MAX };
}

impl<const MAX: usize> ReadWire for Text<MAX> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = from.text()?;
        match text.len() > MAX {
            true => Err(from.refuse(
                InvalidCallCode::TextSizeOutOfRange,
                format!("{} bytes are above the bound of {MAX}", text.len()),
            )),
            false => Ok(Self(text.to_owned())),
        }
    }
}

impl<const MAX: usize> WriteWire for Text<MAX> {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.clone())
    }
}

impl<const MAX: usize> From<Text<MAX>> for String {
    fn from(text: Text<MAX>) -> Self {
        text.0
    }
}

/// An integer inside `MIN..=MAX` (both inside the JSON integer range). A value
/// outside is refused with `CountOutOfRange`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Int<const MIN: i64, const MAX: i64>(pub i64);

impl<const MIN: i64, const MAX: i64> WireShape for Int<MIN, MAX> {
    const SHAPE: WireType = WireType::Integer { min: MIN, max: MAX };
}

impl<const MIN: i64, const MAX: i64> ReadWire for Int<MIN, MAX> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = from.integer()?;
        match (MIN..=MAX).contains(&number) {
            true => Ok(Self(number)),
            false => Err(from.refuse(
                InvalidCallCode::CountOutOfRange,
                format!("{number} is outside {MIN}..={MAX}"),
            )),
        }
    }
}

impl<const MIN: i64, const MAX: i64> WriteWire for Int<MIN, MAX> {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.0)
    }
}

/// An integer inside `MIN..=MAX` that can pass `2^53 - 1`: decimal text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decimal<const MIN: i64, const MAX: i64>(pub i64);

impl<const MIN: i64, const MAX: i64> WireShape for Decimal<MIN, MAX> {
    const SHAPE: WireType = WireType::DecimalText { min: MIN, max: MAX };
}

impl<const MIN: i64, const MAX: i64> ReadWire for Decimal<MIN, MAX> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = from.decimal()?;
        match (MIN..=MAX).contains(&number) {
            true => Ok(Self(number)),
            false => Err(from.refuse(
                InvalidCallCode::CountOutOfRange,
                format!("{number} is outside {MIN}..={MAX}"),
            )),
        }
    }
}

impl<const MIN: i64, const MAX: i64> WriteWire for Decimal<MIN, MAX> {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.to_string())
    }
}

impl WireShape for Uuid {
    const SHAPE: WireType = WireType::Uuid;
}

impl ReadWire for Uuid {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = from.text()?;
        let parsed = Uuid::parse_str(text).map_err(|_| from.shape(ShapeCause::UuidMalformed))?;
        match parsed.hyphenated().to_string() == text {
            true => Ok(parsed),
            false => Err(from.shape(ShapeCause::UuidMalformed)),
        }
    }
}

impl WriteWire for Uuid {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.hyphenated().to_string())
    }
}

impl WireShape for DateTime<Utc> {
    const SHAPE: WireType = WireType::EpochMicros;
}

impl ReadWire for DateTime<Utc> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let micros = from.integer()?;
        Utc.timestamp_micros(micros)
            .single()
            .ok_or_else(|| from.shape(ShapeCause::IntegerOutsideWireRange))
    }
}

impl WriteWire for DateTime<Utc> {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.timestamp_micros())
    }
}

/// A length of time of at most `MAX_MICROS` microseconds. A longer one is
/// refused with `DurationOutOfRange`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span<const MAX_MICROS: i64>(pub Duration);

impl<const MAX_MICROS: i64> WireShape for Span<MAX_MICROS> {
    const SHAPE: WireType = WireType::Micros {
        min: 0,
        max: MAX_MICROS,
    };
}

impl<const MAX_MICROS: i64> ReadWire for Span<MAX_MICROS> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let micros = from.integer()?;
        match u64::try_from(micros) {
            Ok(micros) if micros <= MAX_MICROS.unsigned_abs() => {
                Ok(Self(Duration::from_micros(micros)))
            }
            Ok(_) | Err(_) => Err(from.refuse(
                InvalidCallCode::DurationOutOfRange,
                format!("{micros} microseconds are outside 0..={MAX_MICROS}"),
            )),
        }
    }
}

impl<const MAX_MICROS: i64> WriteWire for Span<MAX_MICROS> {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(i64::try_from(self.0.as_micros()).unwrap_or(MAX_MICROS))
    }
}

impl<T: WireShape> WireShape for Option<T> {
    const SHAPE: WireType = WireType::Optional(&T::SHAPE);
    const PRESENCE: Presence = Presence::Optional;
}

impl<T: ReadWire> ReadWire for Option<T> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        match from.is_null() {
            true => Ok(None),
            false => T::read(from).map(Some),
        }
    }

    fn read_absent() -> Option<Self> {
        Some(None)
    }
}

impl<T: WriteWire> WriteWire for Option<T> {
    fn write(&self, out: &mut WireOut) -> Value {
        match self {
            Some(value) => value.write(out),
            None => Value::Null,
        }
    }
}

/// A list of at most `MAX` items. A longer list is refused with
/// `CountOutOfRange`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Items<T, const MAX: usize>(pub Vec<T>);

impl<T: WireShape, const MAX: usize> WireShape for Items<T, MAX> {
    const SHAPE: WireType = WireType::List {
        item: &T::SHAPE,
        max_items: MAX,
    };
}

impl<T: ReadWire, const MAX: usize> ReadWire for Items<T, MAX> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let readers = from.items()?;
        match readers.len() > MAX {
            true => Err(from.refuse(
                InvalidCallCode::CountOutOfRange,
                format!("{} items are above the bound of {MAX}", readers.len()),
            )),
            false => readers
                .iter()
                .map(T::read)
                .collect::<Result<Vec<T>, ReadFailure>>()
                .map(Self),
        }
    }
}

impl<T: WriteWire, const MAX: usize> WriteWire for Items<T, MAX> {
    fn write(&self, out: &mut WireOut) -> Value {
        Value::Array(self.0.iter().map(|item| item.write(out)).collect())
    }
}

/// A user value: plain JSON text in a value slot, checked as a user value.
/// Bounded by `STORED_VALUE_MAXIMUM`. The bytes are the checked JSON text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserJson(pub Vec<u8>);

impl WireShape for UserJson {
    const SHAPE: WireType = WireType::Slot {
        kind: ValueSlot::UserJson,
        max_bytes: STORED_VALUE_MAXIMUM,
    };
}

impl ReadWire for UserJson {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let bytes = from.slot(STORED_VALUE_MAXIMUM)?;
        let text = std::str::from_utf8(bytes).map_err(|_| from.shape(ShapeCause::SlotNotUtf8))?;
        let checked = JsonText::parse(text)
            .map_err(|error| from.refuse(InvalidCallCode::InputRefused, error.to_string()))?;
        check_user_value_text(&checked, MAX_VALUE_JSON_DEPTH)
            .map_err(|error| from.refuse(InvalidCallCode::InputRefused, error.to_string()))?;
        Ok(Self(bytes.to_vec()))
    }
}

impl WriteWire for UserJson {
    fn write(&self, out: &mut WireOut) -> Value {
        out.slot(&self.0)
    }
}

/// Raw bytes of at most `MAX` bytes in a value slot, never parsed. A longer
/// slot is refused with `ByteSizeOutOfRange`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawBytes<const MAX: usize>(pub Vec<u8>);

impl<const MAX: usize> WireShape for RawBytes<MAX> {
    const SHAPE: WireType = WireType::Slot {
        kind: ValueSlot::RawBytes,
        max_bytes: MAX,
    };
}

impl<const MAX: usize> ReadWire for RawBytes<MAX> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.slot(MAX).map(|bytes| Self(bytes.to_vec()))
    }
}

impl<const MAX: usize> WriteWire for RawBytes<MAX> {
    fn write(&self, out: &mut WireOut) -> Value {
        out.slot(&self.0)
    }
}

impl WireShape for TaskRunId {
    const SHAPE: WireType = WireType::Uuid;
}

impl ReadWire for TaskRunId {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        Uuid::read(from).map(TaskRunId::new)
    }
}

impl WriteWire for TaskRunId {
    fn write(&self, out: &mut WireOut) -> Value {
        self.uuid().write(out)
    }
}

impl WireShape for WorkflowRunId {
    const SHAPE: WireType = WireType::Uuid;
}

impl ReadWire for WorkflowRunId {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        Uuid::read(from).map(WorkflowRunId::new)
    }
}

impl WriteWire for WorkflowRunId {
    fn write(&self, out: &mut WireOut) -> Value {
        self.uuid().write(out)
    }
}

/// The kind of a run on the wire.
const RUN_KINDS: &[&str] = &["task", "workflow"];

impl WireShape for RunId {
    const SHAPE: WireType = WireType::Record(&[
        crate::operations::wire::shape::WireField {
            name: "kind",
            ty: WireType::Choice(RUN_KINDS),
            presence: Presence::Required,
        },
        crate::operations::wire::shape::WireField {
            name: "id",
            ty: WireType::Uuid,
            presence: Presence::Required,
        },
    ]);
}

impl WriteWire for RunId {
    fn write(&self, _out: &mut WireOut) -> Value {
        match self {
            RunId::Task(id) => json!({"kind": "task", "id": id.uuid().hyphenated().to_string()}),
            RunId::Workflow(id) => {
                json!({"kind": "workflow", "id": id.uuid().hyphenated().to_string()})
            }
        }
    }
}

impl ReadWire for RunId {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.only_members(&["kind", "id"])?;
        let kind = from.member("kind")?;
        let id = Uuid::read(&from.member("id")?)?;
        match kind.text()? {
            "task" => Ok(RunId::Task(TaskRunId::new(id))),
            "workflow" => Ok(RunId::Workflow(WorkflowRunId::new(id))),
            _ => Err(kind.shape(ShapeCause::VariantUnknown)),
        }
    }
}

impl WireShape for RegisteredName {
    const SHAPE: WireType = WireType::Text {
        max_bytes: crate::core::defaults::DEFINITION_NAME_MAX_BYTES,
    };
}

impl ReadWire for RegisteredName {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        RegisteredName::new(from.text()?.to_owned())
            .map_err(|error| from.refuse(InvalidCallCode::NameInvalid, error.to_string()))
    }
}

impl WriteWire for RegisteredName {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.as_str().to_owned())
    }
}
