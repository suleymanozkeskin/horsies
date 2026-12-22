//! The facts of an attempt call on the wire: the run of the attempt, the
//! number and the bytes of an output chunk, the name and the bytes of a
//! published value, and the answers.
//!
//! The run, the retention class and the chunk number come from the output
//! writer and the relay of the host, never from a user: a value outside its
//! range is a shape failure (a defect of the client library). The chunk, the
//! name and the value come from the body: a value outside its bound is the
//! refusal `InvalidCall` with its argument.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{Map, Value};

use crate::catalog::InvalidCallCode;
use crate::core::codec::{check_user_value_text, JsonText, MAX_VALUE_JSON_DEPTH};
use crate::core::defaults::DEFINITION_NAME_MAX_BYTES;
use crate::operations::attempts::{
    AttemptRun, OutputChunk, OutputSeq, PublishFromAttempt, PublishedBytes, PublishedRead,
    PublishedValueName, ReadPublishedFromAttempt, RetentionClassId, WriteOutput,
    OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM, PUBLISHED_VALUE_PLAIN_BYTES_MAXIMUM,
};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::scalars::RawBytes;
use crate::operations::wire::shape::{Presence, ValueSlot, WireField, WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{CallField, TaskRunId};
use crate::{wire_request, wire_union};

/// The largest retention class id: the stored column is a signed 16-bit
/// number.
const RETENTION_CLASS_MAXIMUM: i64 = i16::MAX as i64;

/// The largest output chunk number: the stored column is a signed 32-bit
/// number.
const OUTPUT_SEQ_MAXIMUM: i64 = i32::MAX as i64;

impl WireShape for AttemptRun {
    const SHAPE: WireType = WireType::Record(&[
        WireField {
            name: "id",
            ty: WireType::Uuid,
            presence: Presence::Required,
        },
        WireField {
            name: "retention_class",
            ty: WireType::Integer {
                min: 1,
                max: RETENTION_CLASS_MAXIMUM,
            },
            presence: Presence::Required,
        },
    ]);
}

impl ReadWire for AttemptRun {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.only_members(&["id", "retention_class"])?;
        let run = TaskRunId::read(&from.member("id")?)?;
        let class = from.member("retention_class")?;
        let number = class.integer()?;
        match i16::try_from(number).map(RetentionClassId::new) {
            Ok(Ok(retention_class)) => Ok(AttemptRun {
                run,
                retention_class,
            }),
            Ok(Err(_)) | Err(_) => Err(class.shape(ShapeCause::IntegerOutsideWireRange)),
        }
    }
}

impl WriteWire for AttemptRun {
    fn write(&self, out: &mut WireOut) -> Value {
        let mut object = Map::new();
        object.insert("id".to_owned(), self.run.write(out));
        object.insert(
            "retention_class".to_owned(),
            Value::from(i64::from(self.retention_class.get())),
        );
        Value::Object(object)
    }
}

impl WireShape for OutputSeq {
    const SHAPE: WireType = WireType::Integer {
        min: 1,
        max: OUTPUT_SEQ_MAXIMUM,
    };
}

impl ReadWire for OutputSeq {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = from.integer()?;
        match i32::try_from(number).map(OutputSeq::new) {
            Ok(Ok(seq)) => Ok(seq),
            Ok(Err(_)) | Err(_) => Err(from.shape(ShapeCause::IntegerOutsideWireRange)),
        }
    }
}

impl WriteWire for OutputSeq {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::from(i64::from(self.get()))
    }
}

impl WireShape for OutputChunk {
    const SHAPE: WireType = <RawBytes<OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM> as WireShape>::SHAPE;
}

impl ReadWire for OutputChunk {
    /// The raw bytes of the slot, never parsed. Errors:
    /// `BYTE_SIZE_OUT_OF_RANGE` for an empty chunk or a chunk above
    /// [`OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM`] bytes.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let bytes = RawBytes::<OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM>::read(from)?;
        OutputChunk::new(bytes.0)
            .map_err(|error| from.refuse(InvalidCallCode::ByteSizeOutOfRange, error.to_string()))
    }
}

impl WriteWire for OutputChunk {
    fn write(&self, out: &mut WireOut) -> Value {
        out.slot(self.as_bytes())
    }
}

impl WireShape for PublishedValueName {
    const SHAPE: WireType = WireType::Text {
        max_bytes: DEFINITION_NAME_MAX_BYTES,
    };
}

impl ReadWire for PublishedValueName {
    /// Errors: `NAME_INVALID` for an empty name or a name above
    /// [`DEFINITION_NAME_MAX_BYTES`] bytes; `TEXT_HAS_NUL` for a NUL character.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        PublishedValueName::new(from.text()?.to_owned())
            .map_err(|refused| from.refuse(refused.invalid_call(), refused.to_string()))
    }
}

impl WriteWire for PublishedValueName {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.as_str().to_owned())
    }
}

impl WireShape for PublishedBytes {
    const SHAPE: WireType = WireType::Slot {
        kind: ValueSlot::UserJson,
        max_bytes: PUBLISHED_VALUE_PLAIN_BYTES_MAXIMUM,
    };
}

impl ReadWire for PublishedBytes {
    /// A user value: plain JSON text in its slot, checked as a user value.
    /// Errors: `VALUE_TOO_LARGE` above [`PUBLISHED_VALUE_PLAIN_BYTES_MAXIMUM`]
    /// bytes; `INPUT_REFUSED` for a text that is not a user value.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let bytes = match from.slot(PUBLISHED_VALUE_PLAIN_BYTES_MAXIMUM) {
            Ok(bytes) => bytes,
            Err(ReadFailure::Value(_)) => {
                return Err(from.refuse(
                    InvalidCallCode::ValueTooLarge,
                    format!(
                        "a published value is at most {PUBLISHED_VALUE_PLAIN_BYTES_MAXIMUM} bytes"
                    ),
                ))
            }
            Err(shape @ ReadFailure::Shape(_)) => return Err(shape),
        };
        let text = std::str::from_utf8(bytes).map_err(|_| from.shape(ShapeCause::SlotNotUtf8))?;
        let checked = JsonText::parse(text)
            .map_err(|error| from.refuse(InvalidCallCode::InputRefused, error.to_string()))?;
        check_user_value_text(&checked, MAX_VALUE_JSON_DEPTH)
            .map_err(|error| from.refuse(InvalidCallCode::InputRefused, error.to_string()))?;
        PublishedBytes::new(bytes.to_vec())
            .map_err(|error| from.refuse(InvalidCallCode::ValueTooLarge, error.to_string()))
    }
}

impl WriteWire for PublishedBytes {
    fn write(&self, out: &mut WireOut) -> Value {
        out.slot(self.as_bytes())
    }
}

wire_request!(WriteOutput {
    run: AttemptRun => CallField::Run,
    seq: OutputSeq => CallField::Chunk,
    chunk: OutputChunk => CallField::Chunk,
});

wire_request!(PublishFromAttempt {
    run: AttemptRun => CallField::Run,
    name: PublishedValueName => CallField::Published,
    value: PublishedBytes => CallField::Value,
});

wire_request!(ReadPublishedFromAttempt {
    run: AttemptRun => CallField::Run,
    name: PublishedValueName => CallField::Published,
});

impl WireShape for () {
    const SHAPE: WireType = WireType::Record(&[]);
}

impl WriteWire for () {
    /// The answer of a call that answers nothing but its success: `{}`.
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::Object(Map::new())
    }
}

impl ReadWire for () {
    /// The answer of a call that answers nothing but its success: `{}`.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.only_members(&[])
    }
}

impl ReadWire for PublishedRead {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let kind = from.member("kind")?;
        match kind.text()? {
            "published" => {
                from.only_members(&["kind", "value"])?;
                PublishedBytes::read(&from.member("value")?).map(PublishedRead::Value)
            }
            "not_published_yet" => {
                from.only_members(&["kind"])?;
                Ok(PublishedRead::NotPublishedYet)
            }
            _ => Err(kind.shape(ShapeCause::VariantUnknown)),
        }
    }
}

wire_union!(PublishedRead, "kind", {
    PublishedRead::Value(value) => "published" {
        value: PublishedBytes = PublishedBytes::clone(value),
    },
    PublishedRead::NotPublishedYet => "not_published_yet" {},
});
