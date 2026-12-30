//! How types of this layer stand on the wire.

use crate::catalog::{
    PauseReason, QuarantineReason, RunEndKind, TaskRunStateCode, WorkflowRunStateCode,
};
use crate::core::defaults::TEXT_FORM_MAX_FEED_POSITION;
use crate::core::id_texts::{FeedPositionText, QuarantineId, TextFormError};
use crate::refusal::defect::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, PerennialDefect,
};
use crate::wire::read::{ReadFailure, ReadWire, Reader};
use crate::wire::scalars::{Decimal, Text};
use crate::wire::shape::{WireShape, WireType};
use crate::wire::write::{WireOut, WriteWire};
use crate::wire_catalog_choice;
use serde_json::Value;

/// The largest value of a stored `bigint` column (a place, an arrival
/// number, an event seq) and of a count that a row count gives.
pub const INT8_MAXIMUM: i64 = i64::MAX;

wire_catalog_choice!(RunEndKind, RUN_END_TEXTS);

wire_catalog_choice!(TaskRunStateCode, TASK_RUN_STATE_TEXTS);

wire_catalog_choice!(WorkflowRunStateCode, WORKFLOW_RUN_STATE_TEXTS);

wire_catalog_choice!(QuarantineReason, QUARANTINE_REASON_TEXTS);

wire_catalog_choice!(PauseReason, PAUSE_REASON_TEXTS);

/// Raises the defect of an answer whose text form cannot be written: every
/// text form that the core reads back from its own rows fits its bound.
pub fn unwritable_text(error: &TextFormError) -> ! {
    tracing::error!(%error, "an answer holds a text form that cannot be written: {error}");
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::Dispatch),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::WireAnswerNotWritable,
        },
    }
    .raise()
}

impl WireShape for FeedPositionText {
    const SHAPE: WireType = WireType::Text {
        max_bytes: TEXT_FORM_MAX_FEED_POSITION,
    };
}

impl ReadWire for FeedPositionText {
    /// The text form of a feed position. Errors: the code of the text form
    /// refusal (malformed, another kind, a newer format, too large).
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = Text::<TEXT_FORM_MAX_FEED_POSITION>::read(from)?;
        FeedPositionText::parse(&text.0)
            .map_err(|error| from.refuse(error.invalid_call_code(), error.to_string()))
    }
}

impl WriteWire for FeedPositionText {
    fn write(&self, _out: &mut WireOut) -> Value {
        match self.to_text() {
            Ok(text) => Value::String(text),
            Err(error) => unwritable_text(&error),
        }
    }
}

/// A quarantine id: the decimal text of the seq of its "quarantined" event,
/// as the refusal record writes it.
impl WireShape for QuarantineId {
    const SHAPE: WireType = WireType::DecimalText {
        min: 1,
        max: INT8_MAXIMUM,
    };
}

impl ReadWire for QuarantineId {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        Decimal::<1, INT8_MAXIMUM>::read(from).map(|seq| QuarantineId::from_event_seq(seq.0))
    }
}

impl WriteWire for QuarantineId {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.event_seq().to_string())
    }
}
