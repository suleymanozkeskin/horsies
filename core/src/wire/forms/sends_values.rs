//! How types of this layer stand on the wire.

use crate::core::task::send_types::DeadlineScope;
use crate::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::wire::shape::{WireShape, WireType};
use crate::wire::write::{WireOut, WriteWire};
use serde_json::Value;

/// The failure of a tag that the union of `from` does not name.
pub(crate) fn unknown_variant(from: &Reader<'_>) -> ReadFailure {
    from.shape(ShapeCause::VariantUnknown)
}

/// The texts of [`DeadlineScope`] on the wire.
pub(crate) const DEADLINE_SCOPES: &[&str] = &["first_attempt", "every_attempt"];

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
