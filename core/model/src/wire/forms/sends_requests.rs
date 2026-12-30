//! How types of this layer stand on the wire.

use crate::core::keys::IDEMPOTENCY_KEY_MAX_BYTES;
use crate::refusal::ids::KeyText;
use crate::wire::read::{ReadFailure, ReadWire, Reader};
use crate::wire::shape::{WireShape, WireType};
use crate::wire::write::{WireOut, WriteWire};
use serde_json::Value;

impl WireShape for KeyText {
    const SHAPE: WireType = WireType::Text {
        max_bytes: IDEMPOTENCY_KEY_MAX_BYTES,
    };
}

impl ReadWire for KeyText {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        KeyText::new(from.text()?.to_owned())
            .map_err(|refused| from.refuse(refused.invalid_call(), refused.to_string()))
    }
}

impl WriteWire for KeyText {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.as_str().to_owned())
    }
}
