//! How types of this layer stand on the wire.

/// A stored value after the value codec decoded it: plain canonical bytes of
/// a value whose key is not erased.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlainValue(Vec<u8>);

impl PlainValue {
    /// The plain value with these bytes.
    pub(crate) fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    /// The bytes of the value.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// The bytes of the value, by value.
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader};
use perennial_core_model::wire::shape::{ValueSlot, WireShape, WireType};
use perennial_core_model::wire::write::{WireOut, WriteWire};

impl WireShape for PlainValue {
    const SHAPE: WireType = WireType::Slot {
        kind: ValueSlot::UserJson,
        max_bytes: perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM,
    };
}

impl WriteWire for PlainValue {
    fn write(&self, out: &mut WireOut) -> serde_json::Value {
        out.slot(self.as_bytes())
    }
}

impl ReadWire for PlainValue {
    /// The bytes of the slot, at most the stored value maximum.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.slot(perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM)
            .map(|bytes| PlainValue::new(bytes.to_vec()))
    }
}
