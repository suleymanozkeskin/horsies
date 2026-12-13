//! The writer of answers: JSON members plus value slots.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};

use crate::operations::wire::shape::WireShape;

/// The value area of an answer: the bytes that its slots name, one after the
/// other.
#[derive(Debug, Default)]
pub struct WireOut {
    values: Vec<u8>,
}

impl WireOut {
    /// An empty value area.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends `bytes` to the area and gives the slot that names them.
    pub fn slot(&mut self, bytes: &[u8]) -> Value {
        let offset = self.values.len();
        self.values.extend_from_slice(bytes);
        json!({ "offset": offset, "length": bytes.len() })
    }

    /// The value area, whole.
    pub fn into_values(self) -> Vec<u8> {
        self.values
    }
}

/// A type that is written into an answer. Each implementation states its shape
/// ([`WireShape`]) once.
pub trait WriteWire: WireShape {
    /// The JSON of this value. Bytes go to the value area of `out`.
    fn write(&self, out: &mut WireOut) -> Value;
}
