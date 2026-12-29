//! The writer of answers: JSON members plus value slots.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use bytes::Bytes;
use serde_json::{json, Value};

use crate::operations::wire::shape::{Presence, WireShape};

/// The value area of an answer: the bytes that its slots name, one after the
/// other.
#[derive(Debug, Default)]
pub struct WireOut {
    values: Vec<u8>,
    user_values: UserValues,
}

/// Where a user value of a record goes.
#[derive(Debug, Default)]
enum UserValues {
    /// Into the value area, as every other slot.
    #[default]
    InTheArea,
    /// Beside the area, as they are: the record is read back in this process,
    /// so a checked value is neither copied nor checked again.
    Kept(Vec<Bytes>),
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

    /// An empty value area of a record that is read back in this process
    /// ([`Self::into_kept`]).
    pub(crate) fn read_back() -> Self {
        Self {
            values: Vec::new(),
            user_values: UserValues::Kept(Vec::new()),
        }
    }

    /// The slot of the checked user value `value`.
    pub(crate) fn user_value(&mut self, value: &Bytes) -> Value {
        match &mut self.user_values {
            UserValues::InTheArea => self.slot(value),
            UserValues::Kept(kept) => {
                kept.push(value.clone());
                json!({ "kept": kept.len() - 1 })
            }
        }
    }

    /// The value area and the user values that were kept beside it.
    pub(crate) fn into_kept(self) -> (Vec<u8>, Vec<Bytes>) {
        match self.user_values {
            UserValues::InTheArea => (self.values, Vec::new()),
            UserValues::Kept(kept) => (self.values, kept),
        }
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

/// A request record in the making: the members that are present, in the
/// order of the shape. A member that is absent (an optional member with no
/// value) is not written.
pub struct RecordOut<'a> {
    out: &'a mut WireOut,
    members: serde_json::Map<String, Value>,
}

impl<'a> RecordOut<'a> {
    /// An empty record that writes its slots into `out`.
    pub fn new(out: &'a mut WireOut) -> Self {
        Self {
            out,
            members: serde_json::Map::new(),
        }
    }

    /// Adds the member `name` with the value `value`.
    pub fn member<W: WriteWire>(mut self, name: &str, value: &W) -> Self {
        let written = value.write(self.out);
        let absent = W::PRESENCE == Presence::Optional && written.is_null();
        if !absent {
            self.members.insert(name.to_owned(), written);
        }
        self
    }

    /// The JSON object of the record.
    pub fn finish(self) -> Value {
        Value::Object(self.members)
    }
}
