//! How types of this layer stand on the wire.

use crate::wire::read::{ReadFailure, ReadWire, Reader};
use crate::wire::shape::{WireShape, WireType};
use crate::wire::write::{WireOut, WriteWire};
use serde_json::{Map, Value};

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
