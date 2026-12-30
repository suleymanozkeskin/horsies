//! How types of this layer stand on the wire.

use crate::feed::reader::{FeedMaxLag, FeedMaxLagError, FeedReaderName, READER_NAME_MAX_BYTES};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::defaults::FEED_READER_MIN_LAG_SECS;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader};
use perennial_core_model::wire::shape::{WireShape, WireType, JSON_INTEGER_MAXIMUM};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use serde_json::Value;
use std::time::Duration;

impl WireShape for FeedReaderName {
    const SHAPE: WireType = WireType::Text {
        max_bytes: READER_NAME_MAX_BYTES,
    };
}

impl ReadWire for FeedReaderName {
    /// Errors: `NAME_INVALID` for an empty name or a name above
    /// [`READER_NAME_MAX_BYTES`] bytes; `TEXT_HAS_NUL` for a NUL character.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        FeedReaderName::parse(from.text()?)
            .map_err(|refused| from.refuse(refused.invalid_call(), refused.to_string()))
    }
}

impl WriteWire for FeedReaderName {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.as_str().to_owned())
    }
}

/// The microseconds of one second.
pub(crate) const MICROS_PER_SECOND: i64 = 1_000_000;

impl WireShape for FeedMaxLag {
    const SHAPE: WireType = WireType::Micros {
        min: FEED_READER_MIN_LAG_SECS as i64 * MICROS_PER_SECOND,
        max: JSON_INTEGER_MAXIMUM,
    };
}

impl ReadWire for FeedMaxLag {
    /// A lag in microseconds. Errors: `DURATION_OUT_OF_RANGE` for a lag
    /// below one minute or a negative number.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let refused = |detail: String| from.refuse(InvalidCallCode::DurationOutOfRange, detail);
        let micros = from
            .length_micros()?
            .map_err(|below| refused(format!("{below} microseconds are below zero")))?;
        FeedMaxLag::new(Duration::from_micros(micros)).map_err(|error| match error {
            FeedMaxLagError::BelowMinimum { .. }
            | FeedMaxLagError::OverStorageLimit { .. }
            | FeedMaxLagError::NotWholeMicroseconds { .. } => refused(error.to_string()),
        })
    }
}

impl WriteWire for FeedMaxLag {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::from(i64::try_from(self.get().as_micros()).unwrap_or(i64::MAX))
    }
}
