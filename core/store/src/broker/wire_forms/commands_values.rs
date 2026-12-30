//! How types of this layer stand on the wire.

use crate::broker::schedules::ScheduleFireTime;
use crate::broker::task_run_cancel::CancelScope;
use crate::broker::wire_forms::commands_types::{VersionNumber, VersionNumberRefused};
use chrono::{DateTime, Utc};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::refusal::call_field::CallField;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause, ValueRefused};
use perennial_core_model::wire::shape::{WireShape, WireType};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use serde_json::{json, Value};
use std::fmt::Display;

/// The largest version number, as the wire integer holds it.
pub(crate) const VERSION_MAXIMUM: i64 = VersionNumber::MAXIMUM as i64;

/// A value refusal that names its own argument: the code and the field that a
/// `*Refused::invalid_call()` of the core gives.
pub fn refused_as(
    from: &Reader<'_>,
    (code, field): (InvalidCallCode, CallField),
    detail: impl Display,
) -> ReadFailure {
    ReadFailure::Value(ValueRefused {
        code,
        field: Some(field),
        item: None,
        detail: format!("{}: {detail}", from.path()),
    })
}

impl WireShape for VersionNumber {
    const SHAPE: WireType = WireType::Integer {
        min: 1,
        max: VERSION_MAXIMUM,
    };
}

impl ReadWire for VersionNumber {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = from.integer()?;
        // A number outside 16 bits is refused as the largest 16-bit number is.
        let given = u16::try_from(number).unwrap_or(u16::MAX);
        VersionNumber::new(given).map_err(|refused: VersionNumberRefused| {
            refused_as(
                from,
                refused.invalid_call(),
                format!("version {number} is outside 1..={VERSION_MAXIMUM}"),
            )
        })
    }
}

impl WriteWire for VersionNumber {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.get())
    }
}

perennial_core_model::wire_choice!(CancelScope {
    CancelScope::StopIfRunning => "STOP_IF_RUNNING",
    CancelScope::OnlyIfNotRunning => "ONLY_IF_NOT_RUNNING",
});

impl WireShape for ScheduleFireTime {
    const SHAPE: WireType = WireType::EpochMicros;
}

impl ReadWire for ScheduleFireTime {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let time = DateTime::<Utc>::read(from)?;
        // The wire holds whole microseconds, so the refusal for a part below
        // one microsecond cannot occur here.
        ScheduleFireTime::new(time).map_err(|_| from.shape(ShapeCause::IntegerOutsideWireRange))
    }
}

impl WriteWire for ScheduleFireTime {
    fn write(&self, out: &mut WireOut) -> Value {
        self.get().write(out)
    }
}
