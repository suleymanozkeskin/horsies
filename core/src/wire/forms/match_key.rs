//! How types of this layer stand on the wire.

use crate::core::keys::MatchKeyRule;
use crate::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::wire::shape::{WireShape, WireType};

pub(crate) const NOT_TAKEN: &str = "NOT_TAKEN";

pub(crate) const REQUIRED: &str = "REQUIRED";

impl WireShape for MatchKeyRule {
    const SHAPE: WireType = WireType::Choice(&[NOT_TAKEN, REQUIRED]);
}

impl ReadWire for MatchKeyRule {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        match from.text()? {
            NOT_TAKEN => Ok(Self::NotTaken),
            REQUIRED => Ok(Self::Required),
            _ => Err(from.shape(ShapeCause::VariantUnknown)),
        }
    }
}
