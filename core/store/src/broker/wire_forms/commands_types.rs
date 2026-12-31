//! How types of this layer stand on the wire.

use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::refusal::call_field::CallField;

/// Why a version number is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a workflow version is 1 to {maximum}; the number is {given}", maximum = VersionNumber::MAXIMUM)]
pub struct VersionNumberRefused {
    pub given: u16,
}

impl VersionNumberRefused {
    /// The `InvalidCall` code and argument that name this refusal. Pure.
    pub const fn invalid_call(&self) -> (InvalidCallCode, CallField) {
        (InvalidCallCode::CountOutOfRange, CallField::Version)
    }
}

/// The number of a workflow version: 1 to [`VersionNumber::MAXIMUM`] (the
/// stored column is a signed 16-bit number).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct VersionNumber(u16);

impl VersionNumber {
    /// The highest version number.
    pub const MAXIMUM: u16 = i16::MAX as u16;

    /// The version number `number`.
    ///
    /// Errors: [`VersionNumberRefused`] for 0 or a number above the maximum.
    pub fn new(number: u16) -> Result<Self, VersionNumberRefused> {
        match (1..=Self::MAXIMUM).contains(&number) {
            true => Ok(Self(number)),
            false => Err(VersionNumberRefused { given: number }),
        }
    }

    /// The number.
    pub const fn get(self) -> u16 {
        self.0
    }

    /// The number as the stored 16-bit column holds it.
    pub const fn stored(self) -> i16 {
        self.0 as i16
    }
}
