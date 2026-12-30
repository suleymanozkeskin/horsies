//! A count of whole bytes, with constructors in binary units.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde::{Deserialize, Serialize};

const BYTES_PER_KIBIBYTE: u64 = 1_024;
const BYTES_PER_MEBIBYTE: u64 = 1_024 * BYTES_PER_KIBIBYTE;
const BYTES_PER_GIBIBYTE: u64 = 1_024 * BYTES_PER_MEBIBYTE;

/// A count of whole bytes. Any `u64` is a size; the types that hold a size
/// bound it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ByteSize(u64);

impl ByteSize {
    /// `count` bytes.
    pub const fn from_bytes(count: u64) -> Self {
        Self(count)
    }

    /// `count` kibibytes (1,024 bytes). A count whose size does not fit in a
    /// `u64` gives `u64::MAX`.
    pub const fn from_kibibytes(count: u64) -> Self {
        Self(count.saturating_mul(BYTES_PER_KIBIBYTE))
    }

    /// `count` mebibytes (1,048,576 bytes), saturating as
    /// [`ByteSize::from_kibibytes`].
    pub const fn from_mebibytes(count: u64) -> Self {
        Self(count.saturating_mul(BYTES_PER_MEBIBYTE))
    }

    /// `count` gibibytes (1,073,741,824 bytes), saturating as
    /// [`ByteSize::from_kibibytes`].
    pub const fn from_gibibytes(count: u64) -> Self {
        Self(count.saturating_mul(BYTES_PER_GIBIBYTE))
    }

    /// The size in whole bytes.
    pub const fn size_bytes(self) -> u64 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_size_units_multiply_by_powers_of_1024() {
        assert_eq!(ByteSize::from_bytes(7).size_bytes(), 7);
        assert_eq!(ByteSize::from_kibibytes(2).size_bytes(), 2_048);
        assert_eq!(ByteSize::from_mebibytes(3).size_bytes(), 3_145_728);
        assert_eq!(ByteSize::from_gibibytes(1).size_bytes(), 1_073_741_824);
    }

    #[test]
    fn a_size_past_the_range_of_u64_saturates() {
        assert_eq!(ByteSize::from_gibibytes(u64::MAX).size_bytes(), u64::MAX);
    }
}
