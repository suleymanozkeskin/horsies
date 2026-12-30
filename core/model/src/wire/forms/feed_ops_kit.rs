//! How types of this layer stand on the wire.

use crate::refusal::defect::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, PerennialDefect,
};
use crate::wire::scalars::{Int, Text};

/// The largest value of a `u32` count on the wire.
pub const UNSIGNED_COUNT_MAXIMUM: i64 = u32::MAX as i64;

/// The smallest value of an `i32` on the wire.
pub const I32_MINIMUM: i64 = i32::MIN as i64;

/// The largest value of an `i32` on the wire.
pub const I32_MAXIMUM: i64 = i32::MAX as i64;

/// A number that the core holds as an `i32`.
pub type SignedNumber = Int<I32_MINIMUM, I32_MAXIMUM>;

/// Raises the defect of an answer that does not write as its shape.
pub fn raise_unwritable() -> ! {
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::Dispatch),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::WireAnswerNotWritable,
        },
    }
    .raise()
}

/// The text `text`, which the core bounds by `MAX` bytes (a stored check or
/// a constructor). A longer text is the defect of an answer that does not
/// write as its shape.
pub fn bounded_text<const MAX: usize>(text: &str) -> Text<MAX> {
    match text.len() <= MAX {
        true => Text(text.to_owned()),
        false => raise_unwritable(),
    }
}
