//! Conversions between integer widths that cannot fail on a supported
//! target, so that no call site needs a fallback value.
//!
//! The core runs on targets whose `usize` has 32 to 64 bits. A `u32` always
//! fits a `usize`, and a `usize` always fits a `u64`; the two checks below
//! stop the build on any other target.

const _: () = assert!(usize::BITS >= u32::BITS, "usize holds every u32");
const _: () = assert!(usize::BITS <= u64::BITS, "u64 holds every usize");

/// `value` as a `usize`: every `u32` fits. Pure.
pub(crate) const fn usize_of_u32(value: u32) -> usize {
    value as usize
}

/// `value` as a `u64`: every `usize` fits. Pure.
pub(crate) const fn u64_of_usize(value: usize) -> u64 {
    value as u64
}

/// `index` as the `i32` that a statement takes for the position of an item
/// in its batch. A batch holds at most `BATCH_ITEM_MAXIMUM` items, far below
/// `i32::MAX`, so an index above it is a defect of the caller: it crashes
/// naming the index and is never read as item 0. Pure.
pub(crate) fn item_index_i32(index: usize) -> i32 {
    i32::try_from(index)
        .unwrap_or_else(|_| panic!("item_index_i32: the item index {index} is above i32::MAX"))
}

#[cfg(test)]
mod tests {
    use super::{item_index_i32, u64_of_usize, usize_of_u32};

    /// An item index passes unchanged; one above `i32::MAX` crashes.
    #[test]
    fn an_item_index_passes_unchanged_and_one_above_i32_max_is_a_defect() {
        assert_eq!(item_index_i32(0), 0);
        assert_eq!(item_index_i32(999), 999);
        let above = usize::try_from(i64::from(i32::MAX) + 1).expect("a 64-bit usize");
        let err = std::panic::catch_unwind(|| item_index_i32(above)).expect_err("panics");
        let text = err
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| err.downcast_ref::<&str>().copied())
            .expect("panic text");
        assert!(text.contains("above i32::MAX"), "{text}");
    }

    /// The widths keep every value, at the edges of both ranges.
    #[test]
    fn the_widening_conversions_keep_every_value_at_the_edges() {
        assert_eq!(usize_of_u32(0), 0);
        assert_eq!(usize_of_u32(u32::MAX), 4_294_967_295_usize);
        assert_eq!(u64_of_usize(0), 0);
        assert_eq!(
            u64_of_usize(usize::MAX),
            u64::MAX >> (u64::BITS - usize::BITS)
        );
    }
}
