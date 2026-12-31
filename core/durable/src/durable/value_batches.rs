//! The cut of a list into parts of a bounded number of bytes, and the bound of the stored
//! values that one statement of a wake-up sends.
//!
//! A message to the server holds 1 GiB at most. A count of values gives no bound in bytes:
//! 64 values of 17 MiB are more than one message holds. A wake-up that sends them in one
//! array commits nothing, and the next one meets the same work again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::core::defaults::DEFAULT_STORED_VALUE_LIMIT_BYTES;

/// The most bytes of stored values that one statement of a wake-up sends, but for a
/// single larger value: one value of the default limit. Engine tuning below the 1 GiB of a
/// message: a larger bound sends fewer statements and holds more values in the memory of
/// the worker. No result depends on it.
pub(super) const STATEMENT_VALUES_BYTES_MAXIMUM: usize = DEFAULT_STORED_VALUE_LIMIT_BYTES as usize;

/// The parts of `items` that one statement each sends, in their order, by the bytes that
/// each item sends: see [`parts_of_bytes`] with [`STATEMENT_VALUES_BYTES_MAXIMUM`]. Pure.
pub(super) fn batches_of_statements<T>(
    items: &[T],
    bytes: impl Fn(&T) -> usize,
) -> impl Iterator<Item = &[T]> {
    parts_of_bytes(items, STATEMENT_VALUES_BYTES_MAXIMUM, bytes)
}

/// The parts of `items` in their order: each holds items of at most `most_bytes`
/// together, and at least one item, so only a part of one item is larger. Pure.
pub(super) fn parts_of_bytes<T>(
    items: &[T],
    most_bytes: usize,
    bytes: impl Fn(&T) -> usize,
) -> impl Iterator<Item = &[T]> {
    let mut rest = items;
    std::iter::from_fn(move || {
        let (first, others) = rest.split_first()?;
        let mut sent = bytes(first);
        let more = others.iter().take_while(|item| {
            sent = sent.saturating_add(bytes(item));
            sent <= most_bytes
        });
        let (part, after) = rest.split_at(1 + more.count());
        rest = after;
        Some(part)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: usize = 1 << 20;
    /// The bytes that one message to the server holds.
    const MESSAGE_BYTES_MAXIMUM: usize = 1 << 30;

    /// The bytes of each statement that sends values of `sizes` bytes.
    fn statements_of(sizes: &[usize]) -> Vec<usize> {
        batches_of_statements(sizes, |size| *size)
            .map(|batch| batch.iter().sum())
            .collect()
    }

    /// 64 values of 17 MiB are 1,088 MiB.
    #[test]
    fn values_above_one_message_go_out_in_statements_of_bounded_bytes() {
        let values = [17 * MIB; 64];
        assert!(values.iter().sum::<usize>() > MESSAGE_BYTES_MAXIMUM);
        assert_eq!(statements_of(&values), [17 * MIB; 64]);
    }

    #[test]
    fn a_part_holds_the_items_up_to_its_bytes_and_a_larger_item_is_alone() {
        let parts = |sizes: &[usize], most_bytes| -> Vec<Vec<usize>> {
            parts_of_bytes(sizes, most_bytes, |size| *size)
                .map(<[usize]>::to_vec)
                .collect()
        };
        assert_eq!(parts(&[4, 4, 4], 8), [vec![4, 4], vec![4]]);
        assert_eq!(parts(&[9, 1, 9], 8), [vec![9], vec![1], vec![9]]);
        assert_eq!(parts(&[1; 1_000], 8_000), [vec![1; 1_000]]);
        assert_eq!(parts(&[0; 300], 8), [vec![0; 300]]);
        assert_eq!(parts(&[], 8), Vec::<Vec<usize>>::new());
    }
}
