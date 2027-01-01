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

use std::collections::HashSet;
use std::hash::Hash;

use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::Row;
use perennial_core_model::core::defaults::DEFAULT_STORED_VALUE_LIMIT_BYTES;
use perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN;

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

/// The sizes of a stored value, which a statement reads without the value itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ValueSize {
    pub stored_bytes: usize,
    pub plain: PlainBytes,
}

/// The size of the plain JSON text of a stored value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PlainBytes {
    /// No codec encoded the value.
    Known(usize),
    /// A codec encoded the value, or it is the error of a step, or no row holds it.
    NotKnown,
}

impl PlainBytes {
    /// The size of the plain text of the stored result `stored`. Pure.
    pub fn of_result(stored: &[u8]) -> Self {
        match stored.split_first() {
            Some((&CODEC_HEADER_PLAIN, plain)) if !plain.is_empty() => Self::Known(plain.len()),
            Some(_) | None => Self::NotKnown,
        }
    }
}

impl ValueSize {
    /// The sizes from the columns `bytes` and `plain_bytes` of `row` of `statement`.
    ///
    /// Errors: a column does not decode.
    pub fn of_row(
        row: &Row,
        statement: &'static str,
        (bytes, plain_bytes): (&'static str, &'static str),
    ) -> Result<Self, RowDecodeError> {
        let read_error = |column: &'static str| {
            move |cause| RowDecodeError::Column {
                statement,
                column,
                cause,
            }
        };
        let stored: i32 = row.try_get(bytes).map_err(read_error(bytes))?;
        let plain: Option<i32> = row.try_get(plain_bytes).map_err(read_error(plain_bytes))?;
        // An octet_length is never negative.
        let size = |bytes: i32| bytes.unsigned_abs() as usize;
        Ok(Self {
            stored_bytes: size(stored),
            plain: plain.map_or(PlainBytes::NotKnown, |bytes| PlainBytes::Known(size(bytes))),
        })
    }
}

/// The first of `values`, each with its bytes, that one statement reads: values of at most
/// [`STATEMENT_VALUES_BYTES_MAXIMUM`] together, and at least one. A value that comes twice
/// is read once. Stops at the first value that does not fit. Pure.
pub(super) fn first_part_of_values<K: Copy + Eq + Hash>(
    values: impl Iterator<Item = (K, usize)>,
) -> Vec<K> {
    let mut part = Vec::new();
    let mut seen = HashSet::new();
    let mut read = 0_usize;
    for (key, bytes) in values {
        if seen.contains(&key) {
            continue;
        }
        read = read.saturating_add(bytes);
        if !part.is_empty() && read > STATEMENT_VALUES_BYTES_MAXIMUM {
            break;
        }
        let _new = seen.insert(key);
        part.push(key);
    }
    part
}

/// `most_bytes` as the parameter of a statement that compares it with a sum of sizes.
pub(super) fn bytes_parameter(most_bytes: usize) -> i64 {
    i64::try_from(most_bytes).unwrap_or(i64::MAX)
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
    fn the_first_part_of_values_reads_each_once_and_a_larger_value_alone() {
        let part = |values: &[(i32, usize)]| first_part_of_values(values.iter().copied());
        assert_eq!(
            part(&[(1, 5 * MIB), (1, 5 * MIB), (2, 3 * MIB), (3, 1)]),
            [1, 2]
        );
        assert_eq!(part(&[(1, 9 * MIB), (2, 1)]), [1]);
        assert_eq!(part(&[(1, 1), (2, 9 * MIB), (3, 1)]), [1]);
        assert_eq!(part(&[]), Vec::<i32>::new());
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
