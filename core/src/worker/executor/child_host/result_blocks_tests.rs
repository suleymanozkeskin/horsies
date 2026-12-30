//! The output blocks of a result: append, the bound, the JSON check over
//! blocks, and the ok envelope that wraps them.

use super::result_blocks::StoredValueBlocks;
use crate::worker::executor::protocol::{ReportedResult, ReportedValue};
use perennial_core_model::core::bounded_values::MAX_BODY_BYTES;
use perennial_core_model::core::task::result_blocks::{
    ResultBlocks, ResultOverBound, MAX_RESULT_VALUE_BYTES, RESULT_BLOCK_BYTES,
};
use std::sync::Arc;

const PREFIX: &str = r#"{"__h_task_result__":true,"ok":"#;
const SUFFIX: &str = r#","err":null}"#;

fn envelope_text_of(output: ResultBlocks) -> String {
    ReportedResult::Value(ReportedValue::Held(Arc::new(StoredValueBlocks::of(output))))
        .to_envelope_text()
}

/// A block that is full is never written again: the first block keeps its
/// place and its capacity while later appends fill later blocks.
#[test]
fn an_append_fills_a_block_and_starts_the_next_without_moving_a_full_block() {
    let mut output = ResultBlocks::new();
    output.append(&vec![b'a'; RESULT_BLOCK_BYTES]).unwrap();
    let first = output.block(0).unwrap().as_ptr();
    output.append(&vec![b'b'; RESULT_BLOCK_BYTES + 7]).unwrap();

    assert_eq!(output.block_count(), 3);
    assert_eq!(output.block(0).unwrap().as_ptr(), first);
    assert_eq!(output.block(0).unwrap().len(), RESULT_BLOCK_BYTES);
    assert_eq!(output.block(1).unwrap().len(), RESULT_BLOCK_BYTES);
    assert_eq!(output.block(2).unwrap().len(), 7);
    assert_eq!(output.len(), 2 * RESULT_BLOCK_BYTES + 7);
    assert!(output.block(3).is_none());
}

/// An append never grows a block past the block size: 764 KiB and then
/// 260 KiB fill one block of exactly that size, and doubling would give
/// 1.5 MiB.
#[test]
fn an_append_never_grows_a_block_past_the_block_size() {
    let mut output = ResultBlocks::new();
    let first = RESULT_BLOCK_BYTES / 4 * 3 - 4096;
    output.append(&vec![b'a'; first]).unwrap();
    output
        .append(&vec![b'b'; RESULT_BLOCK_BYTES - first])
        .unwrap();

    assert_eq!(output.block_count(), 1);
    assert_eq!(output.block(0).unwrap().len(), RESULT_BLOCK_BYTES);
    assert_eq!(output.block_capacity(0), Some(RESULT_BLOCK_BYTES));
    assert_eq!(output.block_capacity(1), None);
}

/// An append that would pass the bound of its builder is refused and
/// appends nothing; a later append that fits still goes in.
#[test]
fn an_append_above_the_bound_is_refused_and_appends_nothing() {
    let mut output = ResultBlocks::with_bound(10);
    output.append(b"0123456").unwrap();

    let refused: Result<(), ResultOverBound> = output.append(b"xxxx");

    assert!(refused.is_err());
    assert_eq!(output.len(), 7);
    output.append(b"789").unwrap();
    assert_eq!(output.len(), 10);
}

/// The default builder holds at most the bound of a result value: the frame
/// body bound less the 43 bytes of the ok envelope.
#[test]
fn the_default_bound_is_the_frame_bound_less_the_ok_envelope() {
    let envelope = format!("{PREFIX}{SUFFIX}");

    assert_eq!(envelope.len(), 43);
    assert_eq!(
        MAX_RESULT_VALUE_BYTES,
        MAX_BODY_BYTES - u64::try_from(envelope.len()).unwrap()
    );
}

/// `from_vec` keeps the bytes of the vector as its only block: no copy.
#[test]
fn a_whole_vector_is_one_block_that_keeps_its_bytes_in_place() {
    let bytes = b"[1,2,3]".to_vec();
    let place = bytes.as_ptr();

    let output = ResultBlocks::from_vec(bytes);

    assert_eq!(output.block_count(), 1);
    assert_eq!(output.block(0).unwrap().as_ptr(), place);
}

/// The ok envelope of a value in several blocks, with white space around it
/// that fills a whole block, is the prefix, the value, the suffix.
#[test]
fn the_envelope_of_a_value_in_several_blocks_is_the_prefix_the_value_and_the_suffix() {
    let value = format!("\"{}\"", "é".repeat(RESULT_BLOCK_BYTES));
    let mut output = ResultBlocks::new();
    output.append(&vec![b' '; RESULT_BLOCK_BYTES + 3]).unwrap();
    output.append(value.as_bytes()).unwrap();
    output.append(b" \n").unwrap();
    assert!(output.block_count() >= 3);
    output.check_output().unwrap();

    assert_eq!(envelope_text_of(output), format!("{PREFIX}{value}{SUFFIX}"));
}

/// A value that ends in a block after the one that holds its start, and text
/// after it, is not one JSON value.
#[test]
fn a_check_of_blocks_refuses_text_that_is_not_one_json_value() {
    let mut output = ResultBlocks::new();
    output.append(b"[1,2").unwrap();
    output.append(&vec![b' '; RESULT_BLOCK_BYTES]).unwrap();
    output.append(b"] 7").unwrap();

    assert!(output.check_output().is_err());
}

/// The blocks of a writer that proved its output keep their bytes in place, and
/// the envelope of the child is the one of the same bytes in one block.
#[test]
fn proven_blocks_keep_their_bytes_in_place() {
    let blocks = vec![b"[1,".to_vec(), b"2]".to_vec()];
    let places: Vec<_> = blocks.iter().map(|block| block.as_ptr()).collect();

    let output = ResultBlocks::from_proven_blocks(blocks);

    assert_eq!(output.len(), 5);
    assert_eq!(output.check_output(), Ok(()));
    let kept: Vec<_> = (0..output.block_count())
        .map(|index| output.block(index).unwrap().as_ptr())
        .collect();
    assert_eq!(kept, places);
    assert_eq!(envelope_text_of(output), format!("{PREFIX}[1,2]{SUFFIX}"));
}

/// A writer that marks blocks which break the rule has a defect, and a debug
/// build says so.
#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "the writer proved the output")]
fn blocks_that_break_the_rule_cannot_be_marked_as_proven() {
    let _marked = ResultBlocks::from_proven_blocks(vec![b"[1,".to_vec(), b"NaN]".to_vec()]);
}
