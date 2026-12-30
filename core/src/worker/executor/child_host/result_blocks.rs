//! The stored form of the output blocks of a task body. The frame writer
//! writes its blocks in order with `write_to`; no byte of the output is
//! copied after it was appended.

use std::ops::Range;

use crate::worker::executor::protocol::HeldValue;
use perennial_core_model::core::task::result_blocks::ResultBlocks;
use perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN;

/// The blocks of the plain stored form of a value: the header byte, then the
/// value of the task in the blocks where it lies.
#[derive(Debug)]
pub(super) struct StoredValueBlocks {
    output: ResultBlocks,
    /// The start of each block of `output`, in its bytes.
    block_starts: Vec<usize>,
    /// Where the value lies in the bytes of `output`.
    value: Range<usize>,
}

impl StoredValueBlocks {
    /// The stored form of the value in `output`, in blocks.
    pub(super) fn of(output: ResultBlocks) -> Self {
        let value = output.value_range();
        let mut block_starts = Vec::with_capacity(output.block_count());
        let mut start = 0_usize;
        for index in 0..output.block_count() {
            block_starts.push(start);
            start += output.block(index).map_or(0, <[u8]>::len);
        }
        Self {
            output,
            block_starts,
            value,
        }
    }
}

impl HeldValue for StoredValueBlocks {
    fn block_count(&self) -> usize {
        self.output.block_count() + 1
    }

    fn block(&self, index: usize) -> Option<&[u8]> {
        let Some(at) = index.checked_sub(1) else {
            return Some(&[CODEC_HEADER_PLAIN]);
        };
        let block = self.output.block(at)?;
        let start = *self.block_starts.get(at)?;
        let from = self.value.start.saturating_sub(start).min(block.len());
        let to = self.value.end.saturating_sub(start).min(block.len());
        Some(&block[from..to.max(from)])
    }
}
