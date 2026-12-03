//! The result envelope around the output blocks of a task body. The frame
//! writer writes the blocks of an envelope in order with `write_to`; no byte
//! of the output is copied after it was appended.

use std::ops::Range;

use crate::core::task::result_blocks::ResultBlocks;
use crate::worker::executor::protocol::HeldEnvelope;

/// The text of an ok envelope before the value.
const OK_ENVELOPE_PREFIX: &[u8] = br#"{"__h_task_result__":true,"ok":"#;
/// The text of an ok envelope after the value.
const OK_ENVELOPE_SUFFIX: &[u8] = br#","err":null}"#;

/// The blocks of an ok envelope: the prefix, the value of the task in the
/// blocks where it lies, and the suffix.
#[derive(Debug)]
pub(super) struct OkEnvelopeBlocks {
    output: ResultBlocks,
    /// The start of each block of `output`, in its bytes.
    block_starts: Vec<usize>,
    /// Where the value lies in the bytes of `output`.
    value: Range<usize>,
}

impl OkEnvelopeBlocks {
    /// The ok envelope that wraps `output`, in blocks.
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

impl HeldEnvelope for OkEnvelopeBlocks {
    fn block_count(&self) -> usize {
        self.output.block_count() + 2
    }

    fn block(&self, index: usize) -> Option<&[u8]> {
        let last = self.output.block_count() + 1;
        match index {
            0 => Some(OK_ENVELOPE_PREFIX),
            at if at == last => Some(OK_ENVELOPE_SUFFIX),
            at => {
                let block = self.output.block(at - 1)?;
                let start = *self.block_starts.get(at - 1)?;
                let from = self.value.start.saturating_sub(start).min(block.len());
                let to = self.value.end.saturating_sub(start).min(block.len());
                Some(&block[from..to.max(from)])
            }
        }
    }
}
