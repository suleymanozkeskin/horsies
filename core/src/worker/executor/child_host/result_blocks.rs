//! The output of a task body as an append-only sequence of blocks, and the
//! result envelope that wraps it. The frame writer writes the blocks of an
//! envelope in order with `write_to`; no byte of the output is copied after
//! it was appended.

use std::io::{self, Read};
use std::ops::Range;

use serde::de::IgnoredAny;
use serde::Deserialize;

use crate::worker::executor::protocol::{HeldEnvelope, MAX_BODY_BYTES};

/// The size of a block: a block is full at this many bytes, and the next
/// append starts a new block. A full block is never written again.
pub(super) const RESULT_BLOCK_BYTES: usize = 1 << 20;

/// The text of an ok envelope before the value.
const OK_ENVELOPE_PREFIX: &[u8] = br#"{"__h_task_result__":true,"ok":"#;
/// The text of an ok envelope after the value.
const OK_ENVELOPE_SUFFIX: &[u8] = br#","err":null}"#;

/// The output would pass the bound of a frame body. `bytes_above` is the
/// bound: a lower bound of the size of the output, not its size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the output is above the {bytes_above} byte bound of a frame body")]
pub(super) struct ResultOverBound {
    pub(super) bytes_above: u64,
}

/// The bytes of one JSON value, in blocks. Appended to, never changed.
#[derive(Debug)]
pub(super) struct ResultBlocks {
    blocks: Vec<Vec<u8>>,
    len: usize,
    bound: usize,
}

impl ResultOverBound {
    /// The output is above the bound of a frame body.
    pub(super) const OF_FRAME_BODY: Self = Self {
        bytes_above: MAX_BODY_BYTES,
    };
}

impl ResultBlocks {
    /// No byte yet; bounded by `MAX_BODY_BYTES`.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "the Rust client and the TypeScript bridge append to the blocks"
        )
    )]
    pub(super) fn new() -> Self {
        Self::with_bound(usize::try_from(MAX_BODY_BYTES).unwrap_or(usize::MAX))
    }

    /// No byte yet; at most `bound` bytes.
    pub(super) fn with_bound(bound: usize) -> Self {
        Self {
            blocks: Vec::new(),
            len: 0,
            bound,
        }
    }

    /// The blocks of the bytes `bytes`: one block, which owns them. No byte is
    /// copied. The bound is checked by [`Self::refuse_above_bound`].
    pub(super) fn from_vec(bytes: Vec<u8>) -> Self {
        let len = bytes.len();
        Self {
            blocks: vec![bytes],
            len,
            bound: usize::try_from(MAX_BODY_BYTES).unwrap_or(usize::MAX),
        }
    }

    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "the Rust client and the TypeScript bridge append to the blocks"
        )
    )]
    pub(super) fn len(&self) -> usize {
        self.len
    }

    /// `Err` when the bytes are above the bound. Reads no byte.
    pub(super) fn refuse_above_bound(&self) -> Result<(), ResultOverBound> {
        match self.len > self.bound {
            true => Err(ResultOverBound::OF_FRAME_BODY),
            false => Ok(()),
        }
    }

    /// Append `bytes`: they fill the last block up to [`RESULT_BLOCK_BYTES`],
    /// then new blocks. A block that is full never grows. Nothing is
    /// appended when the result would pass the bound.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "the Rust client and the TypeScript bridge append to the blocks"
        )
    )]
    pub(super) fn append(&mut self, mut bytes: &[u8]) -> Result<(), ResultOverBound> {
        let total = self.len.checked_add(bytes.len());
        match total {
            Some(total) if total <= self.bound => {}
            Some(_) | None => return Err(ResultOverBound::OF_FRAME_BODY),
        }
        while !bytes.is_empty() {
            let room = match self.blocks.last() {
                Some(block) if block.len() < RESULT_BLOCK_BYTES => RESULT_BLOCK_BYTES - block.len(),
                Some(_) | None => {
                    self.blocks.push(Vec::new());
                    RESULT_BLOCK_BYTES
                }
            };
            let (now, later) = bytes.split_at(room.min(bytes.len()));
            if let Some(block) = self.blocks.last_mut() {
                // Doubling would pass the block size: grow to the next power
                // of two, at most to the block size.
                let wanted = block
                    .len()
                    .saturating_add(now.len())
                    .checked_next_power_of_two()
                    .unwrap_or(RESULT_BLOCK_BYTES)
                    .min(RESULT_BLOCK_BYTES);
                block.reserve_exact(wanted.saturating_sub(block.len()));
                block.extend_from_slice(now);
            }
            self.len += now.len();
            bytes = later;
        }
        Ok(())
    }

    pub(super) fn block_count(&self) -> usize {
        self.blocks.len()
    }

    /// The capacity of block `index`; `None` from `block_count` on.
    #[cfg(test)]
    pub(super) fn block_capacity(&self, index: usize) -> Option<usize> {
        self.blocks.get(index).map(Vec::capacity)
    }

    /// Block `index`; `None` from `block_count` on.
    pub(super) fn block(&self, index: usize) -> Option<&[u8]> {
        self.blocks.get(index).map(Vec::as_slice)
    }

    /// Check that the bytes are one JSON value with nothing after it but
    /// white space. Reads the blocks once and copies none.
    pub(super) fn check_json(&self) -> Result<(), serde_json::Error> {
        match self.blocks.as_slice() {
            [only] => serde_json::from_slice::<IgnoredAny>(only).map(|_ignored| ()),
            blocks => {
                let mut deserializer = serde_json::Deserializer::from_reader(BlocksReader {
                    blocks,
                    block: 0,
                    at: 0,
                });
                IgnoredAny::deserialize(&mut deserializer)?;
                deserializer.end()
            }
        }
    }

    /// Where the value lies in the bytes: they without the white space
    /// before and after it. Reads only that white space.
    fn value_range(&self) -> Range<usize> {
        let is_space = |byte: u8| matches!(byte, b' ' | b'\t' | b'\n' | b'\r');
        let mut start = 0;
        let mut end = self.len;
        let mut bytes = self.blocks.iter().flatten();
        while end > start && bytes.next().is_some_and(|byte| is_space(*byte)) {
            start += 1;
        }
        let mut backwards = self
            .blocks
            .iter()
            .rev()
            .flat_map(|block| block.iter().rev());
        while end > start && backwards.next().is_some_and(|byte| is_space(*byte)) {
            end -= 1;
        }
        start..end
    }

    /// The ok envelope that wraps these bytes, in blocks.
    pub(super) fn into_ok_envelope(self) -> OkEnvelopeBlocks {
        let value = self.value_range();
        let mut block_starts = Vec::with_capacity(self.blocks.len());
        let mut start = 0_usize;
        for block in &self.blocks {
            block_starts.push(start);
            start += block.len();
        }
        OkEnvelopeBlocks {
            output: self,
            block_starts,
            value,
        }
    }
}

/// A reader over the blocks, in order.
struct BlocksReader<'blocks> {
    blocks: &'blocks [Vec<u8>],
    block: usize,
    at: usize,
}

impl Read for BlocksReader<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        while let Some(block) = self.blocks.get(self.block) {
            let rest = &block[self.at..];
            if rest.is_empty() {
                self.block += 1;
                self.at = 0;
                continue;
            }
            let count = rest.len().min(buffer.len());
            buffer[..count].copy_from_slice(&rest[..count]);
            self.at += count;
            return Ok(count);
        }
        Ok(0)
    }
}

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
