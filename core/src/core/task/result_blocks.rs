//! The output of a task body as an append-only sequence of blocks, bounded by
//! the size of a frame body.
//!
//! A task body of a client writes its result text into [`ResultBlocks`]. The
//! child host wraps the blocks in the result envelope and writes them to the
//! parent in order, so no byte of the text is copied after it was appended.

use std::io::{self, Read};
use std::ops::Range;

use serde::de::IgnoredAny;
use serde::Deserialize;

use crate::worker::executor::protocol::MAX_BODY_BYTES;

/// The size of a block: a block is full at this many bytes, and the next
/// append starts a new block. A full block is never written again.
pub(crate) const RESULT_BLOCK_BYTES: usize = 1 << 20;

/// The output would pass the bound of its blocks. `bytes_above` is the bound
/// that was hit (the bound of a frame body for the default builder): a lower
/// bound of the size of the output, not its size.
///
/// The child host turns it into the `WORKER_SERIALIZATION_ERROR` of the run;
/// a client only passes it on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the output is above the {bytes_above} byte bound")]
pub struct ResultOverBound {
    pub(crate) bytes_above: u64,
}

impl ResultOverBound {
    /// The output is above the bound of a frame body: the default bound.
    pub(crate) const OF_FRAME_BODY: Self = Self {
        bytes_above: MAX_BODY_BYTES,
    };
}

/// The bytes of one JSON value, in blocks. Appended to, never changed.
#[derive(Debug)]
pub struct ResultBlocks {
    blocks: Vec<Vec<u8>>,
    len: usize,
    bound: usize,
}

impl ResultBlocks {
    /// No byte yet; bounded by `MAX_BODY_BYTES`.
    pub fn new() -> Self {
        Self::with_bound(usize::try_from(MAX_BODY_BYTES).unwrap_or(usize::MAX))
    }

    /// No byte yet; at most `bound` bytes. The over-bound outcome reports
    /// `bound`. For tests.
    #[doc(hidden)]
    pub fn with_bound(bound: usize) -> Self {
        Self {
            blocks: Vec::new(),
            len: 0,
            bound,
        }
    }

    /// The blocks of the bytes `bytes`: one block, which owns them. No byte is
    /// copied. The bound is checked by [`Self::refuse_above_bound`].
    pub fn from_vec(bytes: Vec<u8>) -> Self {
        let len = bytes.len();
        Self {
            blocks: vec![bytes],
            len,
            bound: usize::try_from(MAX_BODY_BYTES).unwrap_or(usize::MAX),
        }
    }

    /// The number of bytes in the blocks.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the blocks hold no byte.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The outcome of a refused append: this builder's own bound.
    fn over_bound(&self) -> ResultOverBound {
        ResultOverBound {
            bytes_above: u64::try_from(self.bound).unwrap_or(u64::MAX),
        }
    }

    /// `Err` when the bytes are above the bound. Reads no byte.
    pub(crate) fn refuse_above_bound(&self) -> Result<(), ResultOverBound> {
        match self.len > self.bound {
            true => Err(self.over_bound()),
            false => Ok(()),
        }
    }

    /// Append `bytes`: they fill the last block up to [`RESULT_BLOCK_BYTES`],
    /// then new blocks. A block that is full never grows. Nothing is
    /// appended when the result would pass the bound.
    pub fn append(&mut self, mut bytes: &[u8]) -> Result<(), ResultOverBound> {
        let total = self.len.checked_add(bytes.len());
        match total {
            Some(total) if total <= self.bound => {}
            Some(_) | None => return Err(self.over_bound()),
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

    /// The number of blocks.
    pub fn block_count(&self) -> usize {
        self.blocks.len()
    }

    /// Block `index`; `None` from `block_count` on.
    pub fn block(&self, index: usize) -> Option<&[u8]> {
        self.blocks.get(index).map(Vec::as_slice)
    }

    /// The bytes as one `Vec`. A single block is returned as it is, with no
    /// copy; several blocks are joined (one copy of the bytes).
    pub fn into_vec(self) -> Vec<u8> {
        let mut blocks = self.blocks;
        match blocks.len() {
            0 => Vec::new(),
            1 => blocks.swap_remove(0),
            _ => {
                let mut joined = Vec::with_capacity(self.len);
                for block in &blocks {
                    joined.extend_from_slice(block);
                }
                joined
            }
        }
    }

    /// The capacity of block `index`; `None` from `block_count` on.
    #[cfg(test)]
    pub(crate) fn block_capacity(&self, index: usize) -> Option<usize> {
        self.blocks.get(index).map(Vec::capacity)
    }

    /// Check that the bytes are one JSON value with nothing after it but
    /// white space. Reads the blocks once and copies none.
    pub(crate) fn check_json(&self) -> Result<(), serde_json::Error> {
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
    pub(crate) fn value_range(&self) -> Range<usize> {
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
}

impl Default for ResultBlocks {
    fn default() -> Self {
        Self::new()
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
