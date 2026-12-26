//! The output of the encoder: a list of blocks of at most `BLOCK_BYTES`
//! each, with a bound on the total.
//!
//! A block never grows past its bound and a full block never moves, so the
//! output has no copy by doubling: peak memory during encoding stays at ~1x
//! stored size plus at most one partial block.
//!
//! Turning blocks into a `ResultBlocks` moves the `Vec<Vec<u8>>` with zero
//! copies. Turning blocks into a Python `bytes` object copies each block
//! directly into `PyBytes::new_with` and frees each 1 MiB source block
//! immediately so resident memory stays ~1x instead of 2-3x.

use horsies_core::host::ResultBlocks;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

/// The bytes of one full block. A block is allocated at the size that it
/// needs, up to this bound.
pub(super) const BLOCK_BYTES: usize = 1 << 20;

/// The write would pass the bound of the output. Nothing of the write is
/// kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct OverBound;

/// The bytes written so far, in blocks, and the bound on their count.
#[derive(Debug)]
pub(super) struct OutputBlocks {
    full: Vec<Vec<u8>>,
    current: Vec<u8>,
    written: usize,
    bound: usize,
}

impl OutputBlocks {
    pub(super) fn new(bound: usize) -> Self {
        Self {
            full: Vec::new(),
            current: Vec::new(),
            written: 0,
            bound,
        }
    }

    pub(super) fn with_initial_capacity(bound: usize, hint: usize) -> Self {
        let initial = hint.min(bound).min(BLOCK_BYTES);
        Self {
            full: Vec::new(),
            current: if initial > 0 {
                Vec::with_capacity(initial)
            } else {
                Vec::new()
            },
            written: 0,
            bound,
        }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.written
    }

    #[inline]
    pub(super) fn bound(&self) -> usize {
        self.bound
    }

    #[inline]
    pub(super) fn remaining(&self) -> usize {
        self.bound.saturating_sub(self.written)
    }

    /// Append one byte on the inline fast path when room exists in `current`.
    #[inline(always)]
    pub(super) fn push_byte(&mut self, byte: u8) -> Result<(), OverBound> {
        if self.written < self.bound && self.current.len() < self.current.capacity() {
            self.current.push(byte);
            self.written += 1;
            return Ok(());
        }
        self.push_byte_slow(byte)
    }

    #[cold]
    #[inline(never)]
    fn push_byte_slow(&mut self, byte: u8) -> Result<(), OverBound> {
        if self.written >= self.bound {
            return Err(OverBound);
        }
        if self.current.len() == BLOCK_BYTES {
            self.full.push(std::mem::take(&mut self.current));
        }
        self.reserve_for(1);
        self.current.push(byte);
        self.written += 1;
        Ok(())
    }

    /// Append `bytes`. Returns `OverBound`, with nothing written, when the
    /// total would pass the bound.
    #[inline(always)]
    pub(super) fn push(&mut self, bytes: &[u8]) -> Result<(), OverBound> {
        let len = bytes.len();
        if let Some(total) = self.written.checked_add(len) {
            if total <= self.bound && self.current.capacity() - self.current.len() >= len {
                self.current.extend_from_slice(bytes);
                self.written = total;
                return Ok(());
            }
        }
        self.push_slow(bytes)
    }

    #[cold]
    #[inline(never)]
    fn push_slow(&mut self, bytes: &[u8]) -> Result<(), OverBound> {
        let total = match self.written.checked_add(bytes.len()) {
            Some(total) if total <= self.bound => total,
            Some(_) | None => return Err(OverBound),
        };
        let mut rest = bytes;
        while !rest.is_empty() {
            if self.current.len() == BLOCK_BYTES {
                self.full.push(std::mem::take(&mut self.current));
            }
            let room = BLOCK_BYTES - self.current.len();
            let (now, later) = rest.split_at(room.min(rest.len()));
            self.reserve_for(now.len());
            self.current.extend_from_slice(now);
            rest = later;
        }
        self.written = total;
        Ok(())
    }

    /// Append another `OutputBlocks` in order without joining it first.
    pub(super) fn push_blocks(&mut self, other: &OutputBlocks) -> Result<(), OverBound> {
        match self.written.checked_add(other.written) {
            Some(total) if total <= self.bound => {}
            Some(_) | None => return Err(OverBound),
        }
        for block in &other.full {
            self.push(block)?;
        }
        self.push(&other.current)
    }

    /// Make room in the current block for `extra` more bytes: its capacity
    /// grows to the next power of two, and never past `BLOCK_BYTES`.
    fn reserve_for(&mut self, extra: usize) {
        let needed = self.current.len() + extra;
        if needed > self.current.capacity() {
            let target = needed
                .checked_next_power_of_two()
                .unwrap_or(BLOCK_BYTES)
                .clamp(64, BLOCK_BYTES);
            let target = target.min(
                self.bound
                    .saturating_sub(self.written - self.current.len())
                    .max(needed),
            );
            let target = target.min(BLOCK_BYTES);
            self.current.reserve_exact(target - self.current.len());
        }
    }

    /// Convert the blocks into `horsies_core::host::ResultBlocks` marked as
    /// already proven under `TextRule::UserValue`. Moves the 1 MiB blocks with
    /// zero copies and zero re-read in release builds (debug builds verify the
    /// mark).
    pub(super) fn into_proven_result_blocks(mut self) -> ResultBlocks {
        if !self.current.is_empty() {
            self.full.push(std::mem::take(&mut self.current));
        }
        ResultBlocks::from_proven_blocks(self.full)
    }

    /// Convert the blocks into `horsies_core::host::ResultBlocks` (unread,
    /// judged by `ResultBlocks::check_output`).
    pub(super) fn into_result_blocks(mut self) -> ResultBlocks {
        if self.full.is_empty() {
            return ResultBlocks::from_vec(self.current);
        }
        let mut out = ResultBlocks::with_bound(self.bound);
        for block in &mut self.full {
            let _ = out.append(block);
            *block = Vec::new();
        }
        if !self.current.is_empty() {
            let _ = out.append(&self.current);
            self.current = Vec::new();
        }
        out
    }

    /// The bytes as one `Vec<u8>`. Zero copies when only one block exists;
    /// frees each 1 MiB source block as it copies when multiple blocks exist.
    pub(super) fn into_bytes(mut self) -> Vec<u8> {
        if self.full.is_empty() {
            return self.current;
        }
        let mut joined = Vec::with_capacity(self.written);
        for block in &mut self.full {
            joined.extend_from_slice(block);
            *block = Vec::new();
        }
        joined.extend_from_slice(&self.current);
        joined
    }

    /// Copy the blocks directly into a Python `bytes` object without an
    /// intermediate joined `Vec<u8>`, freeing each 1 MiB block immediately
    /// after copying it into the destination slice.
    pub(super) fn into_pybytes<'py>(mut self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let total = self.written;
        PyBytes::new_with(py, total, |dst| {
            let mut offset = 0usize;
            for block in &mut self.full {
                let len = block.len();
                dst[offset..offset + len].copy_from_slice(block);
                offset += len;
                *block = Vec::new();
            }
            let tail_len = self.current.len();
            dst[offset..offset + tail_len].copy_from_slice(&self.current);
            self.current = Vec::new();
            Ok(())
        })
    }

    /// Iterate over all byte slices in order without copying.
    pub(super) fn iter_slices(&self) -> impl Iterator<Item = &[u8]> {
        self.full
            .iter()
            .map(Vec::as_slice)
            .chain(std::iter::once(self.current.as_slice()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bytes_written_across_block_edges_join_in_order() {
        let mut blocks = OutputBlocks::new(usize::MAX);
        let chunk: Vec<u8> = (0..=255u8).cycle().take(BLOCK_BYTES + 7).collect();

        blocks.push(&chunk[..5]).expect("under the bound");
        blocks.push(&chunk[5..]).expect("under the bound");
        blocks.push(&chunk).expect("under the bound");

        assert_eq!(blocks.len(), 2 * chunk.len());
        let joined = blocks.into_bytes();
        assert_eq!(&joined[..chunk.len()], chunk.as_slice());
        assert_eq!(&joined[chunk.len()..], chunk.as_slice());
    }

    #[test]
    fn a_write_past_the_bound_changes_nothing() {
        let mut blocks = OutputBlocks::new(10);
        blocks.push(b"123456").expect("under the bound");

        assert_eq!(blocks.push(b"78901"), Err(OverBound));
        assert_eq!(blocks.len(), 6);

        blocks.push(b"7890").expect("at the bound");
        assert_eq!(blocks.push_byte(b'x'), Err(OverBound));
        assert_eq!(blocks.into_bytes(), b"1234567890");
    }

    #[test]
    fn a_block_never_grows_past_its_bound() {
        let mut blocks = OutputBlocks::new(usize::MAX);
        blocks
            .push(&vec![b'x'; BLOCK_BYTES - 1])
            .expect("under the bound");
        blocks.push(&[b'y'; 3]).expect("under the bound");

        assert!(blocks
            .full
            .iter()
            .all(|block| block.capacity() <= BLOCK_BYTES));
        assert!(blocks.current.capacity() <= BLOCK_BYTES);
    }

    #[test]
    fn single_block_into_bytes_is_zero_copy() {
        let mut blocks = OutputBlocks::new(usize::MAX);
        blocks.push(b"hello world").expect("under the bound");
        let ptr_before = blocks.current.as_ptr();
        let joined = blocks.into_bytes();
        assert_eq!(joined.as_ptr(), ptr_before);
        assert_eq!(joined, b"hello world");
    }
}
