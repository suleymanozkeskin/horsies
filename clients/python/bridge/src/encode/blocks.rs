//! The output of the encoder: a list of blocks of at most `BLOCK_BYTES`
//! each, with a bound on the total.
//!
//! A block never grows past its bound and a full block never moves, so the
//! output has no copy by doubling and no join: the bytes written stay where
//! they were written, and the frame writer writes the blocks in order.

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

    /// The bytes written.
    pub(super) fn len(&self) -> usize {
        self.written
    }

    /// Append `bytes`. Returns `OverBound`, with nothing written, when the
    /// total would pass the bound.
    pub(super) fn push(&mut self, bytes: &[u8]) -> Result<(), OverBound> {
        match self.written.checked_add(bytes.len()) {
            Some(total) if total <= self.bound => {}
            Some(_) | None => return Err(OverBound),
        }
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
        self.written += bytes.len();
        Ok(())
    }

    /// Append one byte.
    pub(super) fn push_byte(&mut self, byte: u8) -> Result<(), OverBound> {
        self.push(&[byte])
    }

    /// Make room in the current block for `extra` more bytes: its capacity
    /// grows to the next power of two, and never past `BLOCK_BYTES`.
    fn reserve_for(&mut self, extra: usize) {
        let needed = self.current.len() + extra;
        if needed > self.current.capacity() {
            let target = needed.next_power_of_two().min(BLOCK_BYTES);
            self.current.reserve_exact(target - self.current.len());
        }
    }

    /// The blocks, in order, with no empty block. Their bytes in order are the
    /// bytes written.
    pub(super) fn into_blocks(self) -> Vec<Vec<u8>> {
        let mut blocks = self.full;
        if !self.current.is_empty() {
            blocks.push(self.current);
        }
        blocks
    }

    /// The bytes as one buffer of their exact size: a copy, for tests.
    #[cfg(test)]
    pub(super) fn into_bytes(self) -> Vec<u8> {
        let mut joined = Vec::with_capacity(self.written);
        for block in self.full {
            joined.extend_from_slice(&block);
        }
        joined.extend_from_slice(&self.current);
        joined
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
        assert_eq!(blocks.into_bytes(), b"1234567890");
    }

    #[test]
    fn the_blocks_hold_the_bytes_in_order_with_none_empty() {
        let mut blocks = OutputBlocks::new(usize::MAX);
        let chunk: Vec<u8> = (0..=255u8).cycle().take(BLOCK_BYTES + 7).collect();
        blocks.push(&chunk).expect("under the bound");

        let held = blocks.into_blocks();

        assert_eq!(held.len(), 2);
        assert!(held.iter().all(|block| !block.is_empty()));
        assert_eq!(held.concat(), chunk);
        assert!(OutputBlocks::new(1).into_blocks().is_empty());
    }

    #[test]
    fn a_block_never_grows_past_its_bound() {
        let mut blocks = OutputBlocks::new(usize::MAX);
        blocks
            .push(&vec![b'x'; BLOCK_BYTES - 1])
            .expect("under the bound");
        blocks.push(&vec![b'y'; 3]).expect("under the bound");

        assert!(blocks
            .full
            .iter()
            .all(|block| block.capacity() <= BLOCK_BYTES));
        assert!(blocks.current.capacity() <= BLOCK_BYTES);
    }
}
