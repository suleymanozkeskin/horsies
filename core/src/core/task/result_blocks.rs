//! The output of a task body as an append-only sequence of blocks, bounded by
//! the most bytes of a value in an ok result envelope.
//!
//! A task body of a client writes its result text into [`ResultBlocks`]. The
//! child host wraps the blocks in the result envelope and writes them to the
//! parent in order, so no byte of the text is copied after it was appended.

use std::io::{self, Read};
use std::ops::Range;

use serde::de::IgnoredAny;
use serde::Deserialize;

use crate::core::codec::{task_result_to_json_string, JsonText};
use crate::core::task::error::{OperationalCode, TaskError};
use crate::core::task::result::TaskResult;
use crate::worker::executor::protocol::MAX_BODY_BYTES;

/// The size of a block: a block is full at this many bytes, and the next
/// append starts a new block. A full block is never written again.
pub(crate) const RESULT_BLOCK_BYTES: usize = 1 << 20;

/// The text of an ok result envelope before the value.
pub(crate) const OK_ENVELOPE_PREFIX: &[u8] = br#"{"__h_task_result__":true,"ok":"#;

/// The text of an ok result envelope after the value.
pub(crate) const OK_ENVELOPE_SUFFIX: &[u8] = br#","err":null}"#;

/// The most bytes of the value text of an ok result: the bound of a frame
/// body less the ok envelope around the value (43 bytes). A value text above
/// it ends the run with the over-bound error, which names this bound.
pub const MAX_RESULT_VALUE_BYTES: u64 =
    MAX_BODY_BYTES - (OK_ENVELOPE_PREFIX.len() + OK_ENVELOPE_SUFFIX.len()) as u64;

/// The key of the over-bound error data that holds the name of the task.
pub const RESULT_OVER_BOUND_TASK_NAME_KEY: &str = "task_name";

/// The key of the over-bound error data that holds the bound that the value
/// text is above ([`MAX_RESULT_VALUE_BYTES`]): a lower bound of its size, not
/// its size.
pub const RESULT_OVER_BOUND_BYTES_KEY: &str = "result_bytes_above";

/// The message of the over-bound error of a result: it names
/// [`MAX_RESULT_VALUE_BYTES`]. Pure.
pub fn result_over_bound_message() -> String {
    format!("the result is above the {MAX_RESULT_VALUE_BYTES} byte bound")
}

/// The task error of a result above [`MAX_RESULT_VALUE_BYTES`]:
/// `WORKER_SERIALIZATION_ERROR` with [`result_over_bound_message`], and `data`
/// with the `task_name` and `result_bytes_above` ([`MAX_RESULT_VALUE_BYTES`], a
/// lower bound of the size of the result, not its size). The one writer of
/// its message and data. Pure.
fn result_over_bound_error(task_name: &str) -> TaskError {
    let mut error = TaskError::built_in(
        OperationalCode::WorkerSerializationError,
        result_over_bound_message(),
    );
    let mut data = serde_json::Map::new();
    let _no_earlier_name = data.insert(
        RESULT_OVER_BOUND_TASK_NAME_KEY.to_owned(),
        serde_json::Value::from(task_name),
    );
    let _no_earlier_bound = data.insert(
        RESULT_OVER_BOUND_BYTES_KEY.to_owned(),
        serde_json::Value::from(MAX_RESULT_VALUE_BYTES),
    );
    error.data = Some(JsonText::of_engine_value(&serde_json::Value::Object(data)));
    error
}

/// The text of the stored envelope of a result of task `task_name` above
/// [`MAX_RESULT_VALUE_BYTES`]: the text that the child host stores for it,
/// and the text that a client that frames its own result (the Python child)
/// sends for it. Nothing that a client gives changes the text or the number.
/// Pure.
pub fn result_over_bound_envelope_text(task_name: &str) -> String {
    // The codec's encoder writes each float of `data` as Python's
    // `json.dumps` does.
    task_result_to_json_string(&TaskResult::<serde_json::Value>::Err(
        result_over_bound_error(task_name),
    ))
    .expect("a task error holds only JSON values, so its envelope encodes")
}

/// The output would pass the bound of its blocks. It carries no number: the
/// child host writes the run's `WORKER_SERIALIZATION_ERROR` with its own
/// bound, [`MAX_RESULT_VALUE_BYTES`], so the bound of a client's blocks
/// cannot change what is stored. Only an append of [`ResultBlocks`] makes
/// one; a client passes it on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the output is above the bound of its result blocks")]
pub struct ResultOverBound {
    _made_by_an_append: (),
}

/// The bound of the blocks of a result: [`MAX_RESULT_VALUE_BYTES`] as a
/// `usize`. Pure.
fn result_value_bound() -> usize {
    usize::try_from(MAX_RESULT_VALUE_BYTES).unwrap_or(usize::MAX)
}

/// The bytes of one JSON value, in blocks. Appended to, never changed.
#[derive(Debug)]
pub struct ResultBlocks {
    blocks: Vec<Vec<u8>>,
    len: usize,
    bound: usize,
}

impl ResultBlocks {
    /// No byte yet; bounded by [`MAX_RESULT_VALUE_BYTES`].
    pub fn new() -> Self {
        Self::with_bound(result_value_bound())
    }

    /// No byte yet; at most `bound` bytes. The child host checks
    /// [`MAX_RESULT_VALUE_BYTES`] itself and reports that bound, so `bound`
    /// changes only where an append is refused. Tests of the clients use a
    /// small bound (a test of another crate has no other way to reach the
    /// refusal), and the Rust client's check of a send input uses
    /// `usize::MAX`.
    #[doc(hidden)]
    pub fn with_bound(bound: usize) -> Self {
        Self {
            blocks: Vec::new(),
            len: 0,
            bound,
        }
    }

    /// The blocks of the bytes `bytes`: one block, which owns them. No byte is
    /// copied. The child host checks the length against
    /// [`MAX_RESULT_VALUE_BYTES`] before it reads a byte.
    pub fn from_vec(bytes: Vec<u8>) -> Self {
        let len = bytes.len();
        Self {
            blocks: vec![bytes],
            len,
            bound: result_value_bound(),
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

    /// Whether the bytes are above [`MAX_RESULT_VALUE_BYTES`], the bound of
    /// the child host, whatever the bound of these blocks. Reads no byte.
    pub(crate) fn is_above_the_result_bound(&self) -> bool {
        match u64::try_from(self.len) {
            Ok(len) => len > MAX_RESULT_VALUE_BYTES,
            Err(_beyond_u64) => true,
        }
    }

    /// Append `bytes`: they fill the last block up to [`RESULT_BLOCK_BYTES`],
    /// then new blocks. A block that is full never grows. Nothing is
    /// appended when the result would pass the bound.
    pub fn append(&mut self, mut bytes: &[u8]) -> Result<(), ResultOverBound> {
        let total = self.len.checked_add(bytes.len());
        match total {
            Some(total) if total <= self.bound => {}
            Some(_) | None => {
                return Err(ResultOverBound {
                    _made_by_an_append: (),
                })
            }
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
