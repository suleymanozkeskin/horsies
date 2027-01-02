//! The output of a task body as an append-only sequence of blocks, bounded by
//! the most bytes of a value in an ok result envelope.
//!
//! A task body of a client writes its result text into [`ResultBlocks`]. The
//! child host wraps the blocks in the result envelope and writes them to the
//! parent in order, so no byte of the text is copied after it was appended.

use std::io::{self, Read};
use std::ops::Range;

use crate::catalog::BuiltInCode;
use crate::core::bounded_values::MAX_BODY_BYTES;
use crate::core::codec::{
    check_json_bytes_with, check_json_reader_with, check_user_value_text,
    task_result_to_json_string, JsonText, ReaderCheckError, StrictJsonError, TextRule,
    UserValueRefused, MAX_VALUE_JSON_DEPTH,
};
use crate::core::task::error::TaskError;
use crate::core::task::result::TaskResult;

/// The size of a block: a block is full at this many bytes, and the next
/// append starts a new block. A full block is never written again.
pub const RESULT_BLOCK_BYTES: usize = 1 << 20;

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

/// The key of the over-bound error data that holds what the end refused:
/// [`REFUSED_OUTCOME_VALUE`] or [`REFUSED_OUTCOME_ERROR`].
pub const REFUSED_OUTCOME_KEY: &str = "refused_outcome";

/// The key of the over-bound error data that holds the stored code of the
/// refused error. Present only when [`REFUSED_OUTCOME_KEY`] is
/// [`REFUSED_OUTCOME_ERROR`].
pub const REFUSED_ERROR_CODE_KEY: &str = "refused_error_code";

/// The value of [`REFUSED_OUTCOME_KEY`] for an ok value above the bound.
pub const REFUSED_OUTCOME_VALUE: &str = "value";

/// The value of [`REFUSED_OUTCOME_KEY`] for an error envelope above the bound.
pub const REFUSED_OUTCOME_ERROR: &str = "error";

/// The least bound of a stored result envelope, in bytes: 2 MiB. It holds
/// the largest error envelope that the library writes from a cut exception
/// record (the exception text, the traceback, the exception type name and
/// the function name) under the cuts of [`MAX_EXCEPTION_TEXT_BYTES`] and
/// [`MAX_TRACEBACK_BYTES`]. The worst case
/// is each text at its cut, each byte a control character that JSON writes
/// as `\u00XX` (6 bytes), and the longest task name (255 characters):
/// - Python: 192 KiB of cut text, about 1.13 MiB;
/// - TypeScript: 160 KiB, about 0.94 MiB;
/// - Rust: 112 KiB, about 0.66 MiB.
///
/// The next power of two in MiB is 2 MiB. Each client has a test that builds
/// its worst envelope and asserts that it fits.
///
/// It does not hold a library error whose text carries a validation summary
/// (the failing fields of a validated value, as in `RETURN_TYPE_MISMATCH`):
/// the field locations and the validator texts of the summary are not cut.
/// Such an error above the bound is stored as the over-bound error, and its
/// code stays in [`REFUSED_ERROR_CODE_KEY`].
pub const MIN_STORED_SIZE: u64 = 2 * 1024 * 1024;

// The bounds of the cuts, for the links of the doc comment above.
#[cfg(doc)]
use crate::core::task::exception_text::{MAX_EXCEPTION_TEXT_BYTES, MAX_TRACEBACK_BYTES};

/// What the over-bound end refused: an ok value, or an error envelope with
/// its code. A reader of the stored error tells a value over the bound from
/// an error over the bound. The retry rule reads the stored code of the
/// over-bound error, not this one, so a run with this error is not retried
/// for the refused code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefusedOutcome {
    /// An ok value above the bound.
    Value,
    /// An error envelope above the bound. `code` is the text of the stored
    /// code of the refused error: a built-in name, or a custom code.
    Error { code: String },
}

/// The message of the over-bound error of a result: it names
/// [`MAX_RESULT_VALUE_BYTES`]. Pure.
pub fn result_over_bound_message() -> String {
    format!("the result is above the {MAX_RESULT_VALUE_BYTES} byte bound")
}

/// The task error of a result above [`MAX_RESULT_VALUE_BYTES`]:
/// `RESULT_TOO_LARGE` with [`result_over_bound_message`], and `data`
/// with the `task_name`, `result_bytes_above` ([`MAX_RESULT_VALUE_BYTES`], a
/// lower bound of the size of the result, not its size), `refused_outcome`,
/// and `refused_error_code` for a refused error only. The one writer of its
/// message and data. Pure.
pub fn result_over_bound_error(task_name: &str, refused: &RefusedOutcome) -> TaskError {
    let mut error =
        TaskError::from_built_in_code(BuiltInCode::ResultTooLarge, result_over_bound_message());
    let mut data = serde_json::Map::new();
    let _no_earlier_name = data.insert(
        RESULT_OVER_BOUND_TASK_NAME_KEY.to_owned(),
        serde_json::Value::from(task_name),
    );
    let _no_earlier_bound = data.insert(
        RESULT_OVER_BOUND_BYTES_KEY.to_owned(),
        serde_json::Value::from(MAX_RESULT_VALUE_BYTES),
    );
    match refused {
        RefusedOutcome::Value => {
            let _no_earlier_outcome = data.insert(
                REFUSED_OUTCOME_KEY.to_owned(),
                serde_json::Value::from(REFUSED_OUTCOME_VALUE),
            );
        }
        RefusedOutcome::Error { code } => {
            let _no_earlier_outcome = data.insert(
                REFUSED_OUTCOME_KEY.to_owned(),
                serde_json::Value::from(REFUSED_OUTCOME_ERROR),
            );
            let _no_earlier_code = data.insert(
                REFUSED_ERROR_CODE_KEY.to_owned(),
                serde_json::Value::from(code.as_str()),
            );
        }
    }
    error.data = Some(JsonText::of_engine_value(&serde_json::Value::Object(data)));
    error
}

/// The text of the stored envelope of a result of task `task_name` above
/// [`MAX_RESULT_VALUE_BYTES`]: the text that the child host stores for it,
/// and the text that a client that frames its own result (the Python child)
/// sends for it. `refused` says what was refused. Nothing else that a client
/// gives changes the text or the number. Pure.
pub fn result_over_bound_envelope_text(task_name: &str, refused: &RefusedOutcome) -> String {
    // The codec's encoder writes each float of `data` as Python's
    // `json.dumps` does.
    task_result_to_json_string(&TaskResult::<serde_json::Value>::Err(
        result_over_bound_error(task_name, refused),
    ))
    .expect("a task error holds only JSON values, so its envelope encodes")
}

/// The output would pass the bound of its blocks. It carries no number: the
/// child host writes the run's `RESULT_TOO_LARGE` with its own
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

/// What is known of the bytes of result blocks.
#[derive(Debug, Clone, PartialEq, Eq)]
enum OutputProof {
    /// The blocks hold a [`JsonText`], with this verdict of the rules of a
    /// user value.
    Judged(Result<(), UserValueRefused>),
    /// Nobody has read the bytes yet.
    NotRead,
}

/// Why the output of a body is not stored.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OutputRefused {
    /// The bytes break a rule of the text of a user value.
    #[error(transparent)]
    Text(StrictJsonError),
    /// The checked text breaks a rule of a user value.
    #[error(transparent)]
    Value(UserValueRefused),
}

impl OutputRefused {
    /// Where the fault of the output is. Pure.
    pub const fn fault(&self) -> OutputFault {
        match self {
            Self::Text(refused) => OutputFault::of_text(refused),
            Self::Value(_) => OutputFault::BreaksAValueRule,
        }
    }
}

/// Where the fault of a refused output is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputFault {
    /// The text is no JSON. Its writer has the fault, and the value of the body
    /// can be good.
    NotJson,
    /// The text is JSON, and its value breaks a rule of a stored value.
    BreaksAValueRule,
}

impl OutputFault {
    /// The fault of a text that the rule of a user value refused. Pure.
    pub const fn of_text(refused: &StrictJsonError) -> Self {
        match refused {
            StrictJsonError::Empty
            | StrictJsonError::NotUtf8 { .. }
            | StrictJsonError::Syntax { .. } => Self::NotJson,
            StrictJsonError::NonStandardConstant { .. }
            | StrictJsonError::IntegerTooLong { .. }
            | StrictJsonError::NonFiniteFloat { .. }
            | StrictJsonError::LoneSurrogate { .. }
            | StrictJsonError::TooDeep { .. }
            | StrictJsonError::EngineKey { .. }
            | StrictJsonError::DuplicateKey { .. } => Self::BreaksAValueRule,
        }
    }
}

/// The bytes of one JSON value, in blocks. Appended to, never changed.
#[derive(Debug)]
pub struct ResultBlocks {
    blocks: Vec<Vec<u8>>,
    len: usize,
    bound: usize,
    proof: OutputProof,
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
            proof: OutputProof::NotRead,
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
            proof: OutputProof::NotRead,
        }
    }

    /// The block of the checked text `text`, which owns its bytes. No byte is
    /// copied, and [`Self::check_output`] reads none. The child host checks
    /// the length, as for [`Self::from_vec`].
    pub fn of_text(text: JsonText) -> Self {
        Self {
            proof: OutputProof::Judged(check_user_value_text(&text, MAX_VALUE_JSON_DEPTH)),
            ..Self::from_vec(text.into_bytes())
        }
    }

    /// The blocks `blocks` of an output that a writer of another crate proved
    /// while it wrote it: together they are one strict JSON text that keeps
    /// the rules of a user value ([`TextRule::UserValue`]). No byte is copied,
    /// and [`Self::check_output`] reads none. The child host checks the
    /// length, as for [`Self::from_vec`].
    ///
    /// The mark serves inside the process that wrote the blocks: a reader of
    /// their frame checks the bytes itself.
    ///
    /// Panics: in a build with debug assertions, for blocks that break the
    /// rule, a defect of their writer.
    #[doc(hidden)]
    pub fn from_proven_blocks(blocks: Vec<Vec<u8>>) -> Self {
        let unread = Self {
            len: blocks.iter().map(Vec::len).sum(),
            blocks,
            bound: result_value_bound(),
            proof: OutputProof::NotRead,
        };
        debug_assert_eq!(
            unread.check_output(),
            Ok(()),
            "the writer proved the output"
        );
        Self {
            proof: OutputProof::Judged(Ok(())),
            ..unread
        }
    }

    /// The number of bytes in the blocks.
    pub fn len(&self) -> usize {
        self.len
    }

    /// The bytes that [`Self::check_output`] reads: none for a judged text.
    pub fn unread_len(&self) -> usize {
        match self.proof {
            OutputProof::Judged(_) => 0,
            OutputProof::NotRead => self.len,
        }
    }

    /// Whether the blocks hold no byte.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Whether the bytes are above [`MAX_RESULT_VALUE_BYTES`], the bound of
    /// the child host, whatever the bound of these blocks. Reads no byte.
    pub fn is_above_the_result_bound(&self) -> bool {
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
        self.proof = OutputProof::NotRead;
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
    #[cfg(any(test, feature = "test-support"))]
    pub fn block_capacity(&self, index: usize) -> Option<usize> {
        self.blocks.get(index).map(Vec::capacity)
    }

    /// Judge the bytes as the output of a body, by the rules that every client's
    /// output has: one strict JSON text of a user value. Reads the blocks once
    /// and copies none; the blocks of a checked text are not read.
    pub fn check_output(&self) -> Result<(), OutputRefused> {
        match (&self.proof, self.blocks.as_slice()) {
            (OutputProof::Judged(verdict), _) => verdict.clone().map_err(OutputRefused::Value),
            (OutputProof::NotRead, [only]) => {
                check_json_bytes_with(only, TextRule::UserValue).map_err(OutputRefused::Text)
            }
            (OutputProof::NotRead, blocks) => {
                let reader = BlocksReader {
                    blocks,
                    block: 0,
                    at: 0,
                };
                match check_json_reader_with(reader, TextRule::UserValue) {
                    Ok(()) => Ok(()),
                    Err(ReaderCheckError::Refused(refused)) => Err(OutputRefused::Text(refused)),
                    Err(ReaderCheckError::Read(error)) => {
                        unreachable!("a read of blocks in memory does not fail: {error}")
                    }
                }
            }
        }
    }

    /// Where the value lies in the bytes: they without the white space
    /// before and after it. Reads only that white space.
    pub fn value_range(&self) -> Range<usize> {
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
