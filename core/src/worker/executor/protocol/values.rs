//! Bounded values that frames carry. Each type is built only through its
//! checked constructor, so a frame value is always inside its bound.

use std::sync::Arc;

use crate::core::task::error::TaskError;
use crate::core::task::result::{read_task_result_text, TaskResultText};
use crate::core::value_codec::PlainStoredValue;

pub use crate::host::child_start::MemoryLimit;
pub use crate::host::running_body::bounded_values::{BoundedCount, BoundedText, TextOverBound};
pub use crate::host::running_body::reported_work::{
    BlockedWhere, DispatchNumber, LeftoverName, LoopHoldsTasks, NameCountMismatch, RssMb,
    RssReading, StuckWork, StuckWorkInvalid,
};

use super::bounds::{
    MAX_BOOT_DETAIL_CHARS, MAX_BOOT_ERROR_NAME_CHARS, MAX_FAILURE_DETAIL_CHARS,
    MAX_HANDLER_NAME_CHARS, MAX_PRELOAD_REASON_CHARS, MAX_REFUSAL_REASON_CHARS,
};

/// The exception type name of a boot failure.
pub type BootErrorName = BoundedText<MAX_BOOT_ERROR_NAME_CHARS>;
/// The exception text of a boot failure.
pub type BootDetail = BoundedText<MAX_BOOT_DETAIL_CHARS>;
/// The detail of a worker-level failure in a child.
pub type FailureDetail = BoundedText<MAX_FAILURE_DETAIL_CHARS>;
/// The reason of a fork failure or a preload refusal.
pub type PreloadReason = BoundedText<MAX_PRELOAD_REASON_CHARS>;
/// The reason of a refusal of stored options.
pub type RefusalReason = BoundedText<MAX_REFUSAL_REASON_CHARS>;
/// The name of an event handler, at most [`MAX_HANDLER_NAME_CHARS`]
/// characters. A `handler_stats` frame refuses an empty name.
pub type HandlerName = BoundedText<MAX_HANDLER_NAME_CHARS>;

/// The largest process id a frame carries: the largest `pid_t`.
const MAX_PROCESS_ID: u32 = i32::MAX as u32;

/// The id of a live process, from 1 to the largest `pid_t`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ProcessId(u32);

impl ProcessId {
    pub fn new(pid: u32) -> Option<Self> {
        match (1..=MAX_PROCESS_ID).contains(&pid) {
            true => Some(Self(pid)),
            false => None,
        }
    }

    pub fn get(self) -> u32 {
        self.0
    }

    /// The id as a `pid_t`. Lossless: the id is at most `i32::MAX`.
    pub fn as_pid_t(self) -> i32 {
        // MAX_PROCESS_ID is i32::MAX, so the value fits.
        self.0 as i32
    }
}

/// The task input: the text of the one `input` JSON value. The child
/// decodes it with the task's declared input type. For a hook task run
/// (origins 5 and 6) it is the end hook input text, which the task's declared
/// input type (`RunEndHookInput`, `StepEndHookInput`) reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskInputText(String);

impl TaskInputText {
    pub fn new(text: String) -> Self {
        Self(text)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

/// The stored form of a value that a frame holds without owning it, as a
/// sequence of blocks: the holder keeps them alive and unchanged for as long
/// as the holder lives, so the frame writer copies nothing of the value. The
/// blocks, taken in order, are the plain stored form of the value
/// ([`PlainStoredValue`]): the header byte, then the JSON text. A block may
/// end inside a character.
///
/// Drop locality: a holder that needs a lock (the GIL of Python) to release
/// its blocks must be dropped by a thread that holds that lock. A frame that
/// holds an `Arc` of the holder is therefore dropped on such a thread, and
/// is not cloned to a thread that does not.
pub trait HeldValue: Send + Sync {
    /// The number of blocks. The same at every call.
    fn block_count(&self) -> usize;

    /// Block `index`, counted from 0: `None` from `block_count` on. The same
    /// bytes at every call.
    fn block(&self, index: usize) -> Option<&[u8]>;
}

/// The value of a task that completed, as the body of its frame. One that
/// was read from a frame is the text of a user value: the read of the frame
/// refuses every other text.
#[derive(Clone)]
pub enum ReportedValue {
    /// Read from a frame.
    Owned(PlainStoredValue),
    /// Held in a child, which writes it to its frame.
    Held(Arc<dyn HeldValue>),
}

impl ReportedValue {
    /// The number of blocks: one for an owned value.
    pub fn block_count(&self) -> usize {
        match self {
            Self::Owned(_) => 1,
            Self::Held(holder) => holder.block_count(),
        }
    }

    /// Block `index`, counted from 0; `None` from `block_count` on.
    pub fn block(&self, index: usize) -> Option<&[u8]> {
        match self {
            Self::Owned(value) => (index == 0).then_some(value.stored()),
            Self::Held(holder) => holder.block(index),
        }
    }

    /// The blocks, in order.
    pub fn blocks(&self) -> impl Iterator<Item = &[u8]> {
        (0..self.block_count()).filter_map(|index| self.block(index))
    }

    /// The length of the stored form in bytes. Reads no block's bytes.
    pub fn byte_len(&self) -> usize {
        self.blocks().map(<[u8]>::len).sum()
    }

    /// The value in one buffer. Copies nothing of an owned value, and the
    /// blocks of a held one once.
    ///
    /// # Panics
    ///
    /// When the blocks of a holder start with another byte than the plain
    /// header, which breaks the contract of [`HeldValue`].
    pub fn into_stored(self) -> PlainStoredValue {
        match self {
            Self::Owned(value) => value,
            Self::Held(_) => {
                let mut joined = Vec::with_capacity(self.byte_len());
                for block in self.blocks() {
                    joined.extend_from_slice(block);
                }
                PlainStoredValue::of_stored(joined)
                    .expect("the blocks of a held value are its plain stored form")
            }
        }
    }
}

impl std::fmt::Debug for ReportedValue {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Owned(value) => formatter.debug_tuple("Owned").field(value).finish(),
            Self::Held(holder) => formatter
                .debug_struct("Held")
                .field("blocks", &holder.block_count())
                .field("bytes", &self.byte_len())
                .finish(),
        }
    }
}

impl PartialEq for ReportedValue {
    fn eq(&self, other: &Self) -> bool {
        self.byte_len() == other.byte_len()
            && self
                .blocks()
                .flatten()
                .zip(other.blocks().flatten())
                .all(|(left, right)| left == right)
    }
}

impl Eq for ReportedValue {}

/// The error of a task that failed, as the text of the result envelope that
/// carries it in the body of its frame. The child writes that text, and only the
/// parent reads the error in it.
#[derive(Debug, Clone)]
pub enum ReportedError {
    /// Written in a child.
    Written { envelope: String },
    /// Read from a frame.
    Read {
        envelope: String,
        error: Box<TaskError>,
    },
}

impl ReportedError {
    /// The error that the child wrote as `envelope`.
    pub fn written(envelope: String) -> Self {
        Self::Written { envelope }
    }

    /// The error in `envelope`, the body of a frame.
    ///
    /// Errors: why `envelope` is not the result envelope of an error. Pure.
    pub fn read(envelope: String) -> Result<Self, String> {
        match read_task_result_text(&envelope) {
            Ok(TaskResultText::Err(error)) => {
                let error = Box::new(error);
                Ok(Self::Read { envelope, error })
            }
            Ok(TaskResultText::Ok(_)) => Err("its envelope holds a value".to_owned()),
            Err(refused) => Err(refused.to_string()),
        }
    }

    pub fn envelope(&self) -> &str {
        match self {
            Self::Written { envelope } | Self::Read { envelope, .. } => envelope,
        }
    }

    /// The error. One that was read from a frame is not read again.
    ///
    /// # Panics
    ///
    /// When a child wrote a text that is not the envelope of an error, a defect
    /// of its writer.
    pub fn into_error(self) -> TaskError {
        match self {
            Self::Read { error, .. } => *error,
            Self::Written { envelope } => match read_task_result_text(&envelope) {
                Ok(TaskResultText::Err(error)) => error,
                other => panic!("the child wrote an error envelope that reads as {other:?}"),
            },
        }
    }
}

/// Two errors are equal when their envelopes are the same text.
impl PartialEq for ReportedError {
    fn eq(&self, other: &Self) -> bool {
        self.envelope() == other.envelope()
    }
}

impl Eq for ReportedError {}

/// What a task produced. The metadata of the frame names the variant, and
/// the body holds its bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReportedResult {
    /// The task completed with this value.
    Value(ReportedValue),
    Error(ReportedError),
}

impl ReportedResult {
    /// The length of the frame body in bytes. Reads no byte of it.
    pub fn byte_len(&self) -> usize {
        match self {
            Self::Value(value) => value.byte_len(),
            Self::Error(error) => error.envelope().len(),
        }
    }
}

#[cfg(test)]
impl ReportedResult {
    /// The result whose envelope text is `envelope`, as a child reports it.
    pub(crate) fn of_envelope_text(envelope: impl AsRef<str>) -> Self {
        let envelope = envelope.as_ref();
        match read_task_result_text(envelope).expect("the result envelope of a test") {
            TaskResultText::Ok(value) => Self::value(value.as_bytes()),
            TaskResultText::Err(error) => Self::Error(ReportedError::Read {
                envelope: envelope.to_owned(),
                error: Box::new(error),
            }),
        }
    }

    /// The value whose text is `plain`, unchecked.
    pub(crate) fn value(plain: &[u8]) -> Self {
        Self::Value(ReportedValue::Owned(PlainStoredValue::of_plain(plain)))
    }

    /// The text of the result envelope that a reader builds for this result.
    pub(crate) fn to_envelope_text(&self) -> String {
        match self {
            Self::Error(error) => error.envelope().to_owned(),
            Self::Value(value) => {
                let stored = value.clone().into_stored();
                let text = std::str::from_utf8(stored.plain()).expect("a JSON text is UTF-8");
                format!(r#"{{"__h_task_result__":true,"ok":{text},"err":null}}"#)
            }
        }
    }
}
