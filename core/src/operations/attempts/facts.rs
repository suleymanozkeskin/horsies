//! The facts that an attempt write carries: the run of the attempt, the
//! number of an output chunk, the chunk, the name of a published value and
//! its bytes.
//!
//! Each type has one constructor that checks its bound. A fact that the host
//! cannot get wrong by the type of its API (a run id, a number) has an error
//! that only the wire boundary meets; a fact that a user gives (a chunk, a
//! name, a value) has an error that is the refusal `InvalidCall`
//! ([`RefusalOf`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::catalog::InvalidCallCode;
use crate::core::defaults::{DEFINITION_NAME_MAX_BYTES, OUTPUT_CHUNK_BYTES_MAXIMUM};
use crate::core::value_codec::{STORED_VALUE_MAXIMUM, VALUE_CODEC_HEADER_LENGTH};
use crate::operations::CallSite;
use crate::refusal::{CallField, Failure, RefusalKind, RefusalOf, TaskRunId, TextHasNul};

/// The most plain bytes of one output chunk, as v9 states. The stored form
/// adds the one byte header of the value codec.
pub const OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM: usize = OUTPUT_CHUNK_BYTES_MAXIMUM;

/// The most plain bytes of one published value: the stored form, with the one
/// byte header, has at most [`STORED_VALUE_MAXIMUM`] bytes.
pub const PUBLISHED_VALUE_PLAIN_BYTES_MAXIMUM: usize =
    STORED_VALUE_MAXIMUM - VALUE_CODEC_HEADER_LENGTH;

/// The id of a retention class: a positive `smallint`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RetentionClassId(i16);

/// Why a number is not a retention class id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a retention class id is at least 1; the given id is {given}")]
pub struct RetentionClassIdRefused {
    pub given: i16,
}

impl RetentionClassId {
    /// The class `id`.
    ///
    /// Errors: [`RetentionClassIdRefused`] for an id below 1.
    pub const fn new(id: i16) -> Result<Self, RetentionClassIdRefused> {
        match id >= 1 {
            true => Ok(Self(id)),
            false => Err(RetentionClassIdRefused { given: id }),
        }
    }

    /// The id as the database stores it.
    pub const fn get(self) -> i16 {
        self.0
    }
}

/// The task run of an attempt and the retention class of that run: what the
/// leaf tables of the run are named by.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AttemptRun {
    pub run: TaskRunId,
    pub retention_class: RetentionClassId,
}

/// The number of an output chunk in its attempt: 1, 2, 3, with no gap. The
/// writer of the attempt numbers its chunks; a call that is repeated after a
/// lost reply carries the same number, and the database keeps the chunk once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OutputSeq(i32);

/// Why a number is not an output chunk number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("an output chunk number is at least 1; the given number is {given}")]
pub struct OutputSeqRefused {
    pub given: i32,
}

impl OutputSeq {
    /// The chunk number `number`.
    ///
    /// Errors: [`OutputSeqRefused`] for a number below 1.
    pub fn new(number: i32) -> Result<Self, OutputSeqRefused> {
        match number >= 1 {
            true => Ok(Self(number)),
            false => Err(OutputSeqRefused { given: number }),
        }
    }

    /// The number as the database stores it.
    pub const fn get(self) -> i32 {
        self.0
    }
}

/// One output chunk: 1 to [`OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM`] bytes of any
/// content. The bytes are never read as text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputChunk(Vec<u8>);

/// Why bytes are not an output chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OutputChunkRefused {
    /// The chunk has no byte.
    #[error("an output chunk has at least 1 byte; the chunk is empty")]
    Empty,
    /// The chunk has more bytes than a chunk holds.
    #[error(
        "an output chunk has at most {OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM} bytes; the chunk has {given}"
    )]
    AboveMaximum { given: usize },
}

impl OutputChunk {
    /// The chunk of `bytes`.
    ///
    /// Errors: [`OutputChunkRefused`] for no byte or more than
    /// [`OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM`] bytes.
    pub fn new(bytes: Vec<u8>) -> Result<Self, OutputChunkRefused> {
        match bytes.len() {
            0 => Err(OutputChunkRefused::Empty),
            given if given > OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM => {
                Err(OutputChunkRefused::AboveMaximum { given })
            }
            _ => Ok(Self(bytes)),
        }
    }

    /// The bytes of the chunk.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// The bytes of the chunk, moved out.
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

/// The name of a published value: 1 to [`DEFINITION_NAME_MAX_BYTES`] bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PublishedValueName(String);

/// Why a text is not the name of a published value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PublishedValueNameRefused {
    /// The name has no byte.
    #[error("the name of a published value has at least 1 byte; the name is empty")]
    Empty,
    /// The name has more bytes than a name holds.
    #[error(
        "the name of a published value has at most {DEFINITION_NAME_MAX_BYTES} bytes; the name has {given}"
    )]
    AboveMaximum { given: usize },
    /// The name has a NUL character.
    #[error(transparent)]
    HasNul(TextHasNul),
}

impl PublishedValueNameRefused {
    /// The `InvalidCall` code of the refusal: `NAME_INVALID` for the length,
    /// `TEXT_HAS_NUL` for a NUL character. Pure.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        match self {
            Self::Empty | Self::AboveMaximum { .. } => InvalidCallCode::NameInvalid,
            Self::HasNul(refused) => refused.invalid_call(),
        }
    }
}

impl PublishedValueName {
    /// The name `text`.
    ///
    /// Errors: [`PublishedValueNameRefused`] for an empty text, a text above
    /// [`DEFINITION_NAME_MAX_BYTES`] bytes, or a text with a NUL character.
    pub fn new(text: String) -> Result<Self, PublishedValueNameRefused> {
        match text.len() {
            0 => Err(PublishedValueNameRefused::Empty),
            given if given > DEFINITION_NAME_MAX_BYTES => {
                Err(PublishedValueNameRefused::AboveMaximum { given })
            }
            _ => match TextHasNul::check(&text) {
                Ok(()) => Ok(Self(text)),
                Err(refused) => Err(PublishedValueNameRefused::HasNul(refused)),
            },
        }
    }

    /// The name text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The plain bytes of a published value: at most
/// [`PUBLISHED_VALUE_PLAIN_BYTES_MAXIMUM`] bytes. The host encoder made them;
/// the core stores them as they are, with the codec of the app.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedBytes(Vec<u8>);

/// Why bytes are not a published value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "a published value has at most {PUBLISHED_VALUE_PLAIN_BYTES_MAXIMUM} bytes; the value has {given}"
)]
pub struct PublishedBytesRefused {
    pub given: usize,
}

impl PublishedBytes {
    /// The value of `bytes`.
    ///
    /// Errors: [`PublishedBytesRefused`] for more than
    /// [`PUBLISHED_VALUE_PLAIN_BYTES_MAXIMUM`] bytes.
    pub fn new(bytes: Vec<u8>) -> Result<Self, PublishedBytesRefused> {
        match bytes.len() > PUBLISHED_VALUE_PLAIN_BYTES_MAXIMUM {
            true => Err(PublishedBytesRefused { given: bytes.len() }),
            false => Ok(Self(bytes)),
        }
    }

    /// The bytes of the value.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// The bytes of the value, moved out.
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

/// The refusal of a call whose argument `field` is refused with `code`.
fn invalid_call(code: InvalidCallCode, field: CallField, detail: &str) -> Failure {
    Failure::refused(RefusalKind::InvalidCall { code, field }, detail)
}

impl RefusalOf for OutputChunkRefused {
    fn failure(self, _site: &CallSite) -> Failure {
        invalid_call(
            InvalidCallCode::ByteSizeOutOfRange,
            CallField::Chunk,
            &self.to_string(),
        )
    }
}

impl RefusalOf for PublishedValueNameRefused {
    fn failure(self, _site: &CallSite) -> Failure {
        invalid_call(self.invalid_call(), CallField::Published, &self.to_string())
    }
}

impl RefusalOf for PublishedBytesRefused {
    fn failure(self, _site: &CallSite) -> Failure {
        invalid_call(
            InvalidCallCode::ValueTooLarge,
            CallField::Value,
            &self.to_string(),
        )
    }
}
