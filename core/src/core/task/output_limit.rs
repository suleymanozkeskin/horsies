//! How much live output one attempt of a task may store.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};

/// What each stored chunk counts besides its bytes: the row without its data and its entry in the
/// primary key. By the page layout of PostgreSQL a chunk of one byte takes 76 bytes in the table
/// (4 line pointer, 24 header, 42 columns, 1 length, 1 byte, rounded up to 8) and 36 in the index
/// (4 line pointer, 8 header, 24 key). So many small chunks reach the limit as few large ones do.
pub const OUTPUT_CHUNK_ROW_BYTES: u64 = 112;

/// The limit of a task that declares none. PostgreSQL stores at most 1 GB in one field, so an
/// attempt stores no more output than one value could hold.
pub const DEFAULT_OUTPUT_LIMIT_BYTES: NonZeroU64 = NonZeroU64::new(1_073_741_824).unwrap();

/// The greatest limit that a task can declare: the width of the stored byte count (`bigint`).
/// A task that wants more declares [`OutputLimit::NoLimit`].
pub const OUTPUT_LIMIT_MAXIMUM_BYTES: u64 = i64::MAX.unsigned_abs();

/// The text of [`OutputLimit::NoLimit`] in the stored options of a task.
pub(crate) const NO_OUTPUT_LIMIT_TEXT: &str = "NO_LIMIT";

/// The most live output that one attempt stores: its chunks, each with [`OUTPUT_CHUNK_ROW_BYTES`].
/// The chunk that would pass the limit is not stored; the end marker takes its place.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutputLimit {
    /// From 1 to [`OUTPUT_LIMIT_MAXIMUM_BYTES`].
    Bytes(NonZeroU64),
    /// The task declares that its output has no limit. The end marker then comes only before the
    /// chunk number runs out.
    NoLimit,
}

impl OutputLimit {
    /// The limit of a task that declares none.
    pub const OF_NO_DECLARATION: Self = Self::Bytes(DEFAULT_OUTPUT_LIMIT_BYTES);

    /// The limit for the statement that appends a chunk. The stored total stays far below the width
    /// of `bigint`: at most 2,147,483,646 chunks of 64 KiB, about 1.4e14 bytes.
    pub(crate) fn stored_bytes(self) -> i64 {
        match self {
            Self::Bytes(bytes) => i64::try_from(bytes.get()).unwrap_or(i64::MAX),
            Self::NoLimit => i64::MAX,
        }
    }
}

/// The output limit in the options of a task.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskOutputLimit {
    /// The task declares none: [`OutputLimit::OF_NO_DECLARATION`] holds for its attempts.
    #[default]
    NotDeclared,
    Declared(OutputLimit),
}

impl TaskOutputLimit {
    /// The member `output_limit` of the stored options, which `read_stored_options` reads: a number
    /// of bytes, [`NO_OUTPUT_LIMIT_TEXT`], or no member for a task that declares none. Pure.
    pub(crate) fn stored(self) -> Option<StoredOutputLimit> {
        match self {
            Self::NotDeclared => None,
            Self::Declared(OutputLimit::Bytes(bytes)) => Some(StoredOutputLimit::Bytes(bytes)),
            Self::Declared(OutputLimit::NoLimit) => {
                Some(StoredOutputLimit::NoLimit(NO_OUTPUT_LIMIT_TEXT))
            }
        }
    }
}

/// A declared output limit as the stored options hold it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub(crate) enum StoredOutputLimit {
    Bytes(NonZeroU64),
    NoLimit(&'static str),
}
