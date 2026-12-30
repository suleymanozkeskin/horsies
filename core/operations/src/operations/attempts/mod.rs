//! The operations of a running attempt: the calls that a task body makes
//! through its attempt.
//!
//! - [`WriteOutput`]: one live output chunk.
//! - [`PublishFromAttempt`]: the latest value of a declared name.
//! - [`ReadPublishedFromAttempt`]: that value, read back.
//!
//! Each is a [`NoWaitOperation`](crate::operations::NoWaitOperation) and runs
//! through [`AttemptHandle::run`](perennial_core::client::AttemptHandle::run). The
//! origin of the call is the fence of the attempt: a queued attempt is fenced by
//! its claim, an inline step by its wake-up. The transport (in this process,
//! or relayed by the worker parent) is the handle's, not the operation's.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod convert;
pub mod facts;
pub mod publish;
pub mod read_published;
mod refusals;
mod scope;
pub mod write_output;

#[cfg(any(test, feature = "test-support"))]
pub mod tests;

pub use facts::{
    AttemptRun, OutputChunk, OutputChunkRefused, PublishedBytes, PublishedBytesRefused,
    PublishedValueName, PublishedValueNameRefused, RetentionClassId, RetentionClassIdRefused,
    OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM, PUBLISHED_VALUE_PLAIN_BYTES_MAXIMUM,
};
pub use publish::PublishFromAttempt;
pub use read_published::{PublishedRead, ReadPublishedFromAttempt};
pub use write_output::WriteOutput;
