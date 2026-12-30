//! The stored input of a hook run of a step whose start was refused.
//!
//! A step with a full run limit, a passed deadline, a child past the tree depth or
//! an input above its limit ends as failed at its start. It has no task run and no
//! child run, so no row holds its input, and a reference
//! ([`super::reference::EndHookReference`]) names an end that cannot be read. The
//! transaction that writes the refusal has the input: each hook run of that end
//! stores the whole end instead.
//!
//! The input keeps its stored form: the value codec encoded it for the tree of the
//! run (role `INPUT`) before the refusal. This record calls no codec, and the begin
//! of the hook run decodes the input as the input of each other step.
//!
//! The bytes: the format byte, the 16 owner run id bytes, the 16 root run id bytes,
//! the class as a big-endian `i16`, the step number as a big-endian `i32`, the end
//! time in microseconds as a big-endian `i64`, the length of the error envelope as a
//! big-endian `u32`, the error envelope, one byte that says whether the input is
//! stored (1) or not (0), and the stored input.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;

/// The first byte of every stored end of a refused step. It is no value codec
/// header (0x00 plain, 0x01 custom) and not the format of a hook reference (0xE1).
pub const REFUSED_STEP_END_FORMAT: u8 = 0xE2;

const INPUT_NOT_STORED: u8 = 0;
const INPUT_STORED: u8 = 1;

/// The input of a step whose start was refused, in the bytes `Bytes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusedStepInput<Bytes = Vec<u8>> {
    /// The input in its stored form.
    Stored(Bytes),
    /// The step has no input that a row may hold: it is above the stored value
    /// limit, or its parts did not read. The input text of the hook run has no
    /// `input` member, and its reader refuses it: the code of the hook does not run.
    NotStored,
}

impl RefusedStepInput {
    pub(crate) fn as_slice(&self) -> RefusedStepInput<&[u8]> {
        match self {
            Self::Stored(input) => RefusedStepInput::Stored(input.as_slice()),
            Self::NotStored => RefusedStepInput::NotStored,
        }
    }
}

/// What the transaction that refuses the start of a step gives its hooks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RefusedStart<'a> {
    pub input: RefusedStepInput<&'a [u8]>,
    /// The error envelope of the outcome of the step.
    pub error: &'a [u8],
}

/// The end of a step whose start was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusedStepEnd<Bytes = Vec<u8>> {
    pub run: WorkflowRunLocation,
    /// The root of the tree of the run: the codec root of the input.
    pub root_workflow_run_id: Uuid,
    pub step_seq: i32,
    /// When the run recorded the end of the step.
    pub ended_at: DateTime<Utc>,
    /// The error envelope of the outcome of the step. It holds no error data.
    pub error: Bytes,
    pub input: RefusedStepInput<Bytes>,
}

/// Stored bytes that are no end of a refused step.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RefusedStepEndError {
    #[error("the end of a refused step stops after {length} bytes, inside its {part}")]
    CutOff { part: &'static str, length: usize },
    #[error("refused step end format byte {found}; expected {REFUSED_STEP_END_FORMAT}")]
    UnknownFormat { found: u8 },
    #[error("the end of a refused step has the end time {micros}, which is no time")]
    NoTime { micros: i64 },
    #[error("the end of a refused step has the input mark {found}; expected 0 or 1")]
    UnknownInputMark { found: u8 },
    #[error("the end of a refused step has no input and {extra} bytes after it")]
    BytesAfterTheEnd { extra: usize },
}

impl RefusedStepEnd<&[u8]> {
    /// The stored bytes of this end. An input with which they do not fit in the
    /// input column ([`STORED_VALUE_MAXIMUM`]) is left out
    /// ([`RefusedStepInput::NotStored`]). Pure.
    pub(crate) fn encode(&self) -> Vec<u8> {
        self.encode_within(STORED_VALUE_MAXIMUM)
    }

    /// The stored bytes of this end, in at most `maximum` bytes with its input.
    fn encode_within(&self, maximum: usize) -> Vec<u8> {
        let mut bytes = vec![REFUSED_STEP_END_FORMAT];
        bytes.extend_from_slice(self.run.workflow_run_id.as_bytes());
        bytes.extend_from_slice(self.root_workflow_run_id.as_bytes());
        bytes.extend_from_slice(&self.run.retention_class_id.to_be_bytes());
        bytes.extend_from_slice(&self.step_seq.to_be_bytes());
        bytes.extend_from_slice(&self.ended_at.timestamp_micros().to_be_bytes());
        let error_length = u32::try_from(self.error.len())
            .expect("the engine bounds the text of an error that it writes");
        bytes.extend_from_slice(&error_length.to_be_bytes());
        bytes.extend_from_slice(self.error);
        let room = maximum.saturating_sub(bytes.len() + 1);
        match self.input {
            RefusedStepInput::Stored(input) if input.len() <= room => {
                bytes.push(INPUT_STORED);
                bytes.extend_from_slice(input);
            }
            RefusedStepInput::Stored(_) | RefusedStepInput::NotStored => {
                bytes.push(INPUT_NOT_STORED);
            }
        }
        bytes
    }
}

impl RefusedStepEnd {
    /// The end that `stored` holds. Pure.
    ///
    /// Errors: bytes that [`RefusedStepEnd::encode`] does not write.
    pub fn decode(stored: &[u8]) -> Result<Self, RefusedStepEndError> {
        let mut parts = Parts {
            rest: stored,
            length: stored.len(),
        };
        let [format] = parts.array("format")?;
        if format != REFUSED_STEP_END_FORMAT {
            return Err(RefusedStepEndError::UnknownFormat { found: format });
        }
        let owner = Uuid::from_bytes(parts.array("run id")?);
        let root_workflow_run_id = Uuid::from_bytes(parts.array("root run id")?);
        let retention_class_id = i16::from_be_bytes(parts.array("retention class")?);
        let step_seq = i32::from_be_bytes(parts.array("step number")?);
        let micros = i64::from_be_bytes(parts.array("end time")?);
        let ended_at = DateTime::from_timestamp_micros(micros)
            .ok_or(RefusedStepEndError::NoTime { micros })?;
        let error_length = u32::from_be_bytes(parts.array("error length")?);
        let error = parts.take(error_length as usize, "error")?.to_vec();
        let [mark] = parts.array("input mark")?;
        let input = match (mark, parts.rest) {
            (INPUT_STORED, input) => RefusedStepInput::Stored(input.to_vec()),
            (INPUT_NOT_STORED, []) => RefusedStepInput::NotStored,
            (INPUT_NOT_STORED, extra) => {
                return Err(RefusedStepEndError::BytesAfterTheEnd { extra: extra.len() })
            }
            (found, _) => return Err(RefusedStepEndError::UnknownInputMark { found }),
        };
        Ok(Self {
            run: WorkflowRunLocation {
                workflow_run_id: owner,
                retention_class_id,
            },
            root_workflow_run_id,
            step_seq,
            ended_at,
            error,
            input,
        })
    }
}

/// The parts of the stored bytes that are not read yet.
struct Parts<'a> {
    rest: &'a [u8],
    /// The count of all stored bytes.
    length: usize,
}

impl<'a> Parts<'a> {
    /// The next `count` bytes, which hold `part`.
    fn take(&mut self, count: usize, part: &'static str) -> Result<&'a [u8], RefusedStepEndError> {
        let length = self.length;
        let cut_off = RefusedStepEndError::CutOff { part, length };
        let (taken, rest) = self.rest.split_at_checked(count).ok_or(cut_off)?;
        self.rest = rest;
        Ok(taken)
    }

    /// The next `N` bytes, which hold `part`.
    fn array<const N: usize>(
        &mut self,
        part: &'static str,
    ) -> Result<[u8; N], RefusedStepEndError> {
        let mut array = [0_u8; N];
        array.copy_from_slice(self.take(N, part)?);
        Ok(array)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn end<'a>(error: &'a [u8], input: RefusedStepInput<&'a [u8]>) -> RefusedStepEnd<&'a [u8]> {
        RefusedStepEnd {
            run: WorkflowRunLocation {
                workflow_run_id: Uuid::from_u128(7),
                retention_class_id: 3,
            },
            root_workflow_run_id: Uuid::from_u128(5),
            step_seq: 4,
            ended_at: DateTime::from_timestamp_micros(1_765_276_200_000_001).expect("a time"),
            error,
            input,
        }
    }

    #[test]
    fn the_end_of_a_refused_step_reads_back_with_its_input_or_without_one() {
        for input in [
            RefusedStepInput::Stored(b"\x001".as_slice()),
            RefusedStepInput::NotStored,
        ] {
            let written = end(b"the error", input);
            let read = RefusedStepEnd::decode(&written.encode()).expect("the end reads");
            assert_eq!(read.input.as_slice(), input);
            assert_eq!(read.error, b"the error");
            assert_eq!(
                (
                    read.run,
                    read.root_workflow_run_id,
                    read.step_seq,
                    read.ended_at
                ),
                (
                    written.run,
                    written.root_workflow_run_id,
                    4,
                    written.ended_at
                )
            );
        }
    }

    /// The column takes a bounded count of bytes. An input that fits alone and
    /// not with the facts of the end is left out: the insert would fail with it.
    #[test]
    fn an_input_that_does_not_fit_with_its_end_in_the_column_is_left_out() {
        let facts = end(b"", RefusedStepInput::NotStored).encode().len();
        let written = end(b"", RefusedStepInput::Stored(b"\x00[1]"));
        assert_eq!(written.encode_within(facts + 4).len(), facts + 4);
        assert_eq!(written.encode_within(facts + 3).len(), facts);
    }

    #[test]
    fn bytes_that_are_no_end_of_a_refused_step_are_refused() {
        let whole = end(b"e", RefusedStepInput::NotStored).encode();
        for length in 0..whole.len() {
            let cut = RefusedStepEnd::decode(&whole[..length]);
            assert!(
                matches!(cut, Err(RefusedStepEndError::CutOff { length: found, .. }) if found == length),
                "{length}: {cut:?}"
            );
        }
        let mut another_format = whole.clone();
        another_format[0] = 0xE1;
        assert_eq!(
            RefusedStepEnd::decode(&another_format),
            Err(RefusedStepEndError::UnknownFormat { found: 0xE1 })
        );
        let mut more = whole.clone();
        more.push(9);
        assert_eq!(
            RefusedStepEnd::decode(&more),
            Err(RefusedStepEndError::BytesAfterTheEnd { extra: 1 })
        );
        let mut another_mark = whole;
        *another_mark.last_mut().expect("the mark") = 2;
        assert_eq!(
            RefusedStepEnd::decode(&another_mark),
            Err(RefusedStepEndError::UnknownInputMark { found: 2 })
        );
    }
}
