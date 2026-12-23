//! The stored input of a hook run: a reference to its subject.
//!
//! A hook task run (origins 5 and 6) and a hook workflow run (origin 6) store
//! no copy of the subject's end. Their `input` names the subject: its kind,
//! the owner run, the owner's retention class, and the step number of a step
//! hook. The begin of each attempt (or each wake-up of a hook workflow run)
//! reads the referenced rows by primary key. Each outcome stays stored once. A step
//! whose start was refused has no rows with its end: its hook runs store the end
//! itself ([`super::refused_step`]).
//!
//! The bytes: the format byte, the subject kind byte (1 run end, 2 step end),
//! the 16 owner run id bytes, the class as a big-endian `i16`, and for a step
//! end the step number as a big-endian `i32`.

use uuid::Uuid;

use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::workflow_engine::hooks::model::HookSubject;

/// The first byte of every stored hook reference. It is no value codec header
/// (0x00 plain, 0x01 custom), so a reader that takes the reference for a
/// stored value refuses its header instead of decoding it.
pub const END_HOOK_REFERENCE_FORMAT: u8 = 0xE1;

const SUBJECT_RUN_END: u8 = 1;
const SUBJECT_STEP_END: u8 = 2;
const RUN_END_LENGTH: usize = 20;
const STEP_END_LENGTH: usize = 24;

/// The subject that a hook run's input names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EndHookReference {
    pub owner: WorkflowRunLocation,
    pub subject: HookSubject,
}

/// A stored input that is not a hook reference.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EndHookReferenceError {
    #[error("hook reference of {length} bytes; a run end has 20 and a step end 24")]
    WrongLength { length: usize },
    #[error("hook reference format byte {found}; expected {END_HOOK_REFERENCE_FORMAT}")]
    UnknownFormat { found: u8 },
    #[error("hook reference subject kind {found}; expected 1 (run end) or 2 (step end)")]
    UnknownSubjectKind { found: u8 },
    #[error("hook reference subject kind {kind} does not match its length {length}")]
    KindLengthMismatch { kind: u8, length: usize },
}

impl EndHookReference {
    /// The stored bytes of this reference.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(STEP_END_LENGTH);
        bytes.push(END_HOOK_REFERENCE_FORMAT);
        let kind = match self.subject {
            HookSubject::RunEnd => SUBJECT_RUN_END,
            HookSubject::StepEnd { .. } => SUBJECT_STEP_END,
        };
        bytes.push(kind);
        bytes.extend_from_slice(self.owner.workflow_run_id.as_bytes());
        bytes.extend_from_slice(&self.owner.retention_class_id.to_be_bytes());
        if let HookSubject::StepEnd { step_seq } = self.subject {
            bytes.extend_from_slice(&step_seq.to_be_bytes());
        }
        bytes
    }

    /// The reference that `stored` holds.
    pub fn decode(stored: &[u8]) -> Result<Self, EndHookReferenceError> {
        let (format, kind) = match stored {
            [format, kind, ..] => (*format, *kind),
            [] | [_] => {
                return Err(EndHookReferenceError::WrongLength {
                    length: stored.len(),
                })
            }
        };
        if format != END_HOOK_REFERENCE_FORMAT {
            return Err(EndHookReferenceError::UnknownFormat { found: format });
        }
        let expected = match kind {
            SUBJECT_RUN_END => RUN_END_LENGTH,
            SUBJECT_STEP_END => STEP_END_LENGTH,
            other => return Err(EndHookReferenceError::UnknownSubjectKind { found: other }),
        };
        if stored.len() != expected {
            return Err(
                if matches!(stored.len(), RUN_END_LENGTH | STEP_END_LENGTH) {
                    EndHookReferenceError::KindLengthMismatch {
                        kind,
                        length: stored.len(),
                    }
                } else {
                    EndHookReferenceError::WrongLength {
                        length: stored.len(),
                    }
                },
            );
        }
        Ok(Self {
            owner: decode_owner(stored),
            subject: decode_subject(kind, stored),
        })
    }
}

fn decode_owner(stored: &[u8]) -> WorkflowRunLocation {
    let mut id = [0_u8; 16];
    id.copy_from_slice(&stored[2..18]);
    WorkflowRunLocation {
        workflow_run_id: Uuid::from_bytes(id),
        retention_class_id: i16::from_be_bytes([stored[18], stored[19]]),
    }
}

fn decode_subject(kind: u8, stored: &[u8]) -> HookSubject {
    if kind == SUBJECT_STEP_END {
        HookSubject::StepEnd {
            step_seq: i32::from_be_bytes([stored[20], stored[21], stored[22], stored[23]]),
        }
    } else {
        HookSubject::RunEnd
    }
}
