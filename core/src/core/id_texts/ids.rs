//! The text forms of the run ids, the worker id, the incident id, the page cursor and the
//! held call.

use uuid::Uuid;

use super::envelope::{decode_text_form, encode_text_form, TextFormError, TextFormKind};

/// Opaque text form for a task run identifier (`TaskRunId`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TaskRunIdText(pub Uuid);

impl TaskRunIdText {
    pub fn to_text(self) -> Result<String, TextFormError> {
        encode_text_form(TextFormKind::TaskRunId, self.0.as_bytes())
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::TaskRunId, text)?;
        let arr: [u8; 16] = bytes.try_into().map_err(|_| TextFormError::Malformed {
            expected: TextFormKind::TaskRunId,
            reason: "UUID payload must be 16 bytes",
        })?;
        Ok(Self(Uuid::from_bytes(arr)))
    }
}

/// Opaque text form for a workflow run identifier (`WorkflowRunId`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WorkflowRunIdText(pub Uuid);

impl WorkflowRunIdText {
    pub fn to_text(self) -> Result<String, TextFormError> {
        encode_text_form(TextFormKind::WorkflowRunId, self.0.as_bytes())
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::WorkflowRunId, text)?;
        let arr: [u8; 16] = bytes.try_into().map_err(|_| TextFormError::Malformed {
            expected: TextFormKind::WorkflowRunId,
            reason: "UUID payload must be 16 bytes",
        })?;
        Ok(Self(Uuid::from_bytes(arr)))
    }
}

/// Opaque text form for a worker identifier (`WorkerId`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WorkerIdText(pub i32);

impl WorkerIdText {
    pub fn to_text(self) -> Result<String, TextFormError> {
        encode_text_form(TextFormKind::WorkerId, &self.0.to_be_bytes())
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::WorkerId, text)?;
        let arr: [u8; 4] = bytes.try_into().map_err(|_| TextFormError::Malformed {
            expected: TextFormKind::WorkerId,
            reason: "worker_id payload must be 4 bytes",
        })?;
        Ok(Self(i32::from_be_bytes(arr)))
    }
}

/// Opaque text form for the id of a child process incident
/// (`ChildProcessIncidentId`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ChildProcessIncidentIdText(pub i64);

impl ChildProcessIncidentIdText {
    /// Errors: none for a number, whose text is always below the bound of its
    /// kind; the type is the one of every text form.
    pub fn to_text(self) -> Result<String, TextFormError> {
        encode_text_form(TextFormKind::ChildProcessIncidentId, &self.0.to_be_bytes())
    }

    /// Errors: a text above the bound, of another kind, of a newer format, or
    /// whose payload is no number of 8 bytes.
    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::ChildProcessIncidentId, text)?;
        let number: [u8; 8] = bytes.try_into().map_err(|_| TextFormError::Malformed {
            expected: TextFormKind::ChildProcessIncidentId,
            reason: "incident_id payload must be 8 bytes",
        })?;
        Ok(Self(i64::from_be_bytes(number)))
    }
}

/// Opaque text form for a list pagination cursor (`PageCursor`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PageCursorText(pub Vec<u8>);

impl PageCursorText {
    pub fn to_text(&self) -> Result<String, TextFormError> {
        encode_text_form(TextFormKind::PageCursor, &self.0)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        Ok(Self(decode_text_form(TextFormKind::PageCursor, text)?))
    }
}

/// Opaque text form for a held caller-transaction call (`HeldCall`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DeferredCallText(pub Vec<u8>);

impl DeferredCallText {
    pub fn to_text(&self) -> Result<String, TextFormError> {
        encode_text_form(TextFormKind::HeldCall, &self.0)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        Ok(Self(decode_text_form(TextFormKind::HeldCall, text)?))
    }
}
