//! The id of a quarantine of a workflow run, and its text form.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::envelope::{decode_text_form, encode_text_form, TextFormError, TextFormKind};
use super::reader::BinaryReader;

/// The id of one quarantine of a workflow run: the seq of its typed
/// "quarantined" event. The event seq never repeats, so a quarantine id never
/// becomes current again; the compare-and-swap unblock names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct QuarantineId(i64);

impl QuarantineId {
    /// The quarantine whose typed event has this seq.
    pub const fn from_event_seq(event_seq: i64) -> Self {
        Self(event_seq)
    }

    /// The seq of the typed "quarantined" event of this quarantine.
    pub const fn event_seq(self) -> i64 {
        self.0
    }
}

/// Opaque text form for a workflow quarantine identifier (`QuarantineId`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct QuarantineIdText {
    pub event_seq: i64,
    pub workflow_run_id: Option<Uuid>,
}

impl QuarantineIdText {
    pub fn to_text(self) -> Result<String, TextFormError> {
        let mut buf = Vec::with_capacity(25);
        buf.extend_from_slice(&self.event_seq.to_be_bytes());
        match self.workflow_run_id {
            None => buf.push(0),
            Some(run_id) => {
                buf.push(1);
                buf.extend_from_slice(run_id.as_bytes());
            }
        }
        encode_text_form(TextFormKind::QuarantineId, &buf)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let bytes = decode_text_form(TextFormKind::QuarantineId, text)?;
        let mut r = BinaryReader::new(&bytes, TextFormKind::QuarantineId);
        let event_seq = r.read_i64()?;
        if event_seq < 1 {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::QuarantineId,
                reason: "the event number is below 1",
            });
        }
        let has_run = r.read_u8()?;
        let workflow_run_id = match has_run {
            0 => None,
            1 => Some(r.read_uuid()?),
            _ => {
                return Err(TextFormError::Malformed {
                    expected: TextFormKind::QuarantineId,
                    reason: "invalid optional workflow_run_id tag",
                });
            }
        };
        r.finish()?;
        Ok(Self {
            event_seq,
            workflow_run_id,
        })
    }
}
