//! The opaque texts of the ids, the positions, the tokens and the cursors: their
//! envelope with its checksum, and one type for each kind.

mod base64url;
mod change_token;
mod envelope;
mod feed_position;
mod ids;
mod quarantine;
mod reader;

pub(crate) use base64url::decode_base64url_nopad;
#[cfg(any(test, feature = "test-support"))]
pub(crate) use base64url::encode_base64url_nopad;
pub use change_token::{
    ChangeSeen, ChangeToken, ChangeTokenRefused, ChangeTokenText, CHANGE_TOKEN_BYTES,
};
#[cfg(any(test, feature = "test-support"))]
pub(crate) use envelope::compute_text_form_checksum;
pub use envelope::{
    decode_text_form, encode_text_form, TextFormError, TextFormKind,
    OUTCOME_UNKNOWN_FORMAT_VERSION, TEXT_FORM_FORMAT_VERSION,
};
pub(crate) use envelope::{write_run_id_text, CheckedTextForm, RUN_ID_TEXT_LEN};
pub use feed_position::{FeedPositionText, FeedPositionWithin};
pub use ids::{
    ChildProcessIncidentIdText, DeferredCallText, PageCursorText, TaskRunIdText, WorkerIdText,
    WorkflowRunIdText,
};
pub use quarantine::{QuarantineId, QuarantineIdText};
pub(crate) use reader::BinaryReader;
