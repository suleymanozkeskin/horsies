pub mod child_frame;
pub mod connection_url;
pub mod cron;
pub mod frame_stream;
pub mod graph_blueprint;
pub mod manifests;
pub mod parent_frame;
pub mod password_file;
pub mod preload_frame;
pub mod stored_form;
pub mod value_codec;

use crate::Outcome;

/// Split a fuzz input into frame metadata and frame body: two big-endian
/// length bytes name the metadata length, then the rest is body bytes.
pub(crate) fn split_meta_body(data: &[u8]) -> (&[u8], &[u8]) {
    let Some((prefix, rest)) = data.split_at_checked(2) else {
        return (data, &[]);
    };
    let declared = usize::from(u16::from_be_bytes([prefix[0], prefix[1]]));
    let meta_len = declared.min(rest.len());
    rest.split_at(meta_len)
}

/// Outcome for an error-free decode.
pub(crate) fn accepted() -> Outcome {
    Outcome::Accepted(0)
}

/// Outcome for a typed refusal.
pub(crate) fn refused() -> Outcome {
    Outcome::Refused(0)
}
