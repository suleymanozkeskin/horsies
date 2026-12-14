//! The codec of the web reads. The web has no key of the app's codec, so it
//! cannot read a value that the codec wrapped. It must not fail on one
//! either: this codec hands back the stored bytes of such a value, whose
//! length is all that a view reports.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::core::value_codec::{CodecContext, ValueCodec};

/// Reads every stored value as present. A view reports the size of the
/// stored form and never the value.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct WebPresenceCodec;

impl ValueCodec for WebPresenceCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.to_vec()
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(data.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::value_codec::{decode_stored_bytes, CodecRole, CODEC_HEADER_CUSTOM};
    use uuid::Uuid;

    #[test]
    fn a_value_of_a_custom_codec_reads_as_present_with_its_stored_size() {
        let context = CodecContext::new(
            CodecRole::Output,
            crate::core::value_codec::CodecRoot::task_run(Uuid::nil()),
        );
        let mut stored = vec![CODEC_HEADER_CUSTOM];
        stored.extend_from_slice(b"sealed");
        let read = decode_stored_bytes(Some(&WebPresenceCodec), &stored, &context)
            .expect("the presence codec reads every custom value");
        assert_eq!(read.len(), 6);
    }
}
