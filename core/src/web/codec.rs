//! The codec of the run detail reads of the web.
//!
//! A view shows the text of the run key, so the codec of the app reads it. Of
//! every other value that these reads give, a view reports only the size of
//! the stored form. Such a value keeps its stored bytes: a value that the app
//! cannot read now does not fail the view of its run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use perennial_core_model::core::value_codec::{CodecContext, CodecRole, ValueCodec};

/// Reads the run key with the codec of the app, and every other stored value
/// as its stored bytes.
pub(crate) struct RunDetailCodec {
    app: Arc<dyn ValueCodec>,
}

impl RunDetailCodec {
    pub(crate) fn new(app: Arc<dyn ValueCodec>) -> Self {
        Self { app }
    }
}

impl ValueCodec for RunDetailCodec {
    /// The web writes no value: the bytes stay as they are.
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.to_vec()
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        match context.role {
            CodecRole::KeyText => self.app.decode(data, context),
            CodecRole::Input
            | CodecRole::Output
            | CodecRole::ErrorData
            | CodecRole::SignalPayload
            | CodecRole::Reply
            | CodecRole::PublishedValue
            | CodecRole::RecordedValue
            | CodecRole::OutputChunk
            | CodecRole::StoredScheduleInput
            | CodecRole::MatchKeyText => Some(data.to_vec()),
        }
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use perennial_core_model::core::value_codec::{
        decode_stored_bytes, CodecRoot, CODEC_HEADER_CUSTOM,
    };

    /// A codec whose every value reads as one text.
    struct OneText;

    impl ValueCodec for OneText {
        fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
            data.to_vec()
        }

        fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
            Some(b"the plain text".to_vec())
        }
    }

    #[test]
    fn only_the_run_key_goes_to_the_codec_of_the_app() {
        let codec = RunDetailCodec::new(Arc::new(OneText));
        let mut stored = vec![CODEC_HEADER_CUSTOM];
        stored.extend_from_slice(b"sealed");
        for role in CodecRole::ALL {
            let context = CodecContext::new(role, CodecRoot::task_run(Uuid::nil()));
            let read = decode_stored_bytes(Some(&codec), &stored, &context)
                .unwrap_or_else(|error| panic!("{role:?}: {error}"));
            let expected: &[u8] = match role == CodecRole::KeyText {
                true => b"the plain text",
                false => b"sealed",
            };
            assert_eq!(read, expected, "{role:?}");
        }
    }
}
