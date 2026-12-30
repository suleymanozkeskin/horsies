//! 0.9.0 stored-form golden vectors for `ValueCodec` framing (`0x00` plain vs
//! `0x01` custom), `ValueErased`, pre-codec request digest invariance, and
//! task vs rerun digest domain separation.

use std::sync::atomic::{AtomicU8, Ordering};

use uuid::Uuid;

use perennial_core_model::core::value_codec::{
    decode_stored_bytes, encode_stored_bytes, CodecContext, CodecRole, ValueCodec, ValueCodecError,
    ValueErased, CODEC_HEADER_CUSTOM, CODEC_HEADER_PLAIN, KEY_TEXT_STORED_MAXIMUM,
    OUTPUT_CHUNK_BYTES_MAXIMUM,
};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::identity::fingerprint::{
    task_request_digest, task_rerun_request_digest,
};
use perennial_core_store::history::identity::uuid7::mint_task_id;

struct NoncePrefixCodec(AtomicU8);

impl ValueCodec for NoncePrefixCodec {
    fn encode(&self, plain: &[u8], ctx: &CodecContext) -> Vec<u8> {
        let nonce = self.0.fetch_add(1, Ordering::SeqCst);
        let role_byte = ctx.role as u8;
        let mut out = Vec::with_capacity(plain.len() + 2);
        out.push(nonce);
        out.push(role_byte);
        out.extend(plain.iter().map(|b| b ^ nonce));
        out
    }

    fn decode(&self, encoded: &[u8], ctx: &CodecContext) -> Option<Vec<u8>> {
        if encoded.len() < 2 {
            return None;
        }
        let nonce = encoded[0];
        let role_byte = encoded[1];
        if role_byte != ctx.role as u8 {
            return None;
        }
        Some(encoded[2..].iter().map(|b| b ^ nonce).collect())
    }
}

struct AlwaysErasedCodec;

impl ValueCodec for AlwaysErasedCodec {
    fn encode(&self, plain: &[u8], _ctx: &CodecContext) -> Vec<u8> {
        plain.to_vec()
    }

    fn decode(&self, _encoded: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
        None
    }
}

#[test]
fn plain_and_custom_codec_headers_round_trip_across_task_roles() {
    let root = mint_task_id().unwrap();
    let codec = NoncePrefixCodec(AtomicU8::new(7));
    let sample = br#"{"amount":12345,"currency":"EUR"}"#;

    for role in [
        CodecRole::Input,
        CodecRole::Output,
        CodecRole::ErrorData,
        CodecRole::OutputChunk,
        CodecRole::PublishedValue,
        CodecRole::KeyText,
    ] {
        let ctx = CodecContext::new(
            role,
            perennial_core_model::core::value_codec::CodecRoot::task_run(root),
        );

        // Plain framing: 0x00 || plain_bytes
        let plain_stored = encode_stored_bytes(None, sample, &ctx, None).unwrap();
        assert_eq!(plain_stored[0], CODEC_HEADER_PLAIN);
        assert_eq!(&plain_stored[1..], sample);
        assert_eq!(
            decode_stored_bytes(None, &plain_stored, &ctx).unwrap(),
            sample
        );
        // Custom codec still decodes plain 0x00 rows seamlessly.
        assert_eq!(
            decode_stored_bytes(Some(&codec), &plain_stored, &ctx).unwrap(),
            sample
        );

        // Custom framing: 0x01 || codec_output
        let custom_stored = encode_stored_bytes(Some(&codec), sample, &ctx, None).unwrap();
        assert_eq!(custom_stored[0], CODEC_HEADER_CUSTOM);
        assert_ne!(&custom_stored[1..], sample);
        assert_eq!(
            decode_stored_bytes(Some(&codec), &custom_stored, &ctx).unwrap(),
            sample
        );
        // Reading custom 0x01 row without a codec is refused.
        assert!(decode_stored_bytes(None, &custom_stored, &ctx).is_err());
    }

    // Empty bytes and unknown header byte are refused.
    let ctx = CodecContext::new(
        CodecRole::Input,
        perennial_core_model::core::value_codec::CodecRoot::task_run(root),
    );
    assert!(decode_stored_bytes(None, &[], &ctx).is_err());
    assert!(decode_stored_bytes(None, &[0x02, b'x'], &ctx).is_err());
}

#[test]
fn erased_codec_surfaces_value_erased_and_size_caps_are_enforced() {
    let root =
        perennial_core_model::core::value_codec::CodecRoot::task_run(mint_task_id().unwrap());
    let ctx = CodecContext::new(CodecRole::Output, root);
    let stored = encode_stored_bytes(Some(&AlwaysErasedCodec), b"secret", &ctx, None).unwrap();
    assert_eq!(stored[0], CODEC_HEADER_CUSTOM);
    assert!(matches!(
        decode_stored_bytes(Some(&AlwaysErasedCodec), &stored, &ctx),
        Err(ValueCodecError::Erased(_))
    ));

    // Stored size caps enforced after framing header.
    let key_ctx = CodecContext::new(CodecRole::KeyText, root);
    let over_key = vec![b'k'; KEY_TEXT_STORED_MAXIMUM];
    assert!(matches!(
        encode_stored_bytes(None, &over_key, &key_ctx, Some(KEY_TEXT_STORED_MAXIMUM)),
        Err(ValueCodecError::KeyTextTooLong { .. })
    ));

    let chunk_ctx = CodecContext::new(CodecRole::OutputChunk, root);
    let over_chunk = vec![b'c'; OUTPUT_CHUNK_BYTES_MAXIMUM + 1];
    assert!(matches!(
        encode_stored_bytes(
            None,
            &over_chunk,
            &chunk_ctx,
            Some(CodecRole::OutputChunk.max_stored_bytes())
        ),
        Err(ValueCodecError::StoredSizeExceeded { .. })
    ));
}

#[test]
fn pre_codec_request_digests_stay_invariant_under_randomized_nonces_and_separate_reruns() {
    let codec = NoncePrefixCodec(AtomicU8::new(1));
    let cfg = PrepareSendConfig::default().with_codec(&codec);
    let item1 = TaskSendItem::new("charge", 1, b"{\"id\":1}".to_vec());
    let item2 = TaskSendItem::new("charge", 1, b"{\"id\":1}".to_vec());

    let p1 = prepare_task_send(&item1, &cfg).unwrap();
    let p2 = prepare_task_send(&item2, &cfg).unwrap();
    assert_ne!(p1.encoded_input, p2.encoded_input, "nonces differ");
    assert_eq!(
        p1.request_digest, p2.request_digest,
        "pre-codec digest must match despite randomized ciphertexts"
    );

    let send_digest = task_request_digest("charge", b"{\"id\":1}", b"opts");
    let src = Uuid::new_v4();
    let rerun_digest = task_rerun_request_digest("charge", b"{\"id\":1}", b"opts", src, src);
    assert_ne!(
        send_digest, rerun_digest,
        "rerun request digest domain must never collide with plain send digest"
    );
}
