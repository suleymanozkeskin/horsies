//! The stored value codec: plain and custom encodes round trip, an arbitrary
//! stored row gets the typed header refusal, and a custom decode that erases
//! or panics maps to its typed error.

use perennial_core::values::{
    decode_stored_bytes, encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec,
    ValueCodecError,
};
use uuid::Uuid;

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "value_codec",
    check,
    tokens: &[],
};

struct XorCodec {
    key: u8,
    erase: bool,
}

impl ValueCodec for XorCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.iter().map(|byte| byte ^ self.key).collect()
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        if self.erase {
            return None;
        }
        Some(data.iter().map(|byte| byte ^ self.key).collect())
    }
}

fn check(data: &[u8]) -> Outcome {
    let role =
        CodecRole::ALL[usize::from(data.first().copied().unwrap_or(0)) % CodecRole::ALL.len()];
    let context = CodecContext::new(role, CodecRoot::task_run(context_root(data)));
    let plain_header = empty_row(&context, None);
    let custom_header = empty_row(
        &context,
        Some(&XorCodec {
            key: 0,
            erase: false,
        }),
    );
    check_arbitrary_row(data, role, &context, plain_header[0], custom_header[0]);
    let encoded_any = check_plain_round_trip(data, &context, plain_header[0]);
    let encoded_custom = check_custom_round_trip(data, &context, custom_header[0]);
    if encoded_any || encoded_custom {
        Outcome::Accepted(0)
    } else {
        Outcome::Refused(0)
    }
}

fn empty_row(context: &CodecContext, codec: Option<&dyn ValueCodec>) -> Vec<u8> {
    encode_stored_bytes(codec, &[], context, None)
        .unwrap_or_else(|error| panic!("value_codec: an empty plain value was refused: {error}"))
}

fn context_root(data: &[u8]) -> Uuid {
    let mut bytes = [0u8; 16];
    let available = data.get(1..).unwrap_or_default();
    let count = available.len().min(bytes.len());
    bytes[..count].copy_from_slice(&available[..count]);
    Uuid::from_bytes(bytes)
}

fn check_arbitrary_row(
    data: &[u8],
    role: CodecRole,
    context: &CodecContext,
    plain_header: u8,
    custom_header: u8,
) {
    let result = decode_stored_bytes(None, data, context);
    match (data.split_first(), result) {
        (None, Err(ValueCodecError::MalformedHeader { header: None })) => {}
        (Some((&header, body)), Ok(decoded)) if header == plain_header => {
            if decoded != body {
                panic!("value_codec: a plain row of role {role} did not decode to its body");
            }
        }
        (Some((&header, _)), Err(error)) if header == plain_header => {
            panic!("value_codec: a plain row was refused: {error}");
        }
        (Some((&header, _)), Err(ValueCodecError::CodecMissingForEncodedValue { .. }))
            if header == custom_header => {}
        (Some((&header, _)), Err(ValueCodecError::MalformedHeader { header: Some(seen) }))
            if header == seen && header != plain_header && header != custom_header => {}
        (_, other) => {
            panic!("value_codec: a row got an unexpected result: {other:?}");
        }
    }
}

fn check_plain_round_trip(data: &[u8], context: &CodecContext, plain_header: u8) -> bool {
    match encode_stored_bytes(None, data, context, None) {
        Err(error) => check_size_refusal(error, context.role, data.len()),
        Ok(stored) => {
            if stored.first() != Some(&plain_header) {
                panic!("value_codec: a plain encode did not set the plain header");
            }
            if stored.get(1..) != Some(data) {
                panic!("value_codec: a plain encode did not frame the bytes");
            }
            let decoded = decode_stored_bytes(None, &stored, context)
                .unwrap_or_else(|error| panic!("value_codec: a plain row did not decode: {error}"));
            if decoded != data {
                panic!("value_codec: a plain round trip changed the bytes");
            }
            let codec = XorCodec {
                key: 0x5a,
                erase: false,
            };
            let decoded =
                decode_stored_bytes(Some(&codec), &stored, context).unwrap_or_else(|error| {
                    panic!("value_codec: a plain row did not decode with a codec: {error}")
                });
            if decoded != data {
                panic!("value_codec: a plain row changed with a custom codec");
            }
            true
        }
    }
}

fn check_custom_round_trip(data: &[u8], context: &CodecContext, custom_header: u8) -> bool {
    let key = data.first().copied().unwrap_or(0x5a);
    let codec = XorCodec { key, erase: false };
    let stored = match encode_stored_bytes(Some(&codec), data, context, None) {
        Err(error) => return check_size_refusal(error, context.role, data.len()),
        Ok(stored) => stored,
    };
    if stored.first() != Some(&custom_header) {
        panic!("value_codec: a custom encode did not set the custom header");
    }
    let decoded = decode_stored_bytes(Some(&codec), &stored, context)
        .unwrap_or_else(|error| panic!("value_codec: a custom row did not decode: {error}"));
    if decoded != data {
        panic!("value_codec: a custom round trip changed the bytes");
    }
    match decode_stored_bytes(None, &stored, context) {
        Err(ValueCodecError::CodecMissingForEncodedValue { .. }) => {}
        other => panic!("value_codec: a custom row without a codec gave {other:?}"),
    }
    let erasing = XorCodec { key, erase: true };
    match decode_stored_bytes(Some(&erasing), &stored, context) {
        Err(ValueCodecError::Erased(_)) => {}
        other => panic!("value_codec: an erased row gave {other:?}"),
    }
    true
}

fn check_size_refusal(error: ValueCodecError, role: CodecRole, actual: usize) -> bool {
    match error {
        ValueCodecError::StoredSizeExceeded {
            role: seen,
            actual: seen_actual,
            ..
        } if seen == role && seen_actual == actual => false,
        ValueCodecError::KeyTextTooLong {
            role: seen,
            actual: seen_actual,
            ..
        } if seen == role && seen_actual == actual => false,
        ValueCodecError::RecordedValueTooLarge {
            actual: seen_actual,
            ..
        } if seen_actual == actual => false,
        other => panic!("value_codec: an encode gave an unexpected refusal: {other}"),
    }
}
