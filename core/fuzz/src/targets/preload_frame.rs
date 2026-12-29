//! The preload frame decoder: no panic on any metadata and body, and a decoded
//! frame encodes and decodes to the same frame.

use perennial_core::frame_protocol::{
    decode_preload_frame, encode_preload_frame, parse_header, HEADER_BYTES,
};

use crate::{
    targets::{accepted, refused, split_meta_body},
    Outcome, Target,
};

pub const TARGET: Target = Target {
    name: "preload_frame",
    check,
    tokens: &[
        b"{\"kind\":\"preload_ready\",\"pid\":4242}",
        b"{\"kind\":\"child_forked\",\"pid\":4243}",
        b"{\"kind\":\"fork_failed\",\"reason\":\"fork: EAGAIN\"}",
        b"{\"kind\":\"preload_refused\",\"reason\":\"threads running: 2\"}",
        b"\"kind\":\"",
        b"\"pid\":",
        b"\"reason\":",
    ],
};

fn check(data: &[u8]) -> Outcome {
    let (meta, body) = split_meta_body(data);
    match decode_preload_frame(meta, body) {
        Err(_) => refused(),
        Ok(frame) => {
            let encoded = encode_preload_frame(&frame).unwrap_or_else(|error| {
                panic!("preload_frame: a decoded frame does not encode: {error}")
            });
            let bytes = encoded.to_bytes();
            let (round_meta, round_body) = frame_parts(&bytes);
            let again = decode_preload_frame(round_meta, round_body).unwrap_or_else(|error| {
                panic!("preload_frame: an encoded frame does not decode: {error}")
            });
            if again != frame {
                panic!("preload_frame: the round trip changed the frame");
            }
            accepted()
        }
    }
}

fn frame_parts(bytes: &[u8]) -> (&[u8], &[u8]) {
    let (header, rest) = bytes.split_at_checked(HEADER_BYTES).unwrap_or_else(|| {
        panic!("preload_frame: an encoded frame is shorter than its header");
    });
    let header: [u8; HEADER_BYTES] = header
        .try_into()
        .expect("the header was split at HEADER_BYTES");
    let sizes = parse_header(header).unwrap_or_else(|error| {
        panic!("preload_frame: an encoded frame header is invalid: {error}")
    });
    rest.split_at_checked(sizes.meta_bytes())
        .unwrap_or_else(|| panic!("preload_frame: an encoded frame is shorter than its metadata"))
}
