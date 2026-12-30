//! The parent frame decoder: no panic on any metadata and body, and a decoded
//! frame encodes and decodes to the same frame.

use perennial_core::frame_protocol::{
    decode_parent_frame, encode_parent_frame, parse_header, HEADER_BYTES,
};

use crate::{
    targets::{accepted, refused, split_meta_body},
    Outcome, Target,
};

pub const TARGET: Target = Target {
    name: "parent_frame",
    check,
    tokens: &[
        b"{\"kind\":\"init\",\"protocol\":",
        b"{\"kind\":\"run\"",
        b"{\"kind\":\"shared_run\"",
        b"{\"kind\":\"events\"",
        b"{\"kind\":\"stop\"",
        b"{\"kind\":\"cancel_run\"",
        b"{\"kind\":\"wake_up\"",
        b"{\"kind\":\"cancel_wake_up\"",
        b"{\"kind\":\"attempt_reply\"",
        b"\"kind\":\"host\"",
        b"\"kind\":\"isolated\"",
        b"\"kind\":\"shared_async\"",
        b"\"kind\":\"shared_thread\"",
        b"\"database_url\":\"postgresql://u@h/db\"",
        b"\"log_level\":\"info\"",
        b"\"pool\":{\"min_size\":0,\"max_size\":1,\"check\":true}",
        b"\"tcp_keepalives\":{\"kind\":\"off\"}",
        b"\"tcp_user_timeout\":{\"kind\":\"system_default\"}",
        b"\"pool_idle_close\":{\"kind\":\"never\"}",
        b"\"server_sessions\":{\"kind\":\"kept\"}",
        b"\"statement_log\":\"info\"",
        b"\"start_hook\":{\"kind\":\"no_start_hook\"}",
        b"\"sends_and_starts\":\"allowed\"",
        b"\"sends_and_starts\":\"turned_off\"",
        b"\"notice_forwarding\":\"not_forwarded\"",
        b"\"ended_spans\":{\"kind\":\"no_spans\"}",
        b"null",
    ],
};

fn check(data: &[u8]) -> Outcome {
    let (meta, body) = split_meta_body(data);
    match decode_parent_frame(meta, body.to_vec()) {
        Err(_) => refused(),
        Ok(frame) => {
            let encoded = encode_parent_frame(&frame).unwrap_or_else(|error| {
                panic!("parent_frame: a decoded frame does not encode: {error}")
            });
            let bytes = encoded.to_bytes();
            let (round_meta, round_body) = frame_parts(&bytes);
            let again =
                decode_parent_frame(round_meta, round_body.to_vec()).unwrap_or_else(|error| {
                    panic!("parent_frame: an encoded frame does not decode: {error}")
                });
            if again != frame {
                panic!("parent_frame: the round trip changed the frame");
            }
            accepted()
        }
    }
}

fn frame_parts(bytes: &[u8]) -> (&[u8], &[u8]) {
    let (header, rest) = bytes.split_at_checked(HEADER_BYTES).unwrap_or_else(|| {
        panic!("parent_frame: an encoded frame is shorter than its header");
    });
    let header: [u8; HEADER_BYTES] = header
        .try_into()
        .expect("the header was split at HEADER_BYTES");
    let sizes = parse_header(header).unwrap_or_else(|error| {
        panic!("parent_frame: an encoded frame header is invalid: {error}")
    });
    rest.split_at_checked(sizes.meta_bytes())
        .unwrap_or_else(|| panic!("parent_frame: an encoded frame is shorter than its metadata"))
}
