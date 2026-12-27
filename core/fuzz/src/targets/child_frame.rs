//! The child frame decoder: no panic on any metadata and body, and a decoded
//! frame encodes and decodes to the same frame.

use perennial_core::frame_protocol::{
    decode_child_frame, encode_child_frame, parse_header, HEADER_BYTES,
};

use crate::{
    targets::{accepted, refused, split_meta_body},
    Outcome, Target,
};

pub const TARGET: Target = Target {
    name: "child_frame",
    check,
    tokens: &[
        b"{\"kind\":\"ready\",\"protocol\":",
        b"{\"kind\":\"boot_failed\"",
        b"{\"kind\":\"result\"",
        b"{\"kind\":\"body_returned\"",
        b"{\"kind\":\"left_work_ended\"",
        b"{\"kind\":\"left_work_stuck\"",
        b"{\"kind\":\"shared_result\"",
        b"{\"kind\":\"deadline_fired\"",
        b"{\"kind\":\"second_cancel\"",
        b"{\"kind\":\"cancel_fired\"",
        b"{\"kind\":\"run_cancelled\"",
        b"{\"kind\":\"run_stuck\"",
        b"{\"kind\":\"leftover_cancel\"",
        b"{\"kind\":\"leftover_stuck\"",
        b"{\"kind\":\"end_progress\"",
        b"{\"kind\":\"isolated_end_path\"",
        b"{\"kind\":\"loop_blocked\"",
        b"{\"kind\":\"handler_stats\"",
        b"{\"kind\":\"notice_events\"",
        b"{\"kind\":\"wake_up_ended\"",
        b"{\"kind\":\"wake_up_end_not_written\"",
        b"{\"kind\":\"wake_up_code_missing\"",
        b"{\"kind\":\"wake_up_stuck\"",
        b"{\"kind\":\"attempt_call\"",
        b"\"kind\":\"",
        b"\"rss_mb\":",
        b"\"task_id\":\"0190f5a2-7b1c-7d3e-8f00-000000000001\"",
        b"\"started_at\":",
        b"\"end\":",
        b"null",
    ],
};

fn check(data: &[u8]) -> Outcome {
    let (meta, body) = split_meta_body(data);
    match decode_child_frame(meta, body.to_vec()) {
        Err(_) => refused(),
        Ok(frame) => {
            let encoded = encode_child_frame(&frame).unwrap_or_else(|error| {
                panic!("child_frame: a decoded frame does not encode: {error}")
            });
            let bytes = encoded.to_bytes();
            let (round_meta, round_body) = frame_parts(&bytes);
            let again =
                decode_child_frame(round_meta, round_body.to_vec()).unwrap_or_else(|error| {
                    panic!("child_frame: an encoded frame does not decode: {error}")
                });
            if again != frame {
                panic!("child_frame: the round trip changed the frame");
            }
            accepted()
        }
    }
}

fn frame_parts(bytes: &[u8]) -> (&[u8], &[u8]) {
    let (header, rest) = bytes.split_at_checked(HEADER_BYTES).unwrap_or_else(|| {
        panic!("child_frame: an encoded frame is shorter than its header");
    });
    let header: [u8; HEADER_BYTES] = header
        .try_into()
        .expect("the header was split at HEADER_BYTES");
    let sizes = parse_header(header)
        .unwrap_or_else(|error| panic!("child_frame: an encoded frame header is invalid: {error}"));
    rest.split_at_checked(sizes.meta_bytes())
        .unwrap_or_else(|| panic!("child_frame: an encoded frame is shorter than its metadata"))
}
