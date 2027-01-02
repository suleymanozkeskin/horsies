//! `decode_input_envelope` and `decode_framed_rerun_input`: no panic on
//! arbitrary version, digest, and payload bytes, or when the SHA-256 digest
//! matches the payload.

use perennial_core_store::history::rerun::input_envelope::{
    decode_framed_rerun_input, decode_input_envelope,
};
use sha2::{Digest, Sha256};

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "input_envelope",
    check,
    tokens: &[
        b"{\"args\":[],\"kwargs\":{},\"options\":null}",
        b"{\"input\":{\"key\":\"a\"},\"options\":null}",
        b"{\"input\":{},\"options\":{\"priority\":1}}",
        b"[]",
        b"{}",
        b"null",
    ],
};

fn check(data: &[u8]) -> Outcome {
    let Some((&header, payload)) = data.split_first() else {
        return Outcome::Refused(0);
    };
    let version = i16::from(header & 0x03);
    let mode = header & 0x04;
    let use_matching_digest = (header & 0x08) != 0;
    let computed = Sha256::digest(payload);
    let digest: &[u8] = if use_matching_digest {
        computed.as_slice()
    } else {
        payload.get(..32).unwrap_or(payload)
    };
    let ok = match mode {
        0 => decode_input_envelope(version, payload, digest).is_ok(),
        _ => decode_framed_rerun_input(version, payload, digest).is_ok(),
    };
    if ok && !use_matching_digest && computed.as_slice() != digest {
        panic!("input_envelope: accepted payload whose digest did not match");
    }
    match ok {
        true => Outcome::Accepted(header & 0x0f),
        false => Outcome::Refused(header & 0x0f),
    }
}
