//! `decode_step_error_envelope` and `decode_end_join_not_met_detail`: no panic
//! on arbitrary bytes; typed refusal or a valid envelope and optional detail.

use perennial_core_store::workflow_engine::args_merge::{
    decode_end_join_not_met_detail, decode_step_error_envelope,
};

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "step_error_envelope",
    check,
    tokens: &[
        b"HSTE\x01",
        b"HSTE\x01\x00\x00\x00\x04BOOM\x00\x00",
        b"END_JOIN_NOT_MET",
    ],
};

fn check(data: &[u8]) -> Outcome {
    match decode_step_error_envelope(data) {
        Err(_) => Outcome::Refused(0),
        Ok(envelope) => {
            let _ = decode_end_join_not_met_detail(&envelope);
            Outcome::Accepted(0)
        }
    }
}
