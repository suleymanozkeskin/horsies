//! `parse_cancel_notice`: no panic on arbitrary UTF-8 payloads; an accepted
//! notice always carries a positive claim generation.

use perennial_core_worker::worker::cancel_router::parse_cancel_notice;

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "cancel_notice",
    check,
    tokens: &[
        b"0192f6a1-7b3c-7d4e-8f00-0123456789ab 1",
        b"0192f6a1-7b3c-7d4e-8f00-0123456789ab 42 3",
        b"0192f6a1-7b3c-7d4e-8f00-0123456789ab 0",
        b"not-a-uuid 1",
    ],
};

fn check(data: &[u8]) -> Outcome {
    let Ok(text) = std::str::from_utf8(data) else {
        return Outcome::Refused(0);
    };
    match parse_cancel_notice(text) {
        Err(_) => Outcome::Refused(1),
        Ok(notice) => {
            if notice.key.claim_generation <= 0 {
                panic!(
                    "cancel_notice: accepted non-positive claim_generation {}",
                    notice.key.claim_generation
                );
            }
            Outcome::Accepted(0)
        }
    }
}
