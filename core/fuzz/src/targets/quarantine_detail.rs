//! `QuarantineDetail::decode`: no panic on arbitrary bytes; a decoded detail
//! re-encodes within bounds and decodes back to itself.

use perennial_core_store::workflow_engine::quarantine::detail::QuarantineDetail;

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "quarantine_detail",
    check,
    tokens: &[
        b"{\"reason\":\"WAKE_UP_CRASH_LIMIT_REACHED\",\"crash_count\":3,\"crash_limit\":3}",
        b"{\"reason\":\"WORKFLOW_CODE_RAISED\",\"place\":\"BODY\",\"message\":\"boom\"}",
        b"{\"reason\":\"JOURNAL_MISMATCH\",\"step_seq\":1,\"cause\":\"diff\",\"code_now\":\"CALL\"}",
        b"{}",
        b"null",
    ],
};

fn check(data: &[u8]) -> Outcome {
    match QuarantineDetail::decode(data) {
        Err(_) => Outcome::Refused(0),
        Ok(detail) => {
            let encoded = detail.encode();
            let again = QuarantineDetail::decode(&encoded).unwrap_or_else(|error| {
                panic!("quarantine_detail: round trip refused its own encoded bytes: {error}")
            });
            if again != detail {
                panic!("quarantine_detail: round trip changed the decoded detail");
            }
            Outcome::Accepted(0)
        }
    }
}
