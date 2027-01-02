//! `EndHookReference::decode`: no panic on arbitrary bytes; an accepted
//! reference encodes and decodes back to the exact same value.

use perennial_core_store::workflow_engine::hooks::reference::EndHookReference;

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "end_hook_reference",
    check,
    tokens: &[],
};

fn check(data: &[u8]) -> Outcome {
    match EndHookReference::decode(data) {
        Err(_) => Outcome::Refused(0),
        Ok(reference) => {
            let encoded = reference.encode();
            let again = EndHookReference::decode(&encoded).unwrap_or_else(|error| {
                panic!("end_hook_reference: round trip refused its own encoded bytes: {error}")
            });
            if again != reference {
                panic!("end_hook_reference: round trip changed the decoded reference");
            }
            Outcome::Accepted(0)
        }
    }
}
