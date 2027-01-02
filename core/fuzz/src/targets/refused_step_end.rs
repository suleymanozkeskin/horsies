//! `RefusedStepEnd::decode`: no panic on arbitrary bytes; an accepted end
//! encodes and decodes back to the exact same value.

use perennial_core_store::workflow_engine::hooks::refused_step::RefusedStepEnd;

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "refused_step_end",
    check,
    tokens: &[],
};

fn check(data: &[u8]) -> Outcome {
    match RefusedStepEnd::decode(data) {
        Err(_) => Outcome::Refused(0),
        Ok(end) => {
            let borrowed = RefusedStepEnd {
                run: end.run,
                root_workflow_run_id: end.root_workflow_run_id,
                step_seq: end.step_seq,
                ended_at: end.ended_at,
                error: end.error.as_slice(),
                input: end.input.as_slice(),
            };
            let encoded = borrowed.encode();
            let again = RefusedStepEnd::decode(&encoded).unwrap_or_else(|error| {
                panic!("refused_step_end: round trip refused its own encoded bytes: {error}")
            });
            if again != end {
                panic!("refused_step_end: round trip changed the decoded refused step end");
            }
            Outcome::Accepted(0)
        }
    }
}
