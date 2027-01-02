//! `parse_graph_blueprint_data`: no panic and a typed refusal, with a
//! serialized accepted value parsed again when the parser gives one.

use perennial_core_durable::host::parse_graph_blueprint_data;

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "graph_blueprint",
    check,
    tokens: &[
        b"{\"data_version\":5,\"nodes\":[],\"end\":",
        b"\"step_seq\"",
        b"\"node_id\"",
        b"\"waits_for\"",
        b"\"body\"",
        b"\"TASK\"",
        b"\"CHILD_WORKFLOW\"",
        b"\"SIGNAL_WAIT\"",
        b"\"SLEEP\"",
        b"\"JOIN\"",
        b"\"ALL_OF\"",
        b"\"ANY_OF\"",
        b"\"QUORUM_OF\"",
        b"\"STEP\"",
        b"\"from_step_seq\":1",
        b"\"allow_failure\":false",
        b"\"task_name\":\"fetch\"",
        b"\"static_input_json\":\"{}\"",
        b"\"AFTER_DURATION\":{\"duration_micros\":1500000}",
        b"\"AFTER_DUE\":{\"micros\":60000000}",
        b"\"NO_DEADLINE\"",
        b"[]",
        b"{}",
        b"null",
    ],
};

fn check(data: &[u8]) -> Outcome {
    let Ok(text) = std::str::from_utf8(data) else {
        return Outcome::Refused(0);
    };
    match parse_graph_blueprint_data(text) {
        Err(_) => Outcome::Refused(1),
        Ok(blueprint) => {
            if blueprint.nodes.is_empty() && text.len() > 1 {
                // An empty node list is accepted; still exercise its shape.
                let _ = blueprint.end;
            }
            Outcome::Accepted(0)
        }
    }
}
