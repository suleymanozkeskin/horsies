//! `CompiledTypePlan::from_json`: no panic, a typed refusal or a compiled plan
//! whose root index is within its node table.

use perennial_core_model::core::codec::type_plan::CompiledTypePlan;

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "type_plan",
    check,
    tokens: &[
        b"{\"root\":0,\"nodes\":[{\"kind\":\"str\"}]}",
        b"{\"root\":0,\"nodes\":[{\"kind\":\"int\"}]}",
        b"{\"root\":0,\"nodes\":[{\"kind\":\"list\",\"item\":1},{\"kind\":\"bool\"}]}",
        b"{\"root\":0,\"nodes\":[{\"kind\":\"dict\",\"key\":1,\"value\":2},{\"kind\":\"str\"},{\"kind\":\"any\"}]}",
        b"{\"root\":0,\"nodes\":[]}",
        b"{\"root\":9,\"nodes\":[{\"kind\":\"none\"}]}",
        b"{}",
        b"null",
    ],
};

fn check(data: &[u8]) -> Outcome {
    let Ok(text) = std::str::from_utf8(data) else {
        return Outcome::Refused(0);
    };
    match CompiledTypePlan::from_json(text) {
        Err(_) => Outcome::Refused(1),
        Ok(plan) => {
            if plan.root >= plan.nodes.len() {
                panic!(
                    "type_plan: accepted root {} outside {} nodes",
                    plan.root,
                    plan.nodes.len()
                );
            }
            Outcome::Accepted(0)
        }
    }
}
