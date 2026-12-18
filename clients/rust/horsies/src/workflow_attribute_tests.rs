//! `#[horsies::workflow]` on a durable function: the facts it writes into `BODY_FACTS`.

use crate::{
    BodyFacts, DurableFunction, DurableFunctionSpec, NoError, Patch, RunStop, Task, WorkflowContext,
};

const NEW_FLOW: Patch = Patch::new("new-flow");

struct Charge;

impl Task for Charge {
    const NAME: &'static str = "charge";
    type Input = u32;
    type Output = u32;
    type Error = NoError;
    fn spec() -> crate::TaskSpec<Self> {
        unimplemented!("a test of the attribute never builds the spec")
    }
    async fn run(_attempt: crate::Attempt, input: u32) -> Result<u32, crate::AttemptStop<NoError>> {
        Ok(input)
    }
}

struct Billing;

#[crate::workflow]
impl DurableFunction for Billing {
    const NAME: &'static str = "billing";
    const VERSION: u16 = 1;
    type Input = u32;
    type Output = u32;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        unimplemented!("a test of the attribute never builds the spec")
    }
    async fn run(ctx: WorkflowContext, input: u32) -> Result<u32, RunStop<NoError>> {
        if ctx.patch_applies(NEW_FLOW).await {
            let _ = ctx.run_step(Charge::call(input)).await;
        }
        let _ = ctx.patch_applies(Patch::new("inline")).await;
        Ok(input)
    }
}

#[test]
fn the_attribute_writes_the_patches_and_the_step_targets_of_the_body() {
    let facts: BodyFacts = Billing::BODY_FACTS;
    let patches: Vec<&str> = facts.patches().iter().map(Patch::name).collect();
    assert_eq!(patches, ["new-flow", "inline"]);
    assert_eq!(
        facts.step_targets(),
        [crate::registry::WaitTargetData::Task("charge")]
    );
}

#[test]
fn two_equal_workflow_names_pass_the_segment_assertion_and_two_other_names_fail_it() {
    const _: () = BodyFacts::assert_same_workflow("billing", "billing");
    let refused = std::panic::catch_unwind(|| BodyFacts::assert_same_workflow("billing", "other"));
    assert!(refused.is_err());
}
