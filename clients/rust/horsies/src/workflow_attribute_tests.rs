//! `#[horsies::workflow]` on a durable function: the facts it writes into `BODY_FACTS`.

use std::time::Duration;

use crate::definitions::{BodyRead, UnnamedTargets};
use crate::{
    BodyFacts, DurableFunction, DurableFunctionSpec, Execution, NoError, Patch, RunDeadline,
    RunStop, Task, WorkflowContext,
};

const NEW_FLOW: Patch = Patch::new("new-flow");

struct Charge;

#[crate::task]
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

struct Quote;

#[crate::task]
impl Task for Quote {
    const NAME: &'static str = "quote";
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
        let _ = ctx.run_inline_step(Quote::inline_call(input)).await;
        let _ = ctx.patch_applies(Patch::new("inline")).await;
        let _ = ctx.send(Charge::call(input)).await;
        let _ = ctx.start(Billing::call(input)).await;
        Ok(input)
    }
}

#[test]
fn the_attribute_writes_the_patches_and_the_step_targets_of_the_body() {
    let facts: BodyFacts = Billing::BODY_FACTS;
    let patches: Vec<&str> = facts.patches().iter().map(Patch::name).collect();
    assert_eq!(patches, ["new-flow", "inline"]);
    assert_eq!(
        facts.scanned_targets().named,
        [
            crate::registry::WaitTargetData::Task("charge"),
            crate::registry::WaitTargetData::Task("quote"),
        ]
    );
    assert_eq!(facts.inline_targets(), ["quote"]);
    assert_eq!(
        facts.sent_targets(),
        [
            crate::registry::WaitTargetData::Task("charge"),
            crate::registry::WaitTargetData::Workflow("billing"),
        ]
    );
}

#[test]
fn two_equal_workflow_names_pass_the_segment_assertion_and_two_other_names_fail_it() {
    const _: () = BodyFacts::assert_same_workflow("billing", "billing");
    let refused = std::panic::catch_unwind(|| BodyFacts::assert_same_workflow("billing", "other"));
    assert!(refused.is_err());
}

/// A durable function whose body nests groups deeper than the scan walks: 131 nested parentheses.
pub(crate) struct DeepBody;

#[crate::workflow]
impl DurableFunction for DeepBody {
    const NAME: &'static str = "deep_body";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(60)),
        )
    }
    #[rustfmt::skip]
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        let _total: u32 = 1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + (1 + 1))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))));
        Ok(())
    }
}

#[test]
fn a_body_nested_deeper_than_the_scan_walks_is_written_as_cut_short_and_can_call_every_definition()
{
    let facts: BodyFacts = DeepBody::BODY_FACTS;
    assert_eq!(facts.read(), BodyRead::CutShort { depth_limit: 128 });
    let targets = facts.scanned_targets();
    assert_eq!(targets.unnamed_tasks, UnnamedTargets::Some);
    assert_eq!(targets.unnamed_children, UnnamedTargets::Some);
}

#[test]
fn a_body_that_the_scan_read_to_its_end_names_the_targets_it_reads() {
    let facts: BodyFacts = Billing::BODY_FACTS;
    assert_eq!(facts.read(), BodyRead::Finished);
    assert_eq!(facts.scanned_targets().unnamed_tasks, UnnamedTargets::None);
}
