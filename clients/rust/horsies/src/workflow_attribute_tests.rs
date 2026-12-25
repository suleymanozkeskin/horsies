//! `#[horsies::workflow]` on a durable function: the facts it writes into `BODY_FACTS`.

use std::time::Duration;

use crate::definitions::{BodyRead, UnnamedTargets};
use crate::{
    BodyFacts, ChangeOf, DurableFunction, DurableFunctionSpec, Execution, NoError, Patch,
    RunDeadline, RunStop, Task, TaskRunId, WorkflowContext,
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

/// Reads a run of each task, one by its definition, and waits on a run that its input names.
macro_rules! observing_function {
    ($function:ident, $name:literal, [$($listed:ident),*]) => {
        struct $function;

        #[crate::workflow]
        impl DurableFunction for $function {
            const NAME: &'static str = $name;
            const VERSION: u16 = 1;
            type Input = TaskRunId;
            type Output = ();
            type Error = NoError;
            fn spec() -> DurableFunctionSpec<Self> {
                DurableFunctionSpec::new(
                    Execution::Shared,
                    RunDeadline::After(Duration::from_secs(60)),
                )
                .retention(crate::Retention::days(1))
                $(.waits_on($listed::definition()))*
            }
            async fn run(ctx: WorkflowContext, run: TaskRunId) -> Result<(), RunStop<NoError>> {
                let _ = ctx.state(&Observed::ref_of(run.clone())).await;
                let other = AlsoObserved::ref_of(run);
                let _ = ctx.wait(ChangeOf::end(&other), Duration::from_secs(1)).await;
                Ok(())
            }
        }
    };
}

macro_rules! observed_task {
    ($task:ident, $name:literal) => {
        struct $task;

        #[crate::task]
        impl Task for $task {
            const NAME: &'static str = $name;
            type Input = u32;
            type Output = u32;
            type Error = NoError;
            fn spec() -> crate::TaskSpec<Self> {
                crate::TaskSpec::new(Execution::Shared, Duration::from_secs(10))
                    .retry(crate::Retry::none())
                    .retention(crate::Retention::days(1))
            }
            async fn run(
                _attempt: crate::Attempt,
                input: u32,
            ) -> Result<u32, crate::AttemptStop<NoError>> {
                Ok(input)
            }
        }
    };
}

observed_task!(Observed, "observed");
observed_task!(AlsoObserved, "also_observed");
observing_function!(ListsNone, "lists_none", []);
observing_function!(ListsTheOther, "lists_the_other", [AlsoObserved]);
observing_function!(ListsTheWritten, "lists_the_written", [Observed]);

/// The details of the `WAIT_TARGETS_NOT_DECLARED` problems of `D`, which must be its only problems.
fn undeclared_in<D: DurableFunction>() -> Vec<String> {
    let definitions = crate::Definitions::new()
        .task::<Observed>()
        .task::<AlsoObserved>()
        .durable_function::<D>();
    match crate::check(&definitions) {
        Ok(_) => Vec::new(),
        Err(refused) => refused
            .problems
            .into_iter()
            .map(|problem| {
                assert_eq!(
                    problem.code,
                    crate::CheckProblemCode::WaitTargetsNotDeclared
                );
                problem.detail
            })
            .collect(),
    }
}

#[test]
fn check_refuses_an_observed_run_whose_written_definition_waits_on_does_not_list() {
    let facts: BodyFacts = ListsNone::BODY_FACTS;
    assert_eq!(
        facts.observed_targets(),
        [crate::registry::WaitTargetData::Task("observed")]
    );
    assert_eq!(facts.unnamed_observed_runs(), UnnamedTargets::Some);

    let none = undeclared_in::<ListsNone>();
    assert_eq!(none.len(), 2, "{none:?}");
    let other = undeclared_in::<ListsTheOther>();
    assert_eq!(other.len(), 1, "{other:?}");
    assert!(
        other[0].contains("waits_on does not list `observed`"),
        "{other:?}"
    );
    // The call on the variable writes no definition: with a list that is not empty, the run decides.
    assert_eq!(undeclared_in::<ListsTheWritten>(), Vec::<String>::new());
}
