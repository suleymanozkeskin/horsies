//! The lists of the ended runs: every end is in them, a set of ends narrows
//! them, the last end comes first, and a caller says whether child runs are in.

use uuid::Uuid;

use super::super::{
    ChildRuns, RunFilter, RunListCursor, RunSubject, RunsBefore, TaskTarget, Wanted, WorkflowTarget,
};
use super::{
    claimed_waiting_and_cancelled, four_runs, ids, ids_page_by_page, page_of, send_plain, tick,
    DURABLE, FREE_CHILD,
};
use crate::catalog::{EndingTaskPolicy, RunEndKind};
use crate::workflow_engine::durable::{
    DurableBodyError, DurableBodyResult, DurableChildRequest, DurableContext,
};
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::run_end_support::durable_spec;
use crate::workflow_engine::port_tests::support::{GraphTestHarness, HarnessConfig};

fn ended_tasks(ends: Wanted<RunEndKind>, before: RunsBefore) -> RunFilter {
    RunFilter::EndedTaskRuns {
        target: TaskTarget::EveryTask,
        ends,
        before,
    }
}

fn ended_workflows(ends: Wanted<RunEndKind>, children: ChildRuns) -> RunFilter {
    RunFilter::EndedWorkflowRuns {
        target: WorkflowTarget::EveryWorkflow,
        ends,
        children,
        before: RunsBefore::NoBound,
    }
}

fn only(end: RunEndKind) -> Wanted<RunEndKind> {
    Wanted::new(vec![end]).expect("one end")
}

/// The list holds the completed run and the cancelled one, the last end first,
/// and no open run. A set of ends and a time bound each narrow it.
#[tokio::test]
async fn the_ended_task_runs_are_the_runs_of_the_wanted_ends() {
    let (fixture, _claimed, cancelled) = claimed_waiting_and_cancelled().await;
    let pool = &fixture.core;
    tick().await;
    let completed = send_plain(&fixture, "plain_task").await;
    let completed_at = fixture
        .end_task_run_completed(completed, fixture.period_14d_class)
        .await;

    let every = ended_tasks(Wanted::every_end(), RunsBefore::NoBound);
    assert_eq!(
        ids(&page_of(pool, every.clone(), 10).await),
        [completed, cancelled]
    );
    assert_eq!(
        ids_page_by_page(pool, &every).await,
        [completed, cancelled],
        "page by page"
    );
    let first = page_of(pool, every, 1).await;
    assert!(matches!(
        first.next_after,
        Some(RunListCursor::EndedRun { .. })
    ));
    for (end, expected) in [
        (RunEndKind::Completed, vec![completed]),
        (RunEndKind::Cancelled, vec![cancelled]),
        (RunEndKind::Failed, Vec::new()),
        (RunEndKind::DeadlinePassed, Vec::new()),
    ] {
        let of_end = ended_tasks(only(end), RunsBefore::NoBound);
        assert_eq!(ids(&page_of(pool, of_end, 10).await), expected, "{end:?}");
    }
    let source = RunSubject::TaskRun(cancelled);
    let reruns = page_of(pool, RunFilter::RerunsOf { source }, 10).await;
    assert!(reruns.items.is_empty());
    let older = ended_tasks(Wanted::every_end(), RunsBefore::Before(completed_at));
    assert_eq!(ids(&page_of(pool, older, 10).await), [cancelled]);
}

/// The step runs of ended workflow runs are in the list of the steps, not in
/// the list of the ended task runs.
#[tokio::test]
async fn the_ended_task_runs_leave_out_the_runs_of_steps() {
    let (mut h, [first, _, _, _]) = four_runs().await;
    h.register_builder("wf.child", 1, |_| Ok(super::one_task_graph()));
    h.drive_until_quiescent(None, 20).await;
    let steps = page_of(&h.pool, RunFilter::StepsOf { run: first }, 10).await;
    assert_eq!(steps.items[0].end, Some(RunEndKind::Completed));
    let every = ended_tasks(Wanted::every_end(), RunsBefore::NoBound);
    assert!(page_of(&h.pool, every, 10).await.items.is_empty());
    h.teardown().await;
}

async fn one_child(ctx: &mut DurableContext) -> Result<DurableBodyResult, DurableBodyError> {
    let _started = ctx
        .start_child(DurableChildRequest::new(FREE_CHILD, b"{}".to_vec()))
        .await?;
    Ok(DurableBodyResult::Yield)
}

async fn no_step(_ctx: &mut DurableContext) -> Result<DurableBodyResult, DurableBodyError> {
    Ok(DurableBodyResult::Yield)
}

/// An ended child run is in the list only when the caller includes the child
/// runs, and a set of ends narrows both.
#[tokio::test]
async fn the_ended_workflow_runs_hold_child_runs_when_the_caller_includes_them() {
    let child_of = super::WaitTarget::Workflow(FREE_CHILD.to_owned());
    let cfg = HarnessConfig::default()
        .with_workflow(durable_spec(FREE_CHILD).with_step_definitions(Vec::new()))
        .with_workflow(durable_spec(DURABLE).with_step_definitions(vec![child_of]));
    let h = GraphTestHarness::new(cfg).await;
    let parent = h.start_graph(DURABLE, 1, b"{}").await;
    let _turn = h
        .durable_turn_of(DURABLE, |ctx| Box::pin(one_child(ctx)))
        .await;
    let children = page_of(&h.pool, RunFilter::ChildrenOf { parent }, 10).await;
    let child: Uuid = ids(&children)[0];
    let cancel = || WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    // A cancelled durable run ends in its next wake-up.
    h.command_applies(child, cancel()).await;
    let _child_ends = h
        .durable_turn_of(FREE_CHILD, |ctx| Box::pin(no_step(ctx)))
        .await;
    tick().await;
    h.command_applies(parent, cancel()).await;
    let _parent_ends = h
        .durable_turn_of(DURABLE, |ctx| Box::pin(one_child(ctx)))
        .await;

    let with_children = ended_workflows(Wanted::every_end(), ChildRuns::Included);
    let every = ids(&page_of(&h.pool, with_children.clone(), 10).await);
    assert_eq!(every, [parent, child]);
    assert_eq!(ids_page_by_page(&h.pool, &with_children).await, every);
    let left_out = ended_workflows(Wanted::every_end(), ChildRuns::LeftOut);
    assert_eq!(ids(&page_of(&h.pool, left_out, 10).await), [parent]);
    let cancelled = ended_workflows(only(RunEndKind::Cancelled), ChildRuns::Included);
    assert_eq!(ids(&page_of(&h.pool, cancelled, 10).await), every);
    let completed = ended_workflows(only(RunEndKind::Completed), ChildRuns::Included);
    assert!(page_of(&h.pool, completed, 10).await.items.is_empty());
    h.teardown().await;
}
