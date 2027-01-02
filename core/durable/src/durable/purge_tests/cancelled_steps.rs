//! The step reads of an ended run that a purge has removed in part. The purge deletes the task runs of
//! a large tree and its child runs before the root, so the root is readable without them.

use std::num::NonZeroU32;

use uuid::Uuid;

use super::main_paths::first_purging_pass;
use crate::durable::graph_steps::execute_graph_wake_up;
use crate::durable_test_support::graph_harness::GraphTestHarness;
use crate::durable_test_support::purge_runs::{
    harness, move_clock_past_the_period, CHILD, HOLD, MAIN,
};
use perennial_core_model::catalog::{CancelCause, EndingTaskPolicy, WorkflowRunState};
use perennial_core_model::refusal::{Refusal, RefusalKind, RegisteredName, WorkflowRunId};
use perennial_core_operations::operations::reads::answers::StepsPage;
use perennial_core_operations::operations::reads::paging::PageAsked;
use perennial_core_operations::operations::reads::steps::{ReadStep, ReadSteps};
use perennial_core_operations::operations::reads::target::ExpectedDefinition;
use perennial_core_operations::operations::reads::tests::support::{connect_plain, run};
use perennial_core_operations::operations::wire::families::reads::{
    PageSize, StepAddress, StepDefinition,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::public_state::{PublicStepOutcome, PublicWorkflowStep};
use perennial_core_store::broker::workflow_reads::StepSelector;
use perennial_core_store::history::purge::PurgeOptions;
use perennial_core_store::workflow_engine::expected_run::ExpectedForm;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;

/// The task of each step of [`three_tasks`].
const TASK: &str = "t.a";

fn three_tasks() -> GraphBlueprint {
    let node =
        |seq: i32, name: &str| GraphNodeSpec::task(seq, name, GraphTaskNodeSpec::new(TASK), vec![]);
    GraphBlueprint {
        nodes: vec![node(1, "a"), node(2, "b"), node(3, "c")],
        end: GraphEndRule::all_of(None, (1..=3).map(GraphEdge::succeeded).collect()),
    }
}

fn one_child() -> GraphBlueprint {
    let child = GraphChildNodeSpec::new(CHILD);
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::child(1, "kid", child, vec![])],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
    }
}

async fn wake_up(h: &GraphTestHarness, workflow: &str) {
    let begun = h.begin_next_wake_up_of(workflow).await;
    let _end = execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    )
    .await
    .expect("the graph wake-up");
}

async fn cancel(h: &GraphTestHarness, workflow_run: Uuid) {
    let running_steps = EndingTaskPolicy::WaitingOrClaimedOnly;
    h.command_applies(
        workflow_run,
        WorkflowRunCommandAction::Cancel { running_steps },
    )
    .await;
}

async fn assert_cancelled(h: &GraphTestHarness, workflow_run: Uuid) {
    let state = h.read_run(workflow_run, None).await.run.state;
    assert_eq!(state, WorkflowRunState::Cancelled);
}

/// A run of three open task steps that a cancel ended before an attempt began.
async fn cancelled_run_of_three_tasks() -> (GraphTestHarness, Uuid) {
    let mut h = harness().await;
    h.register_builder(MAIN, 1, |_| Ok(three_tasks()));
    let root = h.start_graph(MAIN, 1, b"{}").await;
    wake_up(&h, MAIN).await;
    cancel(&h, root).await;
    wake_up(&h, MAIN).await;
    assert_cancelled(&h, root).await;
    (h, root)
}

/// Commits the first delete transaction of a purge that removes one run at a time. An open run pins the
/// range, so the range stays.
async fn purge_the_first_run(h: &GraphTestHarness) {
    let _pinning = h.start_graph(HOLD, 1, b"{}").await;
    let _report = h.drive_until_quiescent(None, 20).await;
    move_clock_past_the_period(h).await;
    let one_by_one = PurgeOptions {
        workflow_runs_per_batch: NonZeroU32::MIN,
        task_runs_per_batch: NonZeroU32::MIN,
        max_batches_per_pass: NonZeroU32::MIN,
        ..PurgeOptions::default()
    };
    let pool = session_core_pool_for_test_url(h.db.url(), 4);
    let _purged = first_purging_pass(&pool, &one_by_one).await;
    pool.close();
}

async fn first_steps(on: &Connected, root: Uuid, count: usize) -> Result<StepsPage, Refusal> {
    let read = ReadSteps {
        run: WorkflowRunId::new(root),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        page: PageAsked {
            size: PageSize::new(count).expect("a page size"),
            after: None,
        },
    };
    run(on, read).await
}

async fn task_step(on: &Connected, root: Uuid, seq: i32) -> Result<PublicWorkflowStep, Refusal> {
    let read = ReadStep {
        run: WorkflowRunId::new(root),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        step: StepAddress(StepSelector::BySeq(seq)),
        definition: StepDefinition::Task(RegisteredName::new(TASK.to_owned()).expect("a name")),
    };
    run(on, read).await
}

/// The task runs of the steps of `root` by step, and whether the end of each one is stored.
async fn ends_of_steps(h: &GraphTestHarness, root: Uuid) -> Vec<(i32, Uuid, bool)> {
    let sql = "SELECT s.step_seq, s.task_run_id, \
                      EXISTS (SELECT FROM perennial.perennial_task_run_ends e \
                              WHERE e.task_run_id = s.task_run_id) \
               FROM perennial.perennial_workflow_run_steps s \
               WHERE s.workflow_run_id = $1 ORDER BY s.step_seq";
    let rows =
        h.db.client()
            .query(sql, &[&root])
            .await
            .expect("read the steps");
    rows.iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

fn assert_refused_for<A: std::fmt::Debug>(
    read: Result<A, Refusal>,
    kind: &RefusalKind,
    task_run: Uuid,
) {
    let refusal = read.expect_err("the end of the task run is gone");
    assert_eq!(&refusal.kind, kind);
    let detail = refusal.detail.as_str();
    assert!(detail.contains(&task_run.to_string()), "{detail}");
}

fn cancel_cause_of(step: &PublicWorkflowStep) -> Option<CancelCause> {
    match &step.outcome {
        Some(PublicStepOutcome::Cancelled { cause }) => Some(*cause),
        _ => None,
    }
}

#[tokio::test]
async fn a_cancelled_step_whose_task_run_the_purge_removed_names_the_retention() {
    let (h, root) = cancelled_run_of_three_tasks().await;
    purge_the_first_run(&h).await;
    let ends = ends_of_steps(&h, root).await;
    let removed: Vec<_> = ends.iter().filter(|(_, _, stored)| !stored).collect();
    let [(gone_step, gone_task_run, _)] = removed[..] else {
        panic!("the first transaction removes one task run: {ends:?}");
    };

    let on = connect_plain(h.db.url()).await;
    let by_retention = RefusalKind::RunDroppedByRetention;
    assert_refused_for(
        first_steps(&on, root, 10).await,
        &by_retention,
        *gone_task_run,
    );
    assert_refused_for(
        task_step(&on, root, *gone_step).await,
        &by_retention,
        *gone_task_run,
    );
    for (seq, _, _) in ends.iter().filter(|(_, _, stored)| *stored) {
        let step = task_step(&on, root, *seq)
            .await
            .expect("a step whose end is stored");
        assert_eq!(
            cancel_cause_of(&step),
            Some(CancelCause::CancelledByWorkflowEnding)
        );
    }
    h.teardown().await;
}

/// The page reads one step more than it gives: that step does not refuse the page.
#[tokio::test]
async fn an_end_that_was_not_removed_by_retention_refuses_only_the_page_of_its_step() {
    let (h, root) = cancelled_run_of_three_tasks().await;
    let (_, last_task_run, _) = ends_of_steps(&h, root).await[2];
    let delete = "DELETE FROM perennial.perennial_task_run_ends WHERE task_run_id = $1";
    let deleted = h.db.client().execute(delete, &[&last_task_run]).await;
    assert_eq!(deleted.expect("delete the end"), 1);

    let on = connect_plain(h.db.url()).await;
    let outside = RefusalKind::RunDroppedOutsideRetention;
    assert_refused_for(first_steps(&on, root, 3).await, &outside, last_task_run);
    assert_refused_for(task_step(&on, root, 3).await, &outside, last_task_run);
    let page = first_steps(&on, root, 2)
        .await
        .expect("the page before the step");
    let causes: Vec<_> = page.items.iter().map(cancel_cause_of).collect();
    assert_eq!(
        causes,
        vec![Some(CancelCause::CancelledByWorkflowEnding); 2]
    );
    h.teardown().await;
}

/// The row of the step keeps the cause of its child, so the read needs no row of the child run.
#[tokio::test]
async fn a_cancelled_child_step_keeps_its_cause_when_the_purge_removed_the_child() {
    let mut h = harness().await;
    h.register_builder(MAIN, 1, |_| Ok(one_child()));
    let root = h.start_graph(MAIN, 1, b"{}").await;
    wake_up(&h, MAIN).await;
    wake_up(&h, CHILD).await;
    cancel(&h, root).await;
    wake_up(&h, MAIN).await;
    wake_up(&h, CHILD).await;
    wake_up(&h, MAIN).await;
    assert_cancelled(&h, root).await;

    let on = connect_plain(h.db.url()).await;
    let before = first_steps(&on, root, 10).await.expect("the steps");
    assert_eq!(
        cancel_cause_of(&before.items[0]),
        Some(CancelCause::CancelledByParent)
    );
    let child = before.items[0].child_workflow_run_id.expect("a child run");
    purge_the_first_run(&h).await;
    let count = "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1";
    let left =
        h.db.client()
            .query_one(count, &[&child])
            .await
            .expect("count the child");
    assert_eq!(
        left.get::<_, i64>(0),
        0,
        "the first transaction removes the child run"
    );

    let after = first_steps(&on, root, 10).await.expect("the steps");
    assert_eq!(after.items, before.items);
    h.teardown().await;
}

/// A run of three task steps that all completed.
async fn completed_run_of_three_tasks() -> (GraphTestHarness, Uuid) {
    let mut h = harness().await;
    h.register_builder(MAIN, 1, |_| Ok(three_tasks()));
    let root = h.start_graph(MAIN, 1, b"{}").await;
    let _report = h.drive_until_quiescent(None, 20).await;
    let state = h.read_run(root, None).await.run.state;
    assert_eq!(state, WorkflowRunState::Completed);
    (h, root)
}

/// The value of a task step is on the end row of its task run. After the purge removed that
/// row, the read of the step names the retention, and the page of the steps still shows that
/// the step succeeded: a page shows no value.
#[tokio::test]
async fn a_succeeded_step_whose_task_run_the_purge_removed_names_the_retention_only_for_its_value()
{
    let (h, root) = completed_run_of_three_tasks().await;
    let on = connect_plain(h.db.url()).await;
    let before = first_steps(&on, root, 10).await.expect("the steps");
    purge_the_first_run(&h).await;
    let ends = ends_of_steps(&h, root).await;
    let removed: Vec<_> = ends.iter().filter(|(_, _, stored)| !stored).collect();
    let [(gone_step, gone_task_run, _)] = removed[..] else {
        panic!("the first transaction removes one task run: {ends:?}");
    };

    let by_retention = RefusalKind::RunDroppedByRetention;
    assert_refused_for(
        task_step(&on, root, *gone_step).await,
        &by_retention,
        *gone_task_run,
    );
    let after = first_steps(&on, root, 10).await.expect("the page");
    let states = |page: &StepsPage| -> Vec<_> {
        page.items
            .iter()
            .map(|step| (step.step_seq, step.state))
            .collect()
    };
    assert_eq!(states(&after), states(&before));
    for (step, shown) in before.items.iter().zip(&after.items) {
        if step.step_seq != *gone_step {
            assert_eq!(shown, step, "a step whose end is stored");
        }
    }
    h.teardown().await;
}
