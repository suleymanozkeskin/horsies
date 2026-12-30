//! The lists of the ended runs: every end is in them, a set of ends narrows them, the last end comes first, and a caller says whether child runs are in.

use crate::durable::frontier::{DurableChildRequest, DurableContext};
use crate::durable::{DurableBodyError, DurableBodyResult};
use crate::durable_test_support::graph_harness::{GraphTestHarness, HarnessConfig};
use crate::durable_test_support::list_runs::{
    buffers_read, few_open_runs_below_many_ended_ones, four_runs, DURABLE, FREE_CHILD,
};
use crate::durable_test_support::run_end::durable_spec;
use perennial_core_model::catalog::{EndingTaskPolicy, RunEndKind};
use perennial_core_model::wire::forms::broker_ops_list_runs_filter::Wanted;
use perennial_core_store::broker::ops::list_runs::statements::{
    ENDED_TASK_RUNS, ENDED_WORKFLOW_RUNS,
};
use perennial_core_store::broker::ops::list_runs::{
    ChildRuns, RunFilter, RunListCursor, RunSubject, RunsBefore, TaskTarget, WorkflowTarget,
};
use perennial_core_store::history::identity::uuid7::mint_task_id;
use perennial_core_store::test_support::list_runs::{
    claimed_waiting_and_cancelled, ids, ids_page_by_page, page_of, rows_left_out, send_plain, tick,
    FEW, MANY,
};
use perennial_core_store::test_support::partitions::covered_task_range;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use uuid::Uuid;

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
    h.register_builder("wf.child", 1, |_| {
        Ok(crate::durable_test_support::list_runs::one_task_graph())
    });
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
    let child_of =
        perennial_core_model::core::declarations::WaitTarget::Workflow(FREE_CHILD.to_owned());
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

/// A start of a page above every end, and one at the ends of a week ago, as SQL
/// values: the end time, the end position, the run and the class.
const NEWEST_END: &str = "'infinity'::timestamptz, 9223372036854775807, \
                          'ffffffff-ffff-ffff-ffff-ffffffffffff', 32767::int2";

const A_WEEK_AGO: &str = "now() - interval '7 days', '-9223372036854775808'::int8, \
                          '00000000-0000-0000-0000-000000000000', '-32768'::int2";

/// A list whose time bound is a week back starts at the ends of that time: it
/// reads none of the many newer ends, and no more buffers than the newest page.
#[tokio::test]
async fn a_list_of_task_runs_that_ended_before_last_week_does_not_read_the_newer_ends() {
    let fixture =
        perennial_core_store::test_support::task_send_fixture::TaskSendFixture::new().await;
    let run = send_plain(&fixture, "plain_task").await;
    let _ended_at = fixture
        .end_task_run_completed(run, fixture.period_14d_class)
        .await;
    let client = perennial_core_store::test_support::connect(fixture.pool.url()).await;
    let _covered =
        covered_task_range(&fixture.core, fixture.period_14d_class, chrono::Utc::now()).await;
    for (rows, age_in_days) in [(MANY, 0), (3, 8)] {
        let made: Vec<Uuid> = (0..rows)
            .map(|_| mint_task_id().expect("a run id"))
            .collect();
        client
            .execute(
                "INSERT INTO perennial.perennial_task_run_ends ( \
                     task_run_id, xact_id, ended_at, claimed_at, began_at, claim_generation, \
                     worker_id, task_name_id, final_attempt, claims, ended_how, outcome, ended_by, \
                     retention_class_id, origin, result \
                 ) SELECT made.id, e.xact_id, e.ended_at - age.days, e.claimed_at - age.days, \
                          e.began_at - age.days, e.claim_generation, e.worker_id, e.task_name_id, \
                          e.final_attempt, e.claims, e.ended_how, e.outcome, e.ended_by, \
                          e.retention_class_id, e.origin, e.result \
                   FROM perennial.perennial_task_run_ends e, unnest($1::uuid[]) AS made(id), \
                        (SELECT make_interval(days => $2) AS days) age \
                   WHERE e.task_run_id = $3",
                &[&made, &age_in_days, &run],
            )
            .await
            .expect("make ends");
    }
    client
        .batch_execute("ANALYZE perennial.perennial_task_run_ends")
        .await
        .expect("analyze the ends");

    let page = |start| format!("NULL, '{{1,2,3,4}}', {start}, 11");
    let left_out = rows_left_out(&client, &ENDED_TASK_RUNS, &page(A_WEEK_AGO)).await;
    assert!(left_out <= FEW, "{left_out} newer ends read in vain");
    let newest = buffers_read(&client, &ENDED_TASK_RUNS, &page(NEWEST_END)).await;
    let last_week = buffers_read(&client, &ENDED_TASK_RUNS, &page(A_WEEK_AGO)).await;
    assert!(
        last_week <= newest + FEW,
        "{last_week} buffers a week back, {newest} for the newest page"
    );
}

/// The same for the workflow runs, with and without the child runs.
#[tokio::test]
async fn a_list_of_workflow_runs_that_ended_before_last_week_does_not_read_the_newer_ends() {
    let (h, client) = few_open_runs_below_many_ended_ones().await;
    for children in [false, true] {
        let page = |start| format!("NULL, NULL, '{{7,8,9,10}}', {children}, {start}, 11");
        let left_out = rows_left_out(&client, &ENDED_WORKFLOW_RUNS, &page(A_WEEK_AGO)).await;
        assert!(left_out <= FEW, "{left_out} newer ends read in vain");
        let newest = buffers_read(&client, &ENDED_WORKFLOW_RUNS, &page(NEWEST_END)).await;
        let last_week = buffers_read(&client, &ENDED_WORKFLOW_RUNS, &page(A_WEEK_AGO)).await;
        assert!(
            last_week <= newest + FEW,
            "{last_week} buffers a week back, {newest} for the newest page"
        );
    }
    h.teardown().await;
}

/// The index entries that the row of an ended run has in its partition.
async fn index_entries_of_end(client: &tokio_postgres::Client, run: Uuid) -> i64 {
    let leaf: String = client
        .query_one(
            "SELECT tableoid::regclass::text FROM perennial.perennial_task_run_ends \
             WHERE task_run_id = $1",
            &[&run],
        )
        .await
        .expect("the partition of the end")
        .get(0);
    let predicates = client
        .query(
            "SELECT coalesce(pg_get_expr(i.indpred, i.indrelid), 'true') \
             FROM pg_index i WHERE i.indrelid = $1::text::regclass",
            &[&leaf],
        )
        .await
        .expect("the indexes of the partition");
    let mut entries = 0;
    for row in predicates {
        let predicate: String = row.get(0);
        let sql = format!("SELECT count(*) FROM {leaf} WHERE task_run_id = $1 AND ({predicate})");
        let of_the_index: i64 = client
            .query_one(&sql, &[&run])
            .await
            .expect("count the entries")
            .get(0);
        entries += of_the_index;
    }
    entries
}

/// The end of a task run costs two index entries, its key and the list of the
/// ended runs, whatever the end; the end of a step costs its key alone.
#[tokio::test]
async fn the_end_of_a_task_run_writes_two_index_entries_and_the_end_of_a_step_one() {
    let (fixture, _claimed, cancelled) = claimed_waiting_and_cancelled().await;
    let completed = send_plain(&fixture, "plain_task").await;
    let _ended_at = fixture
        .end_task_run_completed(completed, fixture.period_14d_class)
        .await;
    let client = perennial_core_store::test_support::connect(fixture.pool.url()).await;
    assert_eq!(index_entries_of_end(&client, completed).await, 2);
    assert_eq!(index_entries_of_end(&client, cancelled).await, 2);

    let (mut h, [first, _, _, _]) = four_runs().await;
    h.register_builder("wf.child", 1, |_| {
        Ok(crate::durable_test_support::list_runs::one_task_graph())
    });
    h.drive_until_quiescent(None, 20).await;
    let steps = page_of(&h.pool, RunFilter::StepsOf { run: first }, 10).await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    assert_eq!(index_entries_of_end(&client, ids(&steps)[0]).await, 1);
    h.teardown().await;
}
