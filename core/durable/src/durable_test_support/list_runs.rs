//! Helpers of the tests of `broker::ops::list_runs`.

use crate::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_db::db::TypedStatement;
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::list_runs::{plan_of_page, tick, MANY};
use perennial_core_store::test_support::partitions::covered_workflow_range;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use uuid::Uuid;

pub(crate) fn one_task_graph() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "only",
            GraphTaskNodeSpec::new("t.echo"),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

/// A harness with two runs of `wf.main`, one of `wf.child` and a paused run
/// of `wf.grandchild`, in that order.
pub(crate) async fn four_runs() -> (GraphTestHarness, [Uuid; 4]) {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| Ok(one_task_graph()));
    let first = h.start_graph("wf.main", 1, b"{}").await;
    tick().await;
    let second = h.start_graph("wf.main", 1, b"{}").await;
    tick().await;
    let third = h.start_graph("wf.child", 1, b"{}").await;
    let paused = h.start_graph("wf.grandchild", 1, b"{}").await;
    h.command_applies(paused, WorkflowRunCommandAction::Pause)
        .await;
    (h, [first, second, third, paused])
}

/// The shared buffers that a page reads: the entries that an index scan passes
/// over show here, and in no count of rows.
pub(crate) async fn buffers_read(
    client: &tokio_postgres::Client,
    statement: &TypedStatement,
    values: &str,
) -> i64 {
    let plan = plan_of_page(client, statement, values).await;
    let of_the_page = plan
        .iter()
        .find_map(|line| line.trim().strip_prefix("Buffers: shared "))
        .expect("the buffers of the whole plan");
    of_the_page
        .split([' ', ','])
        .filter_map(|part| part.strip_prefix("hit=").or(part.strip_prefix("read=")))
        .map(|count| count.parse::<i64>().expect("a count of buffers"))
        .sum()
}

/// An active run, a paused run and [`MANY`] newer cancelled runs.
pub(crate) async fn few_open_runs_below_many_ended_ones(
) -> (GraphTestHarness, tokio_postgres::Client) {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| Ok(one_task_graph()));
    let ended = h.start_graph("wf.main", 1, b"{}").await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    h.command_applies(ended, cancel).await;
    h.drive_until_quiescent(None, 20).await;
    let _active = h.start_graph("wf.main", 1, b"{}").await;
    let paused = h.start_graph("wf.main", 1, b"{}").await;
    h.command_applies(paused, WorkflowRunCommandAction::Pause)
        .await;
    tick().await;
    let _covered = covered_workflow_range(&h.pool, h.workflow_class_id, chrono::Utc::now()).await;
    let newer: Vec<Uuid> = (0..MANY)
        .map(|_| mint_workflow_id().expect("a run id"))
        .collect();
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let copied = client
        .execute(
            "INSERT INTO perennial.perennial_workflow_runs \
                 (id, root_workflow_run_id, request_digest, run_trace_id, \
                  started_at, due_at, ended_at, ending_started_at, ended_xact_id, \
                  workflow_version_id, shape_id, open_steps, failed_steps, \
                  next_ended_rank, run_span_id, state, state_change_seq, form, \
                  depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, \
                  wake_up_placement, build_stage, origin, ending_task_policy, \
                  ending_cause, retention_class_id, input) \
             SELECT made.id, made.id, w.request_digest, w.run_trace_id, w.started_at, \
                    w.due_at, w.ended_at, w.ending_started_at, w.ended_xact_id, \
                    w.workflow_version_id, w.shape_id, w.open_steps, w.failed_steps, \
                    w.next_ended_rank, w.run_span_id, w.state, w.state_change_seq, \
                    w.form, w.depth, w.wake_up_state, w.wake_up_crash_count, \
                    w.wake_up_suspect_count, w.wake_up_placement, w.build_stage, \
                    w.origin, w.ending_task_policy, w.ending_cause, \
                    w.retention_class_id, w.input \
             FROM unnest($2::uuid[]) AS made(id) \
             CROSS JOIN perennial.perennial_workflow_runs w \
             WHERE w.id = $1 AND w.ended_at IS NOT NULL",
            &[&ended, &newer],
        )
        .await
        .expect("copy the ended run");
    assert_eq!(usize::try_from(copied).expect("a count"), newer.len());
    client
        .batch_execute("ANALYZE perennial.perennial_workflow_runs")
        .await
        .expect("analyze the runs");
    (h, client)
}

/// The durable function of the tests of the steps and of the children of a run.
pub(crate) const DURABLE: &str = "dur.lists";

pub(crate) const FREE_CHILD: &str = "dur.free_child";
