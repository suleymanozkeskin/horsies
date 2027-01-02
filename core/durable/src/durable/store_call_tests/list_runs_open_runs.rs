//! The tests of `broker::ops::list_runs::tests::open_runs` that use the layer durable.

use crate::durable_test_support::list_runs::{few_open_runs_below_many_ended_ones, four_runs};
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunStateCode};
use perennial_core_model::wire::forms::broker_ops_list_runs_filter::{OpenWorkflowState, Wanted};
use perennial_core_store::broker::ops::list_runs::statements::OPEN_WORKFLOW_RUNS;
use perennial_core_store::broker::ops::list_runs::{
    RunFilter, RunState, RunsBefore, WorkflowTarget,
};
use perennial_core_store::test_support::list_runs::{
    ids, ids_page_by_page, page_of, rows_left_out, FEW, TOP,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use uuid::Uuid;

fn open_workflows(states: Vec<OpenWorkflowState>, before: RunsBefore) -> RunFilter {
    RunFilter::OpenWorkflowRuns {
        target: WorkflowTarget::EveryWorkflow,
        states: Wanted::new(states).expect("at least one state"),
        before,
    }
}

async fn time_of(client: &tokio_postgres::Client, run: Uuid) -> chrono::DateTime<chrono::Utc> {
    client
        .query_one("SELECT perennial.perennial_uuid_time($1)", &[&run])
        .await
        .expect("the time of the run id")
        .get(0)
}

/// The runs here are active, ending and paused. Each state lists its own runs,
/// and the whole set lists them all, the newest first, also page by page.
#[tokio::test]
async fn the_open_workflow_runs_are_the_runs_of_the_wanted_states() {
    let (h, [first, second, third, paused]) = four_runs().await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    h.command_applies(first, cancel).await;
    let every = open_workflows(OpenWorkflowState::ALL.to_vec(), RunsBefore::NoBound);
    let page = page_of(&h.pool, every.clone(), 10).await;
    let whole = ids(&page);
    assert!(whole.is_sorted_by(|newer, older| newer > older));
    assert_eq!(ids_page_by_page(&h.pool, &every).await, whole);
    for run in [second, third, paused] {
        assert!(whole.contains(&run), "{run} is open");
    }

    for (state, code) in [
        (OpenWorkflowState::Active, WorkflowRunStateCode::Active),
        (OpenWorkflowState::Paused, WorkflowRunStateCode::Paused),
        (OpenWorkflowState::Ending, WorkflowRunStateCode::Ending),
    ] {
        let expected: Vec<Uuid> = whole
            .iter()
            .zip(&page.items)
            .filter(|(_run, item)| item.state == RunState::Workflow(code))
            .map(|(run, _item)| *run)
            .collect();
        let of_state = open_workflows(vec![state], RunsBefore::NoBound);
        assert_eq!(
            ids_page_by_page(&h.pool, &of_state).await,
            expected,
            "{state:?}"
        );
    }
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let bound = RunsBefore::Before(time_of(&client, third).await);
    let older = open_workflows(vec![OpenWorkflowState::Active], bound);
    assert_eq!(ids(&page_of(&h.pool, older, 10).await), [second]);
    h.teardown().await;
}

/// The open workflow runs are found beside many ended ones, in each state and
/// in all of them.
#[tokio::test]
async fn a_set_of_open_workflow_states_does_not_read_the_ended_runs() {
    let (h, client) = few_open_runs_below_many_ended_ones().await;
    for (not_stopped, paused) in [("{1}", "{}"), ("{}", "{2}"), ("{1,4}", "{2}")] {
        let values = format!("NULL, NULL, '{not_stopped}', '{paused}', {TOP}, 11");
        let left_out = rows_left_out(&client, &OPEN_WORKFLOW_RUNS, &values).await;
        assert!(
            left_out <= FEW,
            "not stopped {not_stopped}, paused {paused}: {left_out} rows read in vain"
        );
    }
    h.teardown().await;
}
