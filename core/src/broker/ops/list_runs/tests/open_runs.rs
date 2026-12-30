//! The lists of the open runs: a set of states is the union of its states, page
//! by page, and each state is read from the index that holds it.

use uuid::Uuid;

use super::super::statements::{OPEN_TASK_RUNS, OPEN_WORKFLOW_RUNS};
use super::super::{RunFilter, RunState, RunsBefore, TaskTarget, WorkflowTarget};
use super::{
    claim_one, claimed_waiting_and_cancelled, few_open_runs_below_many_ended_ones, four_runs, ids,
    ids_page_by_page, page_of, rows_left_out, send_plain, tick, FEW, MANY, TOP,
};
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunStateCode};
use perennial_core_model::wire::forms::broker_ops_list_runs_filter::{
    NothingWanted, OpenTaskState, OpenWorkflowState, Wanted,
};

fn open_tasks(target: TaskTarget, states: Vec<OpenTaskState>, before: RunsBefore) -> RunFilter {
    RunFilter::OpenTaskRuns {
        target,
        states: Wanted::new(states).expect("at least one state"),
        before,
    }
}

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

#[test]
fn a_set_of_states_names_at_least_one() {
    assert_eq!(Wanted::<OpenTaskState>::new(Vec::new()), Err(NothingWanted));
}

/// The list of every open state holds the claimed and the waiting run and not
/// the ended one, the newest first, also page by page. One state, another task
/// and a time bound each narrow it.
#[tokio::test]
async fn the_open_task_runs_are_the_runs_of_the_wanted_states() {
    let (fixture, claimed, cancelled) = claimed_waiting_and_cancelled().await;
    let pool = &fixture.core;
    let every = open_tasks(
        TaskTarget::EveryTask,
        OpenTaskState::ALL.to_vec(),
        RunsBefore::NoBound,
    );
    let whole = ids(&page_of(pool, every.clone(), 10).await);
    assert_eq!(whole.len(), 2, "{whole:?}");
    assert!(whole.contains(&claimed) && !whole.contains(&cancelled));
    assert!(whole.is_sorted_by(|newer, older| newer > older));
    assert_eq!(ids_page_by_page(pool, &every).await, whole);

    let of_states = |states| open_tasks(TaskTarget::EveryTask, states, RunsBefore::NoBound);
    let held = vec![OpenTaskState::Running, OpenTaskState::Claimed];
    assert_eq!(ids(&page_of(pool, of_states(held), 10).await), [claimed]);
    let waiting = ids(&page_of(pool, of_states(vec![OpenTaskState::Waiting]), 10).await);
    assert_eq!(waiting.len(), 1);
    assert_ne!(waiting, [claimed]);
    let parked = of_states(vec![OpenTaskState::WaitsForWorkflowRun]);
    assert!(page_of(pool, parked, 10).await.items.is_empty());

    let another = TaskTarget::Task {
        name: "no_such_task".to_owned(),
    };
    let of_another = open_tasks(another, OpenTaskState::ALL.to_vec(), RunsBefore::NoBound);
    assert!(page_of(pool, of_another, 10).await.items.is_empty());
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let newest = time_of(&client, whole[0]).await;
    let older = open_tasks(
        TaskTarget::EveryTask,
        OpenTaskState::ALL.to_vec(),
        RunsBefore::Before(newest),
    );
    assert_eq!(ids(&page_of(pool, older, 10).await), whole[1..]);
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
    let client = crate::test_support::connect(h.db.url()).await;
    let bound = RunsBefore::Before(time_of(&client, third).await);
    let older = open_workflows(vec![OpenWorkflowState::Active], bound);
    assert_eq!(ids(&page_of(&h.pool, older, 10).await), [second]);
    h.teardown().await;
}

/// The held and the parked entries are found beside many waiting ones, alone
/// and together.
#[tokio::test]
async fn a_list_of_few_open_task_runs_does_not_read_the_waiting_entries() {
    let fixture = TaskSendFixture::new().await;
    let _run = send_plain(&fixture, "plain_task").await;
    claim_one(&fixture).await;
    tick().await;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let entries = "INSERT INTO perennial.perennial_attempt_queue ( \
             task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
             origin, suspect_count, retention_class_id, parked_at \
         ) SELECT gen_random_uuid(), q.due_at, q.route_id, q.task_name_id, q.priority, $2, 1, 0, \
                  1, 0, q.retention_class_id, CASE WHEN $2 = 4::int2 THEN q.due_at END \
           FROM perennial.perennial_attempt_queue q, generate_series(1, $1) \
           WHERE q.state = 2";
    for (rows, state) in [(MANY, 1_i16), (3, 4)] {
        client
            .execute(entries, &[&rows, &state])
            .await
            .expect("make entries");
    }
    client
        .batch_execute("ANALYZE perennial.perennial_attempt_queue")
        .await
        .expect("analyze the entries");

    for (parked, held) in [("{}", "{2,3,5}"), ("{4}", "{}"), ("{4}", "{2}")] {
        let values = format!("NULL, '{{}}', '{parked}', '{held}', {TOP}, 11");
        let left_out = rows_left_out(&client, &OPEN_TASK_RUNS, &values).await;
        assert!(
            left_out <= FEW,
            "parked {parked}, held {held}: {left_out} rows read in vain"
        );
    }
    let every = format!("NULL, '{{1,6,7}}', '{{4}}', '{{2,3,5}}', {TOP}, 11");
    let left_out = rows_left_out(&client, &OPEN_TASK_RUNS, &every).await;
    assert!(left_out <= FEW, "every state: {left_out}");

    let near_the_end: Uuid = client
        .query_one(
            "SELECT task_run_id FROM perennial.perennial_attempt_queue ORDER BY task_run_id \
             OFFSET 2 LIMIT 1",
            &[],
        )
        .await
        .expect("an open run near the end of the list")
        .get(0);
    let last_page =
        format!("NULL, '{{1,6,7}}', '{{4}}', '{{2,3,5}}', '{near_the_end}', 32767::int2, 11");
    let left_out = rows_left_out(&client, &OPEN_TASK_RUNS, &last_page).await;
    assert!(left_out <= FEW, "the last page: {left_out}");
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
