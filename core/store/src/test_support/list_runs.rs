//! Helpers of the tests of `broker::ops::list_runs`.

use crate::broker::claims::{
    claim_attempts, ClaimAttemptsRequest, ClaimRouteInput, SkippedTaskNameIds,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::ops::list_runs::{list_runs, RunFilter, RunListRequest, RunPage, RunSubject};
use crate::broker::task_run_cancel::{cancel_task_run, CancelScope, TaskRunCancel};
use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::history::identity::uuid7::mint_workflow_id;
use crate::test_support::registries::registration_of;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::workflow_engine::lifecycle::CommandIssuer;
use perennial_core_db::db::{ParameterType, TypedStatement};
use perennial_core_model::core::task::execution::ExecutionMode;
use std::time::Duration;
use uuid::Uuid;

pub fn request(filter: RunFilter, size: usize) -> RunListRequest {
    RunListRequest::new(filter, size, None).expect("a valid request")
}

/// A short pause so that two ids minted in turn sort in that order.
pub async fn tick() {
    tokio::time::sleep(Duration::from_millis(3)).await;
}

pub fn ids(page: &RunPage) -> Vec<Uuid> {
    page.items
        .iter()
        .map(|item| match item.subject {
            RunSubject::TaskRun(id) | RunSubject::WorkflowRun(id) => id,
        })
        .collect()
}

pub async fn page_of(
    pool: &perennial_core_db::db::CorePool,
    filter: RunFilter,
    size: usize,
) -> RunPage {
    list_runs(pool, StatementLog::Off, &request(filter, size))
        .await
        .expect("list the runs")
}

pub async fn send_plain(fixture: &TaskSendFixture, name: &str) -> Uuid {
    let item = TaskSendItem::new(name, fixture.period_14d_class, br#"{"n":1}"#.to_vec());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let sent = send_task(
        &fixture.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send");
    match sent.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

pub(crate) async fn claim_one(fixture: &TaskSendFixture) {
    let queue = fixture.ids.queues["default"];
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let route: i32 = client
        .query_one(
            "SELECT route_id FROM perennial.perennial_claim_routes \
             WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
            &[&queue],
        )
        .await
        .expect("route")
        .get(0);
    let claimed = claim_attempts(
        &fixture.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&fixture.core, fixture.ids.worker_id).await,
            routes: vec![ClaimRouteInput {
                route_id: route,
                queue_id: queue,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim");
    assert_eq!(claimed.claimed.len(), 1);
}

/// The id of the one attempt entry in queue state `state`.
pub(crate) async fn entry_in_state(fixture: &TaskSendFixture, state: i16) -> Uuid {
    let client = crate::test_support::connect(fixture.pool.url()).await;
    client
        .query_one(
            "SELECT task_run_id FROM perennial.perennial_attempt_queue WHERE state = $1 \
             ORDER BY task_run_id LIMIT 1",
            &[&state],
        )
        .await
        .expect("an entry in the state")
        .get(0)
}

/// Three sent task runs, one claimed and one cancelled; returns the claimed
/// and the cancelled run.
pub async fn claimed_waiting_and_cancelled() -> (TaskSendFixture, Uuid, Uuid) {
    let fixture = TaskSendFixture::new().await;
    for _ in 0..3 {
        send_plain(&fixture, "plain_task").await;
        tick().await;
    }
    claim_one(&fixture).await;
    let claimed = entry_in_state(&fixture, 2).await;
    let cancelled = entry_in_state(&fixture, 1).await;
    let cancel = TaskRunCancel {
        task_run_id: cancelled,
        retention_class_id: Some(fixture.period_14d_class),
        scope: CancelScope::OnlyIfNotRunning,
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "operator".to_owned(),
        issuer: CommandIssuer::Operator,
    };
    cancel_task_run(&fixture.core, StatementLog::Off, &cancel, None)
        .await
        .expect("cancel the task run");
    (fixture, claimed, cancelled)
}

/// Every run of the list of `filter`, read in pages of one run.
pub async fn ids_page_by_page(
    pool: &perennial_core_db::db::CorePool,
    filter: &RunFilter,
) -> Vec<Uuid> {
    /// More pages than a list of these tests has.
    const PAGES_AT_MOST: usize = 20;
    let mut found = Vec::new();
    let mut after = None;
    for _page in 0..PAGES_AT_MOST {
        let request = RunListRequest::new(filter.clone(), 1, after).expect("a valid request");
        let page = list_runs(pool, StatementLog::Off, &request)
            .await
            .expect("list one page");
        found.extend(ids(&page));
        after = page.next_after;
        if after.is_none() {
            return found;
        }
    }
    panic!("the list has more than {PAGES_AT_MOST} pages: {found:?}")
}

/// The highest place of a list by id, as SQL values: the run and the class.
pub const TOP: &str = "'ffffffff-ffff-ffff-ffff-ffffffffffff', 32767::int2";

/// The plan of one run of `statement` with `values`, line by line, by the generic
/// plan that every statement of a pool gets.
pub async fn plan_of_page(
    client: &tokio_postgres::Client,
    statement: &TypedStatement,
    values: &str,
) -> Vec<String> {
    let types: Vec<&str> = statement
        .parameter_types()
        .iter()
        .map(|parameter| ParameterType::sql_name(*parameter))
        .collect();
    let prepare = format!(
        "SET plan_cache_mode = force_generic_plan; PREPARE list_page ({}) AS {}",
        types.join(", "),
        statement.sql()
    );
    client
        .batch_execute(&prepare)
        .await
        .expect("prepare the list");
    let plan = client
        .query(
            &format!(
                "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) EXECUTE list_page ({values})"
            ),
            &[],
        )
        .await
        .expect("explain the list");
    client
        .batch_execute("DEALLOCATE list_page")
        .await
        .expect("forget the list");
    plan.iter().map(|row| row.get(0)).collect()
}

/// The rows that a page reads and then leaves out.
pub async fn rows_left_out(
    client: &tokio_postgres::Client,
    statement: &TypedStatement,
    values: &str,
) -> i64 {
    plan_of_page(client, statement, values)
        .await
        .iter()
        .filter_map(|line| line.trim().strip_prefix("Rows Removed by Filter: "))
        .map(|rows| rows.parse::<i64>().expect("a count of rows"))
        .sum()
}

/// The ended runs or the waiting entries beside the few that a list wants.
pub const MANY: i32 = 5_000;

/// The most rows that a list may read in vain here: far below [`MANY`], and above
/// the rows of the fixture in another state.
pub const FEW: i64 = 20;
