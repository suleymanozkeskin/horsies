//! Reads of the v0.9 task and workflow tables, for the waits and the checks
//! that the client API does not offer.
//!
//! Each read panics with its subject on a database error.

use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Row};
use uuid::Uuid;

use crate::poll::poll_until;

/// The terminal states of a workflow (`perennial.perennial_workflow_runs.state` 7..=10).
/// `PAUSED` is not one: a resume continues it.
pub const WORKFLOW_END_STATUSES: [&str; 4] = ["COMPLETED", "FAILED", "CANCELLED", "EXPIRED"];

/// One task run as the tests read it, across `perennial_task_runs`,
/// `perennial_attempt_queue` (while open), and `perennial_task_run_ends` (once ended).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRow {
    pub task_id: Uuid,
    pub task_name: String,
    pub queue_name: String,
    pub priority: i32,
    pub status: String,
    pub attempt: i32,
    pub max_attempts: i32,
    /// The stored error code; only an ended failed/cancelled/expired row has one.
    pub error_code: Option<String>,
    /// The worker that holds the claim now (open) or that held it last (ended).
    pub worker_id: Option<String>,
    pub sent_at: DateTime<Utc>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub started_at: Option<DateTime<Utc>>,
    /// The time of the terminal status; only an ended row has one.
    pub terminal_at: Option<DateTime<Utc>>,
    /// The stored task origin code (`1..=8`).
    pub origin: i16,
}

const TASK_COLUMNS: &str = "task_id, task_name, queue_name, priority, status, attempt, \
                            max_attempts, error_code, worker_id, sent_at, claimed_at, started_at, \
                            terminal_at, origin";

/// Joined view over `perennial_task_runs`, `perennial_attempt_queue`, and `perennial_task_run_ends`.
const TASK_ROWS: &str = "(SELECT \
    r.id AS task_id, \
    tn.name::text AS task_name, \
    COALESCE(q.name::text, '') AS queue_name, \
    r.priority::integer AS priority, \
    CASE \
        WHEN e.outcome = 1 THEN 'COMPLETED' \
        WHEN e.outcome = 2 THEN 'FAILED' \
        WHEN e.outcome = 3 THEN 'CANCELLED' \
        WHEN e.outcome = 4 THEN 'EXPIRED' \
        WHEN aq.state = 1 THEN 'WAITING' \
        WHEN aq.state = 2 THEN 'CLAIMED' \
        WHEN aq.state = 3 THEN 'RUNNING' \
        WHEN aq.state = 4 THEN 'PARKED' \
        WHEN aq.state = 5 THEN 'STOP_REQUESTED' \
        WHEN aq.state = 6 THEN 'LIMIT_WAIT' \
        WHEN aq.state = 7 THEN 'DELAYED' \
        ELSE 'OPEN' \
    END AS status, \
    COALESCE(e.final_attempt, aq.attempt, 0)::integer AS attempt, \
    r.max_attempts::integer AS max_attempts, \
    ec.code::text AS error_code, \
    COALESCE(ew.process_name::text, aw.process_name::text) AS worker_id, \
    r.sent_at, \
    COALESCE(e.claimed_at, aq.claimed_at) AS claimed_at, \
    COALESCE(e.began_at, aq.begun_at) AS started_at, \
    e.ended_at AS terminal_at, \
    r.origin \
 FROM perennial.perennial_task_runs r \
 JOIN perennial.perennial_task_names tn ON tn.task_name_id = r.task_name_id \
 LEFT JOIN perennial.perennial_claim_routes cr ON cr.route_id = r.route_id \
 LEFT JOIN perennial.perennial_queues q ON q.queue_id = cr.queue_id \
 LEFT JOIN perennial.perennial_attempt_queue aq ON aq.task_run_id = r.id \
 LEFT JOIN perennial.perennial_workers aw ON aw.worker_id = aq.worker_id \
 LEFT JOIN perennial.perennial_task_run_ends e \
     ON e.task_run_id = r.id AND e.retention_class_id = r.retention_class_id \
 LEFT JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
 LEFT JOIN perennial.perennial_workers ew ON ew.worker_id = e.worker_id) AS task_rows";

const WORKFLOW_STATE_SQL: &str = "CASE state \
    WHEN 1 THEN 'RUNNING' \
    WHEN 2 THEN 'PAUSED' \
    WHEN 3 THEN 'QUARANTINED' \
    WHEN 4 THEN 'ENDING' \
    WHEN 5 THEN 'ENDING_QUARANTINED' \
    WHEN 6 THEN 'PAUSED_QUARANTINED' \
    WHEN 7 THEN 'COMPLETED' \
    WHEN 8 THEN 'FAILED' \
    WHEN 9 THEN 'CANCELLED' \
    WHEN 10 THEN 'EXPIRED' \
    ELSE 'UNKNOWN' \
END";

const STEP_STATE_SQL: &str = "CASE state \
    WHEN 1 THEN 'PENDING' \
    WHEN 2 THEN 'READY' \
    WHEN 3 THEN 'RUNNING' \
    WHEN 4 THEN 'COMPLETED' \
    WHEN 5 THEN 'FAILED' \
    WHEN 6 THEN 'SKIPPED' \
    WHEN 7 THEN 'CANCELLED' \
    WHEN 8 THEN 'KEPT_RUNNING' \
    ELSE 'UNKNOWN' \
END";

fn task_row(row: &Row) -> TaskRow {
    TaskRow {
        task_id: row.get(0),
        task_name: row.get(1),
        queue_name: row.get(2),
        priority: row.get(3),
        status: row.get(4),
        attempt: row.get(5),
        max_attempts: row.get(6),
        error_code: row.get(7),
        worker_id: row.get(8),
        sent_at: row.get(9),
        claimed_at: row.get(10),
        started_at: row.get(11),
        terminal_at: row.get(12),
        origin: row.get(13),
    }
}

/// The row of `task_id`, or `None` when no task run holds it.
pub async fn read_task(client: &Client, task_id: Uuid) -> Option<TaskRow> {
    let statement = format!("SELECT {TASK_COLUMNS} FROM {TASK_ROWS} WHERE task_id = $1");
    client
        .query_opt(&statement, &[&task_id])
        .await
        .unwrap_or_else(|error| panic!("read task {task_id}: {error}"))
        .map(|row| task_row(&row))
}

/// The rows of every task of `task_name`, oldest send first.
pub async fn read_tasks_named(client: &Client, task_name: &str) -> Vec<TaskRow> {
    let statement = format!(
        "SELECT {TASK_COLUMNS} FROM {TASK_ROWS} WHERE task_name = $1 ORDER BY sent_at, task_id"
    );
    client
        .query(&statement, &[&task_name])
        .await
        .unwrap_or_else(|error| panic!("read the tasks named {task_name}: {error}"))
        .iter()
        .map(task_row)
        .collect()
}

/// The status of `task_id`, or `None` when no task run holds it.
pub async fn task_status(client: &Client, task_id: Uuid) -> Option<String> {
    read_task(client, task_id).await.map(|row| row.status)
}

/// Wait until `task_id` has `status`. Panics when `limit` passes first.
pub async fn wait_for_task_status(client: &Client, task_id: Uuid, status: &str, limit: Duration) {
    poll_until(
        limit,
        &format!("task {task_id} reaches {status}"),
        async || (task_status(client, task_id).await.as_deref() == Some(status)).then_some(()),
    )
    .await;
}

/// Wait until every task of `task_ids` has an end row in `perennial_task_run_ends`.
/// Panics when `limit` passes first.
pub async fn wait_for_terminal(client: &Client, task_ids: &[Uuid], limit: Duration) {
    let ids = task_ids.to_vec();
    let expected = i64::try_from(ids.len()).expect("a test sends fewer than i64::MAX tasks");
    poll_until(
        limit,
        &format!("{expected} tasks reach a terminal status"),
        async || {
            let ended = count(
                client,
                "SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = ANY($1)",
                &[&ids],
            )
            .await;
            (ended == expected).then_some(())
        },
    )
    .await;
}

/// The single `bigint` of `statement`, a count.
pub async fn count(client: &Client, statement: &str, params: &[&(dyn ToSql + Sync)]) -> i64 {
    client
        .query_one(statement, params)
        .await
        .unwrap_or_else(|error| panic!("count with {statement:?}: {error}"))
        .get(0)
}

/// The number of tasks of `task_name` with `status`.
pub async fn count_tasks(client: &Client, task_name: &str, status: &str) -> i64 {
    count(
        client,
        &format!("SELECT count(*) FROM {TASK_ROWS} WHERE task_name = $1 AND status = $2"),
        &[&task_name, &status],
    )
    .await
}

/// The number of tasks of `task_name` that are claimed or running, read in one statement so that a task moving from
/// CLAIMED to RUNNING is counted once.
pub async fn count_tasks_claimed_or_running(client: &Client, task_name: &str) -> i64 {
    count(
        client,
        &format!("SELECT count(*) FROM {TASK_ROWS} WHERE task_name = $1 AND status IN ('CLAIMED', 'RUNNING')"),
        &[&task_name],
    )
    .await
}

/// The status of workflow `workflow_id`, or `None` when it has no row.
pub async fn workflow_status(client: &Client, workflow_id: Uuid) -> Option<String> {
    let statement =
        format!("SELECT {WORKFLOW_STATE_SQL} FROM perennial.perennial_workflow_runs WHERE id = $1");
    client
        .query_opt(&statement, &[&workflow_id])
        .await
        .unwrap_or_else(|error| panic!("read workflow {workflow_id}: {error}"))
        .map(|row| row.get(0))
}

/// Wait until workflow `workflow_id` has `status`. Panics when `limit`
/// passes first.
pub async fn wait_for_workflow_status(
    client: &Client,
    workflow_id: Uuid,
    status: &str,
    limit: Duration,
) {
    poll_until(
        limit,
        &format!("workflow {workflow_id} reaches {status}"),
        async || {
            (workflow_status(client, workflow_id).await.as_deref() == Some(status)).then_some(())
        },
    )
    .await;
}

/// Wait until workflow `workflow_id` has one of [`WORKFLOW_END_STATUSES`] and
/// return it. Panics when `limit` passes first.
pub async fn wait_for_workflow_end(client: &Client, workflow_id: Uuid, limit: Duration) -> String {
    poll_until(limit, &format!("workflow {workflow_id} ends"), async || {
        workflow_status(client, workflow_id)
            .await
            .filter(|status| WORKFLOW_END_STATUSES.contains(&status.as_str()))
    })
    .await
}

/// One step of a workflow run (`perennial.perennial_workflow_run_steps`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepRow {
    pub step_seq: i32,
    pub kind: i16,
    pub status: String,
    pub task_run_id: Option<Uuid>,
    pub child_workflow_run_id: Option<Uuid>,
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
}

/// The steps of workflow `workflow_id`, by 1-based `step_seq`.
pub async fn workflow_steps(client: &Client, workflow_id: Uuid) -> Vec<StepRow> {
    let statement = format!(
        "SELECT step_seq, kind, {STEP_STATE_SQL}, task_run_id, child_workflow_run_id, \
         started_at, ended_at \
         FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1 ORDER BY step_seq"
    );
    client
        .query(&statement, &[&workflow_id])
        .await
        .unwrap_or_else(|error| panic!("read the steps of workflow {workflow_id}: {error}"))
        .iter()
        .map(|row| StepRow {
            step_seq: row.get(0),
            kind: row.get(1),
            status: row.get(2),
            task_run_id: row.get(3),
            child_workflow_run_id: row.get(4),
            started_at: row.get(5),
            ended_at: row.get(6),
        })
        .collect()
}

/// The step of `workflow_id` at 1-based `step_seq`. Panics when it has none.
pub async fn workflow_step(client: &Client, workflow_id: Uuid, step_seq: i32) -> StepRow {
    workflow_steps(client, workflow_id)
        .await
        .into_iter()
        .find(|step| step.step_seq == step_seq)
        .unwrap_or_else(|| panic!("workflow {workflow_id} has no step {step_seq}"))
}

/// Wait until step `step_seq` of `workflow_id` has `status`. Panics when
/// `limit` passes first.
pub async fn wait_for_step_status(
    client: &Client,
    workflow_id: Uuid,
    step_seq: i32,
    status: &str,
    limit: Duration,
) {
    poll_until(
        limit,
        &format!("step {step_seq} of workflow {workflow_id} reaches {status}"),
        async || {
            workflow_steps(client, workflow_id)
                .await
                .iter()
                .any(|step| step.step_seq == step_seq && step.status == status)
                .then_some(())
        },
    )
    .await;
}

/// The child workflows of `workflow_id`, by parent 1-based `parent_step_seq`.
pub async fn child_workflows(client: &Client, workflow_id: Uuid) -> Vec<(i32, Uuid, String)> {
    let statement = format!(
        "SELECT parent_step_seq, id, {WORKFLOW_STATE_SQL} FROM perennial.perennial_workflow_runs \
         WHERE parent_workflow_run_id = $1 ORDER BY parent_step_seq"
    );
    client
        .query(&statement, &[&workflow_id])
        .await
        .unwrap_or_else(|error| panic!("read the children of workflow {workflow_id}: {error}"))
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}
