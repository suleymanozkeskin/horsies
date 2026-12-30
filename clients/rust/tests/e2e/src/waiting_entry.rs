//! The queue entry of a task run that waits for a claim, read from the Perennial tables of the scenario database.

use chrono::{DateTime, Utc};
use perennial::TaskRunId;
use perennial_core::text_forms::TaskRunIdText;

use crate::ledger;

/// The state of a queue entry that waits for a claim (`perennial_attempt_queue.state` in core/store/baseline/0001_schema.sql).
const WAITING: i16 = 1;

/// The UUID of a task run: its rows are ordered by it.
pub fn task_run_uuid(run: &TaskRunId) -> uuid::Uuid {
    match TaskRunIdText::parse(&run.to_string()) {
        Ok(parsed) => parsed.0,
        Err(cause) => panic!("the id {run} does not parse: {cause:?}"),
    }
}

/// The due time of the queue entry of `run` while its attempt `attempt` waits for a claim; `None` while it does not wait.
pub async fn waiting_since(url: &str, run: &TaskRunId, attempt: i16) -> Option<DateTime<Utc>> {
    let connection = ledger::connect(url)
        .await
        .expect("connect the scenario database");
    connection
        .query_opt(
            "SELECT due_at FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 AND attempt = $2 AND state = $3",
            &[&task_run_uuid(run), &attempt, &WAITING],
        )
        .await
        .expect("read the queue entry of a task run")
        .map(|row| row.get(0))
}

/// The due time of the queue entry of `run`, whose attempt `attempt` waits for a claim. A run that does not wait fails.
pub async fn waiting_due_at(url: &str, run: &TaskRunId, attempt: i16) -> DateTime<Utc> {
    match waiting_since(url, run, attempt).await {
        Some(due_at) => due_at,
        None => panic!("attempt {attempt} of {run} does not wait for a claim"),
    }
}
