//! The plan of a statement on a queue with many waiting entries, under the session
//! settings of the core.

use tokio_postgres::{Client, SimpleQueryMessage};

use crate::db::KEPT_SESSION_SETUP_SQL;

/// The waiting entries of a filled queue: many pages of the table, and a fill time far
/// below one second.
const WAITING_ENTRIES: i32 = 5_000;

/// Fills the wake-up queue with due waiting entries on ten routes, the first of
/// them on a paused queue, and reads the statistics of the tables. The rows name
/// runs and queues that do not exist, so the session switches the foreign keys off.
/// The workflow runs get a partition: a join with a table that has none is planned as
/// no work at all.
pub(crate) async fn fill_wake_up_queue(client: &Client) {
    client
        .batch_execute(&format!(
            "SET session_replication_role = replica; \
             CREATE TABLE horsies.queue_plan_runs \
                 PARTITION OF horsies.horsies_workflow_runs DEFAULT; \
             INSERT INTO horsies.horsies_claim_routes (route_id, queue_id, kind, execution_mode) \
             SELECT 9000 + g, 9000 + g, 1, 1 FROM generate_series(1, 10) g; \
             INSERT INTO horsies.horsies_queue_pauses (command_id, paused_at, queue_id) \
             VALUES (gen_random_uuid(), now(), 9001); \
             INSERT INTO horsies.horsies_wake_up_queue \
                 (workflow_run_id, due_at, route_id, priority, state, retention_class_id) \
             SELECT gen_random_uuid(), now() - interval '1 minute', 9001 + g % 10, 50, 1, 1 \
             FROM generate_series(1, {WAITING_ENTRIES}) g; \
             ANALYZE horsies.horsies_wake_up_queue; \
             ANALYZE horsies.horsies_claim_routes; \
             ANALYZE horsies.horsies_queue_pauses; \
             RESET session_replication_role;"
        ))
        .await
        .expect("fill the wake-up queue");
}

/// Fills the attempt queue with due waiting entries on ten routes, and reads the
/// statistics of the tables. The rows name runs and queues that do not exist, so the
/// session switches the foreign keys off.
pub(crate) async fn fill_attempt_queue(client: &Client) {
    client
        .batch_execute(&format!(
            "SET session_replication_role = replica; \
             INSERT INTO horsies.horsies_claim_routes (route_id, queue_id, kind, execution_mode) \
             SELECT 9000 + g, 9000 + g, 1, 1 FROM generate_series(1, 10) g; \
             INSERT INTO horsies.horsies_attempt_queue \
                 (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
                  origin, suspect_count, retention_class_id) \
             SELECT gen_random_uuid(), now() - interval '1 minute', 9001 + g % 10, 1, 50, 1, 1, 0, \
                    1, 0, 1 \
             FROM generate_series(1, {WAITING_ENTRIES}) g; \
             ANALYZE horsies.horsies_attempt_queue; \
             ANALYZE horsies.horsies_claim_routes; \
             RESET session_replication_role;"
        ))
        .await
        .expect("fill the attempt queue");
}

/// The lines of the plan of `sql` for any values of its parameters, under the
/// settings that every kept session of the core runs.
pub(crate) async fn plan_in_a_core_session(client: &Client, sql: &str) -> Vec<String> {
    client
        .batch_execute(KEPT_SESSION_SETUP_SQL)
        .await
        .expect("the session settings of the core");
    // The simple query protocol: the parameters stay unbound.
    client
        .simple_query(&format!("EXPLAIN (GENERIC_PLAN, COSTS OFF) {sql}"))
        .await
        .expect("explain the statement")
        .iter()
        .filter_map(|message| {
            // `SimpleQueryMessage` is non-exhaustive: only its rows are read.
            let SimpleQueryMessage::Row(row) = message else {
                return None;
            };
            row.get(0).map(str::to_owned)
        })
        .collect()
}

/// Whether a line of `plan` reads the index `index`.
pub(crate) fn reads_index(plan: &[String], index: &str) -> bool {
    plan.iter()
        .any(|line| line.contains("Scan") && line.split_whitespace().any(|word| word == index))
}
