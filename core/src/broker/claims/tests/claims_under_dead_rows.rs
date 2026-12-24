//! A claim on a queue where many tasks came and went gets from the index the entries that
//! wait, and not the ones that ended, although no `VACUUM` ran since. The plan of the claim is made
//! after an `ANALYZE` of the almost empty queue, the state after a quiet time.
//!
//! The test counts index entries and not pages. PostgreSQL marks the entry of an ended
//! task as dead only when no transaction of the server is older than its end, also one in
//! another database, so the pages of a claim depend on what else the server does.

use serde_json::Value;

use super::claim_plans::claim_values;
use super::*;
use crate::broker::claims::take_sql::CLAIM_ATTEMPTS_SIMPLE;
use crate::db::KEPT_SESSION_SETUP_SQL;
use crate::test_support::queue_plans::fill_attempt_queue;

/// The entries that wait at each claim, one on each of the ten routes.
const WAITING: usize = 10;

/// The rounds of [`COME_AND_GO`]; each one leaves 500 dead rows and their index entries.
const ROUNDS: usize = 30;

/// The queue holds [`WAITING`] entries when it is vacuumed and analysed, and no later
/// vacuum hides what the claim itself does.
const ALMOST_EMPTY: &str =
    "ALTER TABLE horsies.horsies_attempt_queue SET (autovacuum_enabled = off); \
     INSERT INTO horsies.horsies_route_priorities (route_id, priority) \
     SELECT 9000 + g, 50 FROM generate_series(1, 10) g; \
     DELETE FROM horsies.horsies_attempt_queue q \
     WHERE q.task_run_id NOT IN (SELECT DISTINCT ON (k.route_id) k.task_run_id \
                                 FROM horsies.horsies_attempt_queue k \
                                 ORDER BY k.route_id, k.task_run_id)";

/// Tasks are sent and end: their entries come and go.
const COME_AND_GO: &str = "SET session_replication_role = replica; \
     WITH sent AS ( \
         INSERT INTO horsies.horsies_attempt_queue \
             (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
              origin, suspect_count, retention_class_id) \
         SELECT gen_random_uuid(), now(), 9001 + g % 10, 2, 50, 1, 1, 0, 1, 0, 1 \
         FROM generate_series(1, 500) g \
         RETURNING 1) \
     SELECT count(*) FROM sent; \
     DELETE FROM horsies.horsies_attempt_queue WHERE task_name_id = 2; \
     RESET session_replication_role";

/// The entries that the scans of `horsies_attempt_queue_claim` at `node` and below it
/// gave, in all their loops.
fn claim_index_entries(node: &Value) -> f64 {
    let number = |name: &str| node.get(name).and_then(Value::as_f64).unwrap_or(0.0);
    let index = node.get("Index Name").and_then(Value::as_str);
    let here = match index == Some("horsies_attempt_queue_claim") {
        true => number("Actual Rows") * number("Actual Loops"),
        false => 0.0,
    };
    let children = node.get("Plans").and_then(Value::as_array);
    here + children
        .into_iter()
        .flatten()
        .map(claim_index_entries)
        .sum::<f64>()
}

/// Runs the prepared claim with `values`, checks that it takes the waiting entries, and
/// rolls it back. Returns the entries that it got from the index of the waiting entries.
async fn index_entries_of_a_claim(client: &tokio_postgres::Client, values: &str) -> f64 {
    client
        .batch_execute("BEGIN; SET LOCAL session_replication_role = replica")
        .await
        .expect("begin");
    let row = client
        .query_one(
            &format!(
                "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) EXECUTE claim ({values})"
            ),
            &[],
        )
        .await
        .expect("run the claim");
    client.batch_execute("ROLLBACK").await.expect("roll back");
    let explained: Value = row.get(0);
    let plan = &explained[0]["Plan"];
    let taken = plan.get("Actual Rows").and_then(Value::as_f64);
    assert_eq!(taken, Some(WAITING as f64), "{plan:#}");
    claim_index_entries(plan)
}

#[tokio::test]
async fn a_claim_gets_no_index_entry_of_a_task_that_ended() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    fill_attempt_queue(&client).await;
    client
        .batch_execute(ALMOST_EMPTY)
        .await
        .expect("an almost empty queue");
    client
        .batch_execute("VACUUM (ANALYZE) horsies.horsies_attempt_queue")
        .await
        .expect("vacuum the queue");
    client
        .batch_execute(&format!(
            "{KEPT_SESSION_SETUP_SQL}; \
             PREPARE claim (int4[], int2[], int2[], int4[], int4, int4, int8, int2[], int4[], \
                            int2[], int4[], int2[], int2[], int2[], int2, bool, uuid[]) AS {}",
            CLAIM_ATTEMPTS_SIMPLE.sql()
        ))
        .await
        .expect("prepare the claim in a session of the core");
    let values = claim_values(fx.ids.worker_id);
    // The heads, the lock and the rest read each waiting entry one time at most.
    let ceiling = 3 * WAITING;
    for round in 0..=ROUNDS {
        let entries = index_entries_of_a_claim(&client, &values).await;
        assert!(
            entries <= ceiling as f64,
            "after {round} rounds a claim of {WAITING} entries got {entries} entries of the index, \
             at most {ceiling}"
        );
        client
            .batch_execute(COME_AND_GO)
            .await
            .expect("tasks that come and go");
    }
}
