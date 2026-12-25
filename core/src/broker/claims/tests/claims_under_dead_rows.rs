//! A claim on a queue where many tasks came and went gets from the index the entries that
//! wait, and not the ones that ended, although no `VACUUM` ran since.
//!
//! The plan of the claim is made at page costs that favour a bitmap scan, so only the
//! session settings of the core keep it away: the costs of an almost empty queue are so
//! close that either scan can win there.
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
const ROUNDS: usize = 5;

/// No vacuum hides what the claim itself does, and no `ANALYZE` changes its plan.
const NO_AUTOVACUUM: &str =
    "ALTER TABLE horsies.horsies_attempt_queue SET (autovacuum_enabled = off); \
     INSERT INTO horsies.horsies_route_priorities (route_id, priority) \
     SELECT 9000 + g, 50 FROM generate_series(1, 10) g";

/// Page costs at which a bitmap scan of many rows costs next to nothing for the pages of
/// the table, and an index scan pays for each of them.
const COSTS_FOR_A_BITMAP_SCAN: &str = "SET random_page_cost = 1000; SET seq_page_cost = 0";

/// Ends all tasks but one on each route.
const ALMOST_EMPTY: &str = "DELETE FROM horsies.horsies_attempt_queue q \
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

/// Checks that the state of the test tempts the planner: at the page costs of the test, and
/// with bitmap scans allowed, the claim reads the waiting entries with a bitmap scan.
async fn assert_a_bitmap_scan_wins_where_it_is_allowed(url: &str) {
    let session = crate::test_support::connect(url).await;
    session
        .batch_execute(&format!(
            "{KEPT_SESSION_SETUP_SQL}; {COSTS_FOR_A_BITMAP_SCAN}; SET enable_bitmapscan = on"
        ))
        .await
        .expect("a session that allows bitmap scans");
    let plan = session
        .simple_query(&format!(
            "EXPLAIN (GENERIC_PLAN, COSTS OFF) {}",
            CLAIM_ATTEMPTS_SIMPLE.sql()
        ))
        .await
        .expect("plan the claim");
    let lines: Vec<&str> = plan
        .iter()
        .filter_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0),
            _ => None,
        })
        .collect();
    assert!(
        lines
            .iter()
            .any(|line| line.contains("Bitmap Index Scan on horsies_attempt_queue_claim")),
        "the claim takes no bitmap scan where it is allowed, so this test proves nothing: {lines:#?}"
    );
}

#[tokio::test]
async fn a_claim_gets_no_index_entry_of_a_task_that_ended() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    fill_attempt_queue(&client).await;
    client
        .batch_execute(NO_AUTOVACUUM)
        .await
        .expect("no vacuum of the queue");
    assert_a_bitmap_scan_wins_where_it_is_allowed(fx.pool.url()).await;
    let values = claim_values(fx.ids.worker_id);
    client
        .batch_execute(&format!(
            "{KEPT_SESSION_SETUP_SQL}; {COSTS_FOR_A_BITMAP_SCAN}; \
             PREPARE claim (int4[], int2[], int2[], int4[], int4, int4, int8, int2[], int4[], \
                            int2[], int4[], int2[], int2[], int2[], int2, bool, uuid[]) AS {}; \
             EXPLAIN EXECUTE claim ({values})",
            CLAIM_ATTEMPTS_SIMPLE.sql()
        ))
        .await
        .expect("plan the claim in a session of the core while the queue is full");
    client
        .batch_execute(ALMOST_EMPTY)
        .await
        .expect("an almost empty queue");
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

/// How often the plan at `node` and below it scanned the table of the attempt queue. The
/// update names the table too, and runs once also when it gets no row, so only scans count.
fn queue_scans(node: &Value) -> f64 {
    let text = |name: &str| node.get(name).and_then(Value::as_str);
    let reads_queue = text("Relation Name") == Some("horsies_attempt_queue")
        && text("Node Type").is_some_and(|kind| kind.ends_with("Scan"));
    let here = match reads_queue {
        true => node
            .get("Actual Loops")
            .and_then(Value::as_f64)
            .unwrap_or(0.0),
        false => 0.0,
    };
    let children = node.get("Plans").and_then(Value::as_array);
    here + children.into_iter().flatten().map(queue_scans).sum::<f64>()
}

/// The first statement of a claim under a limit. While no permit of the cluster is free, it
/// reads no entry, however many are due; the control has one free permit.
#[tokio::test]
async fn a_claim_at_a_full_cluster_limit_reads_no_queue() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    fill_attempt_queue(&client).await;
    client
        .batch_execute(NO_AUTOVACUUM)
        .await
        .expect("no vacuum of the queue");
    let asks_for_the_look =
        claim_values(fx.ids.worker_id).replace(", NULL, false,", ", NULL, true,");
    client
        .batch_execute(&format!(
            "{KEPT_SESSION_SETUP_SQL}; \
             INSERT INTO horsies.horsies_queue_permit_pools \
                 (pool_id, permit_limit, queue_id, kind, stripe_count) VALUES (900, 1, NULL, 2, 1); \
             INSERT INTO horsies.horsies_queue_permit_stripes \
                 (pool_id, stripe, capacity, free) VALUES (900, 0, 1, 0); \
             PREPARE claim (int4[], int2[], int2[], int4[], int4, int4, int8, int2[], int4[], \
                            int2[], int4[], int2[], int2[], int2[], int2, bool, uuid[]) AS {}",
            CLAIM_ATTEMPTS_SIMPLE.sql()
        ))
        .await
        .expect("a full cluster limit and the claim");
    let (mut scans, mut plans) = (Vec::new(), Vec::new());
    for free in [0, 1] {
        client
            .batch_execute(&format!(
                "UPDATE horsies.horsies_queue_permit_stripes SET free = {free} WHERE pool_id = 900"
            ))
            .await
            .expect("the free permits");
        let explained: Value = client
            .query_one(
                &format!("EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE claim ({asks_for_the_look})"),
                &[],
            )
            .await
            .expect("run the look")
            .get(0);
        scans.push(queue_scans(&explained[0]["Plan"]));
        plans.push(explained);
    }
    assert_eq!(scans[0], 0.0, "a full limit reads no queue: {:#}", plans[0]);
    assert!(scans[1] > 0.0, "the control looks for due entries");
}
