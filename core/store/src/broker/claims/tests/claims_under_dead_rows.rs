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
use crate::broker::pgbouncer_contract_tests::TransactionEntries;
use crate::test_support::queue_plans::fill_attempt_queue;
use perennial_core_db::db::KEPT_SESSION_SETUP_SQL;

/// The entries that wait at each claim, one on each of the ten routes.
const WAITING: usize = 10;

/// The rounds of [`COME_AND_GO`]; each one leaves 500 dead rows and their index entries.
const ROUNDS: usize = 5;

/// No vacuum hides what the claim itself does, and no `ANALYZE` changes its plan.
const NO_AUTOVACUUM: &str =
    "ALTER TABLE perennial.perennial_attempt_queue SET (autovacuum_enabled = off); \
     INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
     SELECT 9000 + g, 50 FROM generate_series(1, 10) g";

/// Page costs at which a bitmap scan of many rows costs next to nothing for the pages of
/// the table, and an index scan pays for each of them.
const COSTS_FOR_A_BITMAP_SCAN: &str = "SET random_page_cost = 1000; SET seq_page_cost = 0";

/// Ends all tasks but one on each route.
const ALMOST_EMPTY: &str = "DELETE FROM perennial.perennial_attempt_queue q \
     WHERE q.task_run_id NOT IN (SELECT DISTINCT ON (k.route_id) k.task_run_id \
                                 FROM perennial.perennial_attempt_queue k \
                                 ORDER BY k.route_id, k.task_run_id)";

/// Tasks are sent and end: their entries come and go.
const COME_AND_GO: &str = "SET session_replication_role = replica; \
     WITH sent AS ( \
         INSERT INTO perennial.perennial_attempt_queue \
             (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
              origin, suspect_count, retention_class_id) \
         SELECT gen_random_uuid(), now(), 9001 + g % 10, 2, 50, 1, 1, 0, 1, 0, 1 \
         FROM generate_series(1, 500) g \
         RETURNING 1) \
     SELECT count(*) FROM sent; \
     DELETE FROM perennial.perennial_attempt_queue WHERE task_name_id = 2; \
     RESET session_replication_role";

/// The entries that the scans of `perennial_attempt_queue_claim` at `node` and below it
/// gave, in all their loops.
fn claim_index_entries(node: &Value) -> f64 {
    let number = |name: &str| node.get(name).and_then(Value::as_f64).unwrap_or(0.0);
    let index = node.get("Index Name").and_then(Value::as_str);
    let here = match index == Some("perennial_attempt_queue_claim") {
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
            .any(|line| line.contains("Bitmap Index Scan on perennial_attempt_queue_claim")),
        "the claim takes no bitmap scan where it is allowed, so this test proves nothing: {lines:#?}"
    );
}

/// The most entries that a claim may get from the index: the heads, the lock and the rest
/// read each waiting entry one time at most.
const CEILING: f64 = 3.0 * WAITING as f64;

/// The claim, prepared in the session of `client` by the simple query protocol.
async fn prepare_the_claim(client: &tokio_postgres::Client) {
    client
        .batch_execute(&format!(
            "PREPARE claim (int4[], int2[], int2[], int4[], int4, int4, int8, int2[], int4[], \
                            int2[], int4[], int2[], int2[], int2[], int2, bool, uuid[], timestamptz) AS {}",
            CLAIM_ATTEMPTS_SIMPLE.sql()
        ))
        .await
        .expect("prepare the claim");
}

/// The index entries of one claim after 0, 1, ... [`ROUNDS`] rounds of tasks that come and
/// go. The session of `client` first runs `settings` and plans the claim for a full queue.
async fn entries_after_each_round(
    client: &tokio_postgres::Client,
    settings: &str,
    values: &str,
) -> Vec<f64> {
    client
        .batch_execute(settings)
        .await
        .expect("the settings of the session");
    prepare_the_claim(client).await;
    client
        .batch_execute(&format!("EXPLAIN EXECUTE claim ({values}); {ALMOST_EMPTY}"))
        .await
        .expect("plan the claim while the queue is full, then empty the queue");
    let mut entries = Vec::with_capacity(ROUNDS + 1);
    for _round in 0..=ROUNDS {
        entries.push(index_entries_of_a_claim(client, values).await);
        client
            .batch_execute(COME_AND_GO)
            .await
            .expect("tasks that come and go");
    }
    entries
}

/// A database with a full attempt queue that no vacuum cleans.
async fn full_queue() -> TaskSendFixture {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    fill_attempt_queue(&client).await;
    client
        .batch_execute(NO_AUTOVACUUM)
        .await
        .expect("no vacuum of the queue");
    fx
}

#[tokio::test]
async fn a_claim_gets_no_index_entry_of_a_task_that_ended() {
    let fx = full_queue().await;
    assert_a_bitmap_scan_wins_where_it_is_allowed(fx.pool.url()).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let entries = entries_after_each_round(
        &client,
        &format!("{KEPT_SESSION_SETUP_SQL}; {COSTS_FOR_A_BITMAP_SCAN}"),
        &claim_values(registration_of(&fx.core, fx.ids.worker_id).await),
    )
    .await;
    assert!(
        entries.iter().all(|entries| *entries <= CEILING),
        "claims of {WAITING} entries got {entries:?} entries of the index, at most {CEILING} each"
    );
}

/// The same claims through the transaction pooler that `url_of` takes, in a session that
/// keeps the settings of its entry.
///
/// The session refuses a sequential scan: at these page costs that scan would win on the
/// entry without the query, and it reads no index whose entries count. One client uses the
/// pooler, so the pooler gives it the same server session each time.
async fn entries_through_a_pooler(url_of: fn(TransactionEntries) -> String) -> Vec<f64> {
    let fx = full_queue().await;
    let direct = crate::test_support::connect(fx.pool.url()).await;
    let name: String = direct
        .query_one("SELECT current_database()::text", &[])
        .await
        .expect("the name of the database")
        .get(0);
    let url = url_of(TransactionEntries::of_database(&name));
    let client = crate::test_support::connect(&url).await;
    entries_after_each_round(
        &client,
        &format!("{COSTS_FOR_A_BITMAP_SCAN}; SET enable_seqscan = off"),
        &claim_values(registration_of(&fx.core, fx.ids.worker_id).await),
    )
    .await
}

#[tokio::test]
#[cfg_attr(
    not(feature = "pgbouncer-fixture-tests"),
    ignore = "needs the PgBouncer fixture of clients/python/tests/fixtures/pgbouncer and the feature pgbouncer-fixture-tests"
)]
async fn behind_a_pooler_with_the_connect_query_a_claim_gets_no_entry_of_an_ended_task() {
    let entries = entries_through_a_pooler(|entries| entries.with_query).await;
    assert!(
        entries.iter().all(|entries| *entries <= CEILING),
        "claims of {WAITING} entries got {entries:?} entries of the index, at most {CEILING} each"
    );
}

/// The gap that the `connect_query` closes: with the settings of the server, the claim gets
/// the entries of the ended tasks too.
#[tokio::test]
#[cfg_attr(
    not(feature = "pgbouncer-fixture-tests"),
    ignore = "needs the PgBouncer fixture of clients/python/tests/fixtures/pgbouncer and the feature pgbouncer-fixture-tests"
)]
async fn behind_a_pooler_without_the_connect_query_a_claim_gets_entries_of_ended_tasks() {
    let entries = entries_through_a_pooler(|entries| entries.without_query).await;
    assert!(
        entries.last().is_some_and(|entries| *entries > CEILING),
        "claims of {WAITING} entries got {entries:?} entries of the index"
    );
}

/// How often the plan at `node` and below it scanned the table of the attempt queue. The
/// update names the table too, and runs once also when it gets no row, so only scans count.
fn queue_scans(node: &Value) -> f64 {
    let text = |name: &str| node.get(name).and_then(Value::as_str);
    let reads_queue = text("Relation Name") == Some("perennial_attempt_queue")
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
    let asks_for_the_look = claim_values(registration_of(&fx.core, fx.ids.worker_id).await)
        .replace(", NULL, false,", ", NULL, true,");
    client
        .batch_execute(&format!(
            "{KEPT_SESSION_SETUP_SQL}; \
             INSERT INTO perennial.perennial_queue_permit_pools \
                 (pool_id, permit_limit, queue_id, kind, stripe_count) VALUES (900, 1, NULL, 2, 1); \
             INSERT INTO perennial.perennial_queue_permit_stripes \
                 (pool_id, stripe, capacity, free) VALUES (900, 0, 1, 0); \
             PREPARE claim (int4[], int2[], int2[], int4[], int4, int4, int8, int2[], int4[], \
                            int2[], int4[], int2[], int2[], int2[], int2, bool, uuid[], timestamptz) AS {}",
            CLAIM_ATTEMPTS_SIMPLE.sql()
        ))
        .await
        .expect("a full cluster limit and the claim");
    let (mut scans, mut plans) = (Vec::new(), Vec::new());
    for free in [0, 1] {
        client
            .batch_execute(&format!(
                "UPDATE perennial.perennial_queue_permit_stripes SET free = {free} WHERE pool_id = 900"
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

/// One waiting entry on each route, due after the 500 that a claim before it took.
const ONE_NEWER_ON_EACH_ROUTE: &str = "SET session_replication_role = replica; \
     INSERT INTO perennial.perennial_attempt_queue \
         (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
          origin, suspect_count, retention_class_id) \
     SELECT gen_random_uuid(), now() - interval '1 second', 9000 + g, 3, 50, 1, 1, 0, 1, 0, 1 \
     FROM generate_series(1, 10) g; \
     RESET session_replication_role";

/// Delayed entries: 500 on each route, due in one hour.
const LATER_ON_EACH_ROUTE: &str = "SET session_replication_role = replica; \
     INSERT INTO perennial.perennial_attempt_queue \
         (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
          origin, suspect_count, retention_class_id) \
     SELECT gen_random_uuid(), now() + interval '1 hour', 9001 + g % 10, 4, 50, 1, 1, 0, 1, 0, 1 \
     FROM generate_series(1, 5000) g; \
     RESET session_replication_role";

/// The most pages that the look reads for one route: the levels of the index down to one leaf
/// page, one more leaf page where the range of the route ends, and the page of the entry.
const PAGES_OF_ONE_ROUTE: f64 = 4.0;

/// The nodes at `node` and below it that read the attempt queue from the newest entry back.
fn look_scans<'plan>(node: &'plan Value, found: &mut Vec<&'plan Value>) {
    let text = |name: &str| node.get(name).and_then(Value::as_str);
    if text("Relation Name") == Some("perennial_attempt_queue")
        && text("Scan Direction") == Some("Backward")
    {
        found.push(node);
    }
    let children = node.get("Plans").and_then(Value::as_array);
    for child in children.into_iter().flatten() {
        look_scans(child, found);
    }
}

/// The pages that the scan `node` read for each of its loops.
fn pages_of_each_loop(node: &Value) -> f64 {
    let number = |name: &str| node.get(name).and_then(Value::as_f64).unwrap_or(0.0);
    (number("Shared Hit Blocks") + number("Shared Read Blocks")) / number("Actual Loops").max(1.0)
}

/// Runs `statement` and returns its plan with the pages of each node.
async fn measured_plan(client: &tokio_postgres::Client, statement: &str) -> Value {
    let explained: Value = client
        .query_one(
            &format!("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) {statement}"),
            &[],
        )
        .await
        .expect("run the statement")
        .get(0);
    explained[0]["Plan"].clone()
}

/// A session with the prepared claim, on a queue where each of ten routes has 500 dead entries
/// one newer waiting one and 500 delayed ones, under a cluster limit with a free permit. The second session holds
/// the snapshot that keeps the dead entries.
async fn a_queue_with_dead_entries(url: &str) -> (tokio_postgres::Client, tokio_postgres::Client) {
    let client = crate::test_support::connect(url).await;
    fill_attempt_queue(&client).await;
    client
        .batch_execute(NO_AUTOVACUUM)
        .await
        .expect("no vacuum of the queue");
    let old_snapshot = crate::test_support::connect(url).await;
    old_snapshot
        .batch_execute(
            "BEGIN ISOLATION LEVEL REPEATABLE READ; \
             SELECT count(*) FROM perennial.perennial_attempt_queue",
        )
        .await
        .expect("hold an old snapshot");
    client
        .batch_execute("DELETE FROM perennial.perennial_attempt_queue")
        .await
        .expect("the claims before took every entry");
    client
        .batch_execute(ONE_NEWER_ON_EACH_ROUTE)
        .await
        .expect("one newer entry on each route");
    client
        .batch_execute(LATER_ON_EACH_ROUTE)
        .await
        .expect("the delayed entries of each route");
    client
        .batch_execute(&format!(
            "{KEPT_SESSION_SETUP_SQL}; \
             INSERT INTO perennial.perennial_queue_permit_pools \
                 (pool_id, permit_limit, queue_id, kind, stripe_count) VALUES (900, 1, NULL, 2, 1); \
             INSERT INTO perennial.perennial_queue_permit_stripes \
                 (pool_id, stripe, capacity, free) VALUES (900, 0, 1, 1); \
             PREPARE claim (int4[], int2[], int2[], int4[], int4, int4, int8, int2[], int4[], \
                            int2[], int4[], int2[], int2[], int2[], int2, bool, uuid[], timestamptz) AS {}",
            CLAIM_ATTEMPTS_SIMPLE.sql()
        ))
        .await
        .expect("a cluster limit with a free permit and the claim");
    (client, old_snapshot)
}

/// The look of a claim under a limit reads each route for itself and walks over no entry that
/// a claim took before, and over no delayed one: it begins at the present time and not at the
/// newest entry of the route. An old snapshot keeps the 500 dead entries of each route in the index;
/// the control reads one route from its oldest entry, so the test shows that they are there.
#[tokio::test]
async fn the_look_of_a_claim_reads_few_pages_of_each_route_beside_dead_entries() {
    let fx = TaskSendFixture::new().await;
    let (client, old_snapshot) = a_queue_with_dead_entries(fx.pool.url()).await;
    let values = claim_values(registration_of(&fx.core, fx.ids.worker_id).await)
        .replace(", NULL, false,", ", NULL, true,");

    let plan = measured_plan(&client, &format!("EXECUTE claim ({values})")).await;
    let mut looks = Vec::new();
    look_scans(&plan, &mut looks);
    let [look] = looks.as_slice() else {
        panic!("one scan looks for due entries: {plan:#}");
    };
    let condition = look.get("Index Cond").and_then(Value::as_str).unwrap_or("");
    assert!(
        condition.contains("route_id =") && condition.contains("priority ="),
        "{condition}"
    );
    let number = |name: &str| look.get(name).and_then(Value::as_f64).unwrap_or(0.0);
    assert_eq!(number("Actual Loops"), 10.0, "one read for each route");
    assert_eq!(number("Actual Rows"), 1.0, "each route has a due entry");
    assert_eq!(number("Rows Removed by Filter"), 0.0, "{look:#}");
    let pages = pages_of_each_loop(look);
    assert!(pages <= PAGES_OF_ONE_ROUTE, "{pages} pages: {look:#}");

    let from_the_oldest = measured_plan(
        &client,
        "SELECT due_at FROM perennial.perennial_attempt_queue \
         WHERE route_id = 9001 AND priority = 50 AND claimed_at IS NULL AND parked_at IS NULL \
           AND due_at <= now() ORDER BY due_at LIMIT 1",
    )
    .await;
    let pages = pages_of_each_loop(&from_the_oldest);
    assert!(
        pages > 5.0 * PAGES_OF_ONE_ROUTE,
        "the dead entries are not in the way: {pages} pages: {from_the_oldest:#}"
    );
    client
        .batch_execute("DELETE FROM perennial.perennial_attempt_queue WHERE task_name_id = 3")
        .await
        .expect("the due entries go, the delayed ones stay");
    let plan = measured_plan(&client, &format!("EXECUTE claim ({values})")).await;
    let mut looks = Vec::new();
    look_scans(&plan, &mut looks);
    let found = looks
        .first()
        .and_then(|look| look.get("Actual Rows"))
        .and_then(Value::as_f64);
    assert_eq!(found, Some(0.0), "a delayed entry is not due: {plan:#}");
    old_snapshot
        .batch_execute("ROLLBACK")
        .await
        .expect("let the old snapshot go");
}
