//! A claim does work in proportion to the entries that it takes, whatever state the
//! statistics of the queue are in when its plan is made. The plan for any values stays
//! until the next `ANALYZE`, so a benchmark or a new installation can keep a plan that
//! was made on an empty queue, or on one whose entries were all claimed.

use serde_json::Value;

use super::*;
use crate::broker::claims::take_sql::CLAIM_ATTEMPTS_SIMPLE;
use crate::broker::registries::WorkerRegistration;
use crate::test_support::queue_plans::{fill_attempt_queue, PLANNERS};
use perennial_core_db::db::KEPT_SESSION_SETUP_SQL;

/// The entries that the measured claim takes.
const TAKEN: usize = 250;

/// The queue was never analysed: the server has no count and no value of its rows.
const NEVER_READ: &str =
    "CREATE TEMP TABLE kept AS SELECT * FROM perennial.perennial_attempt_queue; \
     TRUNCATE perennial.perennial_attempt_queue; \
     DELETE FROM pg_statistic WHERE starelid = 'perennial.perennial_attempt_queue'::regclass; \
     INSERT INTO perennial.perennial_attempt_queue SELECT * FROM kept";

/// The statistics are of the empty queue; then all entries wait.
const REFILL: &str = "CREATE TEMP TABLE kept AS SELECT * FROM perennial.perennial_attempt_queue; \
     TRUNCATE perennial.perennial_attempt_queue; ANALYZE perennial.perennial_attempt_queue; \
     INSERT INTO perennial.perennial_attempt_queue SELECT * FROM kept";

/// The statistics say that every entry is claimed; then all of them wait again.
const ALL_CLAIMED: &str = "UPDATE perennial.perennial_attempt_queue SET state = 2, worker_id = 1, \
         claim_generation = nextval('perennial.perennial_claim_generation'), claims = 1, \
         claimed_at = now(), lease_until = now() + interval '1 hour'; \
     ANALYZE perennial.perennial_attempt_queue; \
     UPDATE perennial.perennial_attempt_queue SET state = 1, worker_id = NULL, \
         claim_generation = NULL, claims = 0, claimed_at = NULL, lease_until = NULL";

/// The nodes at `node` and below it that refused rows, by a join filter or by a filter,
/// with the count of all their loops.
fn refusing_nodes(node: &Value, found: &mut Vec<(String, f64)>) {
    let number = |name: &str| node.get(name).and_then(Value::as_f64).unwrap_or(0.0);
    let text = |name: &str| node.get(name).and_then(Value::as_str).unwrap_or("");
    let refused = (number("Rows Removed by Join Filter") + number("Rows Removed by Filter"))
        * number("Actual Loops");
    if refused > 0.0 {
        let place = format!(
            "{} {} {} {}",
            text("Node Type"),
            text("Alias"),
            text("Join Filter"),
            text("Filter")
        );
        found.push((place, refused));
    }
    for child in node
        .get("Plans")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        refusing_nodes(child, found);
    }
}

/// How the update finds the taken entries: the join above the scan `q` of the queue, that
/// scan, its index and its index condition.
#[derive(Debug, Clone, PartialEq, Eq)]
struct UpdateLookup {
    join: String,
    scan: String,
    index: String,
    condition: String,
}

/// The lookup of the update below `node`, which has the parent `join`.
fn update_lookup(node: &Value, join: &str) -> Option<UpdateLookup> {
    let text = |name: &str| node.get(name).and_then(Value::as_str).unwrap_or("");
    let is_queue_scan = text("Alias") == "q" && text("Node Type").ends_with("Scan");
    if is_queue_scan {
        return Some(UpdateLookup {
            join: join.to_owned(),
            scan: text("Node Type").to_owned(),
            index: text("Index Name").to_owned(),
            condition: text("Index Cond").to_owned(),
        });
    }
    node.get("Plans")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .find_map(|child| update_lookup(child, text("Node Type")))
}

/// The rows of the attempt queue that the scans at `node` and below it gave, in all
/// their loops.
fn queue_rows_read(node: &Value) -> f64 {
    let number = |name: &str| node.get(name).and_then(Value::as_f64).unwrap_or(0.0);
    let is_scan = node
        .get("Node Type")
        .and_then(Value::as_str)
        .is_some_and(|name| name.ends_with("Scan"));
    let of_the_queue =
        node.get("Relation Name").and_then(Value::as_str) == Some("perennial_attempt_queue");
    let here = match is_scan && of_the_queue {
        true => number("Actual Rows") * number("Actual Loops"),
        false => 0.0,
    };
    let children = node.get("Plans").and_then(Value::as_array);
    here + children
        .into_iter()
        .flatten()
        .map(queue_rows_read)
        .sum::<f64>()
}

/// The values of the claim of [`TAKEN`] entries by the worker of `registration` from the ten
/// routes. Each route has a queue of its own. Every queue and the cluster have a limit with one place
/// for each entry; the places of queue `9001 + n` are on stripe `n`.
pub(super) fn claim_values(registration: WorkerRegistration) -> String {
    let WorkerRegistration {
        worker_id,
        booted_at,
    } = registration;
    let booted_at = booted_at.to_rfc3339();
    let list = |values: &mut dyn Iterator<Item = usize>| {
        let values: Vec<String> = values.map(|value| value.to_string()).collect();
        format!("'{{{}}}'", values.join(","))
    };
    let routes = list(&mut (9_001..=9_010));
    let priorities = list(&mut std::iter::repeat_n(50, 10));
    let firsts = list(&mut (0..10).map(|queue| queue * TAKEN + 1));
    let counts = list(&mut std::iter::repeat_n(TAKEN, 10));
    let queue_stripes = list(&mut (0..10 * TAKEN).map(|slot| slot / TAKEN));
    let cluster_stripes = list(&mut std::iter::repeat_n(3, TAKEN));
    format!(
        "{routes}, {routes}, {priorities}, '{{}}', {TAKEN}, {worker_id}, 60000000, {routes}, \
         {firsts}, {queue_stripes}, {counts}, {cluster_stripes}, '{{}}', '{{}}', NULL, false, \
         '{{}}', '{booted_at}'"
    )
}

/// The plan of one claim that runs after `statistics`, and is rolled back. Each taken
/// entry holds a place of its own queue and of the cluster.
async fn plan_of_a_claim(
    client: &tokio_postgres::Client,
    (statistics, planner): (&str, &str),
    values: &str,
) -> Value {
    let claim = CLAIM_ATTEMPTS_SIMPLE.sql();
    client
        .batch_execute(&format!(
            "BEGIN; SET LOCAL session_replication_role = replica; {statistics}; \
             {planner}; \
             PREPARE claim (int4[], int2[], int2[], int4[], int4, int4, int8, int2[], int4[], \
                            int2[], int4[], int2[], int2[], int2[], int2, bool, uuid[], timestamptz) AS {claim}"
        ))
        .await
        .expect("prepare the claim");
    let row = client
        .query_one(
            &format!("EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE claim ({values})"),
            &[],
        )
        .await
        .expect("run the claim");
    let placed: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_attempt_queue \
             WHERE state = 2 AND queue_stripe = route_id - 9001 AND cluster_stripe = 3",
            &[],
        )
        .await
        .expect("the places of the taken entries")
        .get(0);
    assert_eq!(usize::try_from(placed), Ok(TAKEN), "{statistics}");
    client
        .batch_execute("ROLLBACK; DEALLOCATE claim")
        .await
        .expect("undo the claim");
    let explained: Value = row.get(0);
    explained[0]["Plan"].clone()
}

#[tokio::test]
async fn a_claim_works_in_proportion_to_what_it_takes_in_every_state_of_the_statistics() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    fill_attempt_queue(&client).await;
    client
        .batch_execute(
            "INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
             SELECT 9000 + g, 50 FROM generate_series(1, 10) g",
        )
        .await
        .expect("the priorities of the routes");
    client
        .batch_execute(KEPT_SESSION_SETUP_SQL)
        .await
        .expect("the session settings of the core");
    let values = claim_values(registration_of(&fx.core, fx.ids.worker_id).await);
    let mut failures = Vec::new();
    let mut lookups = Vec::new();
    let [as_the_core, nested_loops_alone] = PLANNERS;
    for (state, statistics, planner) in [
        ("read while all waited", "SELECT 1", as_the_core),
        ("never read", NEVER_READ, as_the_core),
        ("read while empty", REFILL, as_the_core),
        ("read while all were claimed", ALL_CLAIMED, as_the_core),
        (
            "never read, nested loops alone",
            NEVER_READ,
            nested_loops_alone,
        ),
    ] {
        let plan = plan_of_a_claim(&client, (statistics, planner), &values).await;
        let taken = plan.get("Actual Rows").and_then(Value::as_f64);
        assert_eq!(taken, Some(TAKEN as f64), "statistics {state}: {plan:#}");
        let mut nodes = Vec::new();
        refusing_nodes(&plan, &mut nodes);
        let refused: f64 = nodes.iter().map(|(_, refused)| refused).sum();
        if refused > TAKEN as f64 {
            failures.push(format!(
                "statistics {state}: {refused} rows refused: {nodes:#?}"
            ));
        }
        let lookup = update_lookup(&plan, "").expect("the update scans the queue");
        if (lookup.join.as_str(), lookup.index.as_str())
            != ("Nested Loop", "perennial_attempt_queue_pkey")
        {
            failures.push(format!(
                "statistics {state}: the update reads by {lookup:?}"
            ));
        }
        lookups.push(lookup);
        // The heads read at most the limit on each of the ten routes. The lock, the
        // update and the next due time read at most the limit once each.
        let read = queue_rows_read(&plan);
        if read > (13 * TAKEN) as f64 {
            failures.push(format!(
                "statistics {state}: {read} queue rows read: {plan:#}"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    // One plan for the update, with statistics and without them.
    lookups.dedup();
    assert_eq!(lookups.len(), 1, "{lookups:#?}");
}
