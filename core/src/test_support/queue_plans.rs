//! The plan of a statement on a queue with many waiting entries, under the session
//! settings of the core.

use serde_json::Value;
use tokio_postgres::{Client, SimpleQueryMessage};
use uuid::Uuid;

use super::LogCapture;
use perennial_core_db::db::KEPT_SESSION_SETUP_SQL;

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
             CREATE TABLE perennial.queue_plan_runs \
                 PARTITION OF perennial.perennial_workflow_runs DEFAULT; \
             INSERT INTO perennial.perennial_claim_routes (route_id, queue_id, kind, execution_mode) \
             SELECT 9000 + g, 9000 + g, 1, 1 FROM generate_series(1, 10) g; \
             INSERT INTO perennial.perennial_queue_pauses (command_id, paused_at, queue_id) \
             VALUES (gen_random_uuid(), now(), 9001); \
             INSERT INTO perennial.perennial_wake_up_queue \
                 (workflow_run_id, due_at, route_id, priority, state, retention_class_id) \
             SELECT gen_random_uuid(), now() - interval '1 minute', 9001 + g % 10, 50, 1, 1 \
             FROM generate_series(1, {WAITING_ENTRIES}) g; \
             ANALYZE perennial.perennial_wake_up_queue; \
             ANALYZE perennial.perennial_claim_routes; \
             ANALYZE perennial.perennial_queue_pauses; \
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
             INSERT INTO perennial.perennial_claim_routes (route_id, queue_id, kind, execution_mode) \
             SELECT 9000 + g, 9000 + g, 1, 1 FROM generate_series(1, 10) g; \
             INSERT INTO perennial.perennial_attempt_queue \
                 (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
                  origin, suspect_count, retention_class_id) \
             SELECT gen_random_uuid(), now() - interval '1 minute', 9001 + g % 10, 1, 50, 1, 1, 0, \
                    1, 0, 1 \
             FROM generate_series(1, {WAITING_ENTRIES}) g; \
             ANALYZE perennial.perennial_attempt_queue; \
             ANALYZE perennial.perennial_claim_routes; \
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

/// The settings that a plan test runs with: the plan that the core gets, and the worst one
/// that the form of a statement allows. With nested loops alone a join of a batch with
/// itself shows its whole square, also when the estimates of today lead to a hash join.
pub(crate) const PLANNERS: [&str; 2] = [
    "SET enable_hashjoin = on; SET enable_mergejoin = on",
    "SET enable_hashjoin = off; SET enable_mergejoin = off",
];

/// The lines of `plan` (text form, as [`plan_in_a_core_session`] gives it)
/// that read a relation as a whole: a sequential scan, or a scan of an index
/// with no condition on the index. A statement that a connection holds
/// prepared keeps the plan of its first use, so a plan that is made for an
/// empty relation must have none of these lines either.
pub(crate) fn whole_relation_reads(plan: &[String]) -> Vec<&str> {
    plan.iter()
        .enumerate()
        .filter(|(at, line)| {
            let by_index = line.contains("Index Scan") || line.contains("Index Only Scan");
            let with_condition = plan
                .get(at + 1)
                .is_some_and(|next| next.contains("Index Cond"));
            line.contains("Seq Scan") || (by_index && !with_condition)
        })
        .map(|(_at, line)| line.as_str())
        .collect()
}

/// The lines of `plan` (text form, as [`plan_in_a_core_session`] gives it)
/// that hold a join filter: the join compares each row of its one side with
/// each row of its other side, and no index finds the rows that match.
pub(crate) fn join_filters(plan: &[String]) -> Vec<&str> {
    plan.iter()
        .filter(|line| line.contains("Join Filter"))
        .map(String::as_str)
        .collect()
}

/// The texts of the statements `names` in the statement log that `capture` kept,
/// each text once, with the name of its statement.
///
/// # Panics
///
/// When the capture did not keep every event, or when the log has no statement of
/// one of the names.
pub(crate) fn logged_texts_of(capture: &LogCapture, names: &[&str]) -> Vec<(String, String)> {
    assert_eq!(
        capture.events_past_bound(),
        0,
        "the capture kept every event"
    );
    let mut texts: Vec<(String, String)> = capture
        .events()
        .into_iter()
        .filter(|event| event.target == "perennial.sql")
        .filter_map(|event| {
            let name = event.field("statement")?.to_owned();
            names
                .contains(&name.as_str())
                .then_some((name, event.message))
        })
        .collect();
    texts.sort();
    texts.dedup();
    for name in names {
        assert!(
            texts.iter().any(|(logged, _sql)| logged == name),
            "the log has no {name}: {texts:?}"
        );
    }
    texts
}

/// Asserts that the plan for any values of each of `texts` (the name and the SQL of a
/// statement) reads no leaf of the workflow run `run` as a whole: for the leaves as
/// they are, with no statistics, and after an `ANALYZE` of them.
///
/// All failures come in one message.
pub(crate) async fn assert_no_whole_read_of_a_leaf_of_the_run(
    client: &Client,
    run: Uuid,
    texts: &[(String, String)],
) {
    let run_leaf = leaf_of_the_run(client, run).await;
    // The leaves of one run differ only in the name of their table: each
    // name ends with the class and the period of the run.
    let of_the_run = run_leaf
        .strip_prefix("perennial_workflow_runs")
        .expect("the leaf of the run is a leaf of perennial_workflow_runs");
    let mut failures = Vec::new();
    for statistics in ["no statistics", "after ANALYZE"] {
        for (name, sql) in texts {
            assert!(sql.contains(of_the_run), "{name} names no leaf: {sql}");
            let plan = plan_in_a_core_session(client, sql).await;
            failures.extend(
                whole_relation_reads(&plan)
                    .into_iter()
                    .filter(|line| line.contains(of_the_run))
                    .map(|line| format!("{name} ({statistics}): {line}: {plan:#?}")),
            );
        }
        analyze_the_leaves_that_end_with(client, of_the_run).await;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The leaf of `perennial_workflow_runs` that holds the row of `run`.
async fn leaf_of_the_run(client: &Client, run: Uuid) -> String {
    client
        .query_one(
            "SELECT c.relname::text FROM perennial.perennial_workflow_runs r \
             JOIN pg_class c ON c.oid = r.tableoid WHERE r.id = $1",
            &[&run],
        )
        .await
        .expect("the leaf of the run")
        .get(0)
}

/// The nodes of a plan that name a relation after ` on `. A `Bitmap Index Scan` is none
/// of them: it names an index there.
const NODES_ON_A_RELATION: [&str; 11] = [
    "Seq Scan",
    "Parallel Seq Scan",
    "Index Scan",
    "Parallel Index Scan",
    "Index Only Scan",
    "Parallel Index Only Scan",
    "Bitmap Heap Scan",
    "Tid Scan",
    "Insert",
    "Update",
    "Delete",
];

/// The relations that the nodes of `plan` (text form, as [`plan_in_a_core_session`]
/// gives it) read or write, in the order of the plan. A relation of two nodes is there
/// twice. Pure.
pub(crate) fn relations_of(plan: &[String]) -> Vec<&str> {
    plan.iter()
        .filter_map(|line| {
            let node = line.trim_start().trim_start_matches("->").trim_start();
            let on_a_relation = NODES_ON_A_RELATION
                .iter()
                .any(|name| node.starts_with(&format!("{name} ")));
            if !on_a_relation {
                return None;
            }
            let (_node, relation) = node.split_once(" on ")?;
            relation.split_whitespace().next()
        })
        .collect()
}

/// Asserts that the plan for any values of each of `texts` (the name and the SQL of a
/// statement) names the leaf of the workflow run `run` and no other leaf of
/// `perennial_workflow_runs`. A statement that reads the parent table has each of its
/// leaves in that plan, and it locks each of them at each run.
///
/// All failures come in one message, with `case`.
///
/// # Panics
///
/// When the parent table has one leaf only: the plans of both forms are then the same.
pub(crate) async fn assert_no_other_leaf_of_the_runs(
    client: &Client,
    run: Uuid,
    case: &str,
    texts: &[(String, String)],
) {
    let run_leaf = leaf_of_the_run(client, run).await;
    let leaves: Vec<String> = client
        .query(
            "SELECT c.relname::text \
             FROM pg_partition_tree('perennial.perennial_workflow_runs') t \
             JOIN pg_class c ON c.oid = t.relid WHERE t.isleaf",
            &[],
        )
        .await
        .expect("the leaves of the workflow runs")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert!(leaves.len() > 1, "{case}: one leaf only: {leaves:?}");
    let mut failures = Vec::new();
    for (name, sql) in texts {
        let plan = plan_in_a_core_session(client, sql).await;
        let relations = relations_of(&plan);
        if !relations.contains(&run_leaf.as_str()) {
            failures.push(format!("{case}: {name} reads no {run_leaf}: {plan:#?}"));
        }
        let others: Vec<&str> = relations
            .into_iter()
            .filter(|relation| *relation != run_leaf && leaves.iter().any(|leaf| leaf == relation))
            .collect();
        if !others.is_empty() {
            failures.push(format!("{case}: {name} names other leaves: {others:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Reads the statistics of each leaf whose name ends with `name_end`.
async fn analyze_the_leaves_that_end_with(client: &Client, name_end: &str) {
    let leaves = client
        .query(
            "SELECT c.relname::text FROM pg_class c \
             WHERE c.relnamespace = 'perennial'::regnamespace AND c.relkind = 'r' \
               AND right(c.relname, length($1)) = $1",
            &[&name_end],
        )
        .await
        .expect("the leaves of the run");
    for leaf in &leaves {
        let name: String = leaf.get(0);
        client
            .batch_execute(&format!("ANALYZE perennial.{name}"))
            .await
            .expect("the statistics of a leaf of the run");
    }
}

/// A statement that works on a batch, and the names of the batch in its plan.
pub(crate) struct BatchStatement<'a> {
    /// The name of the statement in a failure.
    pub(crate) name: &'a str,
    pub(crate) sql: &'a str,
    /// The aliases of the unnested arrays and of the common table expressions that
    /// hold one row for each member.
    pub(crate) members: &'a [&'a str],
}

/// Asserts that no plan of `statements` compares every member of the batch with every
/// other, under the settings of the core: on `tables` as the migrations and `setup`
/// left them, and after an `ANALYZE` of them.
///
/// All failures come in one message: the name, the statistics and the loop.
pub(crate) async fn assert_linear_in_the_batch(
    setup: &str,
    tables: &[&str],
    statements: &[BatchStatement<'_>],
) {
    let pool = crate::test_support::migrated_pool().await;
    let client = crate::test_support::connect(pool.url()).await;
    client.batch_execute(setup).await.expect("the setup");
    client
        .batch_execute(KEPT_SESSION_SETUP_SQL)
        .await
        .expect("the session settings of the core");
    let mut failures = Vec::new();
    for statistics in ["no statistics", "after ANALYZE"] {
        for planner in PLANNERS {
            client
                .batch_execute(planner)
                .await
                .expect("the joins that the planner may use");
            for statement in statements {
                let plan = generic_plan_tree(&client, statement.sql).await;
                let mut loops = Vec::new();
                loops_over_the_members(&plan, statement.members, &mut loops);
                failures.extend(
                    loops.into_iter().map(|found| {
                        format!("{} ({statistics}, {planner}): {found}", statement.name)
                    }),
                );
            }
        }
        for table in tables {
            client
                .batch_execute(&format!("ANALYZE perennial.{table}"))
                .await
                .expect("read the statistics of a table");
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The root node of the plan of `sql` for any values of its parameters.
async fn generic_plan_tree(client: &Client, sql: &str) -> Value {
    let messages = client
        .simple_query(&format!("EXPLAIN (GENERIC_PLAN, FORMAT JSON) {sql}"))
        .await
        .expect("explain the statement");
    let text: String = messages
        .iter()
        .filter_map(|message| {
            // `SimpleQueryMessage` is non-exhaustive: only its rows are read.
            let SimpleQueryMessage::Row(row) = message else {
                return None;
            };
            row.get(0).map(str::to_owned)
        })
        .collect();
    let explained: Value = serde_json::from_str(&text).expect("the plan is JSON");
    explained[0]["Plan"].clone()
}

/// Adds to `found` each nested loop below `node` that goes over the whole batch once
/// for each row of its other side: its inner side reads `members` again, or its join
/// filter compares them.
fn loops_over_the_members(node: &Value, members: &[&str], found: &mut Vec<String>) {
    let text = |name: &str| node.get(name).and_then(Value::as_str).unwrap_or("");
    let children: Vec<&Value> = node
        .get("Plans")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .collect();
    if text("Node Type") == "Nested Loop" {
        let filter = text("Join Filter");
        let filtered = members
            .iter()
            .find(|member| filter.contains(&format!("{member}.")));
        let read_again = children
            .iter()
            .filter(|child| {
                child.get("Parent Relationship").and_then(Value::as_str) == Some("Inner")
            })
            .find_map(|inner| member_scanned_in(inner, members));
        if let Some(member) = filtered.map(|member| (*member).to_owned()).or(read_again) {
            found.push(format!(
                "a nested loop over {member}, join filter {filter:?}"
            ));
        }
    }
    for child in children {
        loops_over_the_members(child, members, found);
    }
}

/// The first of `members` that `node` or a node below it scans.
fn member_scanned_in(node: &Value, members: &[&str]) -> Option<String> {
    let alias = node.get("Alias").and_then(Value::as_str);
    if let Some(alias) = alias.filter(|alias| members.contains(alias)) {
        return Some(alias.to_owned());
    }
    node.get("Plans")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .find_map(|child| member_scanned_in(child, members))
}

/// The relations of a plan are those that its nodes read or write: no index, no common
/// table expression, no function and no word of a condition.
#[test]
fn the_relations_of_a_plan_are_those_of_its_scans_and_its_writes() {
    let plan: Vec<String> = [
        "Insert on perennial_feed_pending",
        "  CTE ins",
        "    ->  Insert on perennial_task_runs",
        "          Conflict Arbiter Indexes: perennial_task_runs_pkey",
        "          InitPlan 1",
        "            ->  Append",
        "                  ->  Index Scan using runs_a_pkey on runs_a r_1",
        "                        Index Cond: ((id = $2) AND (retention_class_id = $13))",
        "                  ->  Seq Scan on runs_b r_2",
        "                        Filter: (name = 'Seq Scan on runs_c'::text)",
        "          ->  Bitmap Heap Scan on runs_d",
        "                ->  Bitmap Index Scan on runs_d_pkey",
        "          ->  Function Scan on unnest u",
        "  ->  CTE Scan on ins",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    assert_eq!(
        relations_of(&plan),
        [
            "perennial_feed_pending",
            "perennial_task_runs",
            "runs_a",
            "runs_b",
            "runs_d",
        ]
    );
}

/// The rule sees a loop over the batch, and accepts a loop that looks each member up
/// in an index.
#[tokio::test]
async fn a_loop_over_the_members_is_found_and_a_lookup_for_each_member_is_not() {
    let pool = crate::test_support::migrated_pool().await;
    let client = crate::test_support::connect(pool.url()).await;
    client
        .batch_execute(&format!("{KEPT_SESSION_SETUP_SQL}; {}", PLANNERS[1]))
        .await
        .expect("only nested loops");
    let mut found = Vec::new();
    let compared = "SELECT 1 FROM unnest($1::uuid[]) AS a(id) JOIN unnest($2::uuid[]) AS b(id) \
                    ON a.id = b.id";
    let plan = generic_plan_tree(&client, compared).await;
    loops_over_the_members(&plan, &["a", "b"], &mut found);
    assert_eq!(found.len(), 1, "{plan:#}");

    found.clear();
    let looked_up = "SELECT r.state FROM unnest($1::uuid[]) AS a(id) CROSS JOIN LATERAL ( \
                     SELECT q.state FROM perennial.perennial_attempt_queue q \
                     WHERE q.task_run_id = a.id OFFSET 0) AS r";
    let plan = generic_plan_tree(&client, looked_up).await;
    loops_over_the_members(&plan, &["a"], &mut found);
    assert!(found.is_empty(), "{found:?} {plan:#}");
}
