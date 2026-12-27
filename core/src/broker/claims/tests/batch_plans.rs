//! The statements that a batch of claimed attempts runs before its bodies do work in
//! proportion to the batch: no plan compares every member with every other, neither
//! the plan for any values (the kept sessions of the core force it) nor the plan for
//! the given values (a session behind PgBouncer uses it).

use serde_json::Value;

use super::*;
use crate::test_support::queue_plans::{
    fill_attempt_queue, plan_in_a_core_session, reads_index, whole_relation_reads, PLANNERS,
};
use crate::workflow_engine::port_tests::run_end_support::durable_spec;
use crate::workflow_engine::port_tests::support::{GraphTestHarness, HarnessConfig};

/// The members of the batch: enough that a comparison of every pair is far above the
/// ceiling (about 250 times).
pub(super) const BATCH: usize = 250;

/// Sends and claims [`BATCH`] attempts.
pub(super) async fn claimed_batch(fx: &TaskSendFixture) -> Vec<ClaimedAttempt> {
    let client = crate::test_support::connect(fx.pool.url()).await;
    let queue_id = fx.ids.queues["default"];
    let route = ClaimRouteInput {
        route_id: route_id_for(&client, queue_id, 1).await,
        queue_id,
        queue_priority: 50,
        execution_mode: ExecutionMode::Isolated,
    };
    for _member in 0..BATCH {
        let _sent = send_plain(fx, "plain_task", b"{}").await;
    }
    let mut claimed = Vec::with_capacity(BATCH);
    while claimed.len() < BATCH {
        let pass = claim_attempts(
            &fx.core,
            StatementLog::Off,
            &claim_request(fx, route, BATCH),
        )
        .await
        .expect("a claim pass");
        assert!(!pass.claimed.is_empty(), "a pass claims a waiting entry");
        claimed.extend(pass.claimed);
    }
    claimed
}

/// The text of an array parameter of the SQL type `element`.
pub(super) fn array_text(values: impl Iterator<Item = String>, element: &str) -> String {
    let values: Vec<String> = values.map(|value| format!("'{value}'")).collect();
    format!("ARRAY[{}]::{element}[]", values.join(","))
}

/// The rows that the joins of `node` and of its children compared and refused: the
/// count of one loop times the loops.
pub(super) fn rows_refused_by_joins(node: &Value) -> f64 {
    let number = |name: &str| node.get(name).and_then(Value::as_f64).unwrap_or(0.0);
    let children = node.get("Plans").and_then(Value::as_array);
    number("Rows Removed by Join Filter") * number("Actual Loops")
        + children
            .into_iter()
            .flatten()
            .map(rows_refused_by_joins)
            .sum::<f64>()
}

/// Runs `sql` with `values` under `plan_cache_mode = mode` and the settings `planner`, and
/// rolls it back: the rows that its joins refused.
async fn refused_in_a_run(
    client: &tokio_postgres::Client,
    (mode, planner): (&str, &str),
    types: &str,
    sql: &str,
    values: &str,
) -> f64 {
    client
        .batch_execute(&format!(
            "BEGIN; SET LOCAL plan_cache_mode = {mode}; {planner}; PREPARE measured ({types}) AS {sql}"
        ))
        .await
        .expect("prepare the statement");
    let row = client
        .query_one(
            &format!("EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE measured ({values})"),
            &[],
        )
        .await
        .expect("run the statement");
    client
        .batch_execute("ROLLBACK; DEALLOCATE measured")
        .await
        .expect("undo the run");
    let explained: Value = row.get(0);
    rows_refused_by_joins(&explained[0]["Plan"])
}

/// The read of the inputs of the runs of `claimed`, for the leaf of its first run:
/// with no owning workflow runs, and with them.
async fn input_reads_of(
    client: &tokio_postgres::Client,
    claimed: &[ClaimedAttempt],
) -> [String; 2] {
    let task_runs: String = client
        .query_one(
            "SELECT c.relname::text FROM perennial.perennial_task_runs t \
             JOIN pg_class c ON c.oid = t.tableoid WHERE t.id = $1",
            &[&claimed[0].task_run_id],
        )
        .await
        .expect("the leaf of the first run")
        .get(0);
    let leaf = InputLeaf {
        retention_class_id: claimed[0].retention_class_id,
        superseded_attempts: task_runs.replace(
            "perennial_task_runs",
            "perennial_task_run_superseded_attempts",
        ),
        workflow_runs: "perennial_workflow_runs".to_owned(),
        task_runs,
    };
    [input_read_sql(&leaf, false), input_read_sql(&leaf, true)]
}

#[tokio::test]
async fn the_plan_of_a_batch_begin_joins_nothing_and_reads_the_queue_by_its_key() {
    let pool = crate::test_support::migrated_pool().await;
    let client = crate::test_support::connect(pool.url()).await;
    fill_attempt_queue(&client).await;
    client
        .batch_execute(
            "CREATE TABLE perennial.batch_plan_runs \
             PARTITION OF perennial.perennial_workflow_runs DEFAULT",
        )
        .await
        .expect("a leaf of the workflow runs");
    for sql in [
        BEGIN_UPDATE_BATCH.sql().to_owned(),
        begin_update_steps_sql("batch_plan_runs"),
    ] {
        let plan = plan_in_a_core_session(&client, &sql).await;
        assert!(
            !plan
                .iter()
                .any(|line| line.contains("Nested Loop") || line.contains("Join")),
            "the begin joins the batch: {plan:#?}"
        );
        assert!(
            reads_index(&plan, "perennial_attempt_queue_pkey"),
            "the begin does not read the queue by its key: {plan:#?}"
        );
    }
}

#[tokio::test]
async fn no_statement_before_the_bodies_compares_the_members_of_a_batch_with_each_other() {
    let fx = TaskSendFixture::new().await;
    let claimed = claimed_batch(&fx).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let ids = array_text(claimed.iter().map(|c| c.task_run_id.to_string()), "uuid");
    let generations = array_text(
        claimed.iter().map(|c| c.claim_generation.to_string()),
        "bigint",
    );
    let attempts = array_text(claimed.iter().map(|c| c.attempt.to_string()), "smallint");
    let class = claimed[0].retention_class_id;
    let begin_values = format!("{ids}, {generations}, {ids}, {}", fx.ids.worker_id);
    let begin_types = "uuid[], bigint[], uuid[], integer";
    let input_types = "uuid[], smallint, smallint[], smallint".to_owned();
    let input_values =
        format!("{ids}, {class}::smallint, {attempts}, {FRESH_RULE_PROBE_DEPTH}::smallint");
    let [input_read, owned_input_read] = input_reads_of(&client, &claimed).await;
    let statements = [
        (
            begin_types.to_owned(),
            BEGIN_UPDATE_BATCH.sql().to_owned(),
            begin_values.clone(),
        ),
        (
            format!("{begin_types}, smallint"),
            begin_update_steps_sql("perennial_workflow_runs"),
            format!("{begin_values}, {class}::smallint"),
        ),
        (input_types.clone(), input_read, input_values.clone()),
        (input_types, owned_input_read, input_values),
    ];
    for statistics in ["", "ANALYZE perennial.perennial_attempt_queue"] {
        client.batch_execute(statistics).await.expect("statistics");
        for mode in ["force_generic_plan", "force_custom_plan"] {
            for (planner, (types, sql, values)) in PLANNERS
                .iter()
                .flat_map(|planner| statements.iter().map(move |statement| (planner, statement)))
            {
                let settings = (mode, *planner);
                let refused = refused_in_a_run(&client, settings, types, sql, values).await;
                assert!(
                    refused <= BATCH as f64,
                    "{refused} rows refused by joins for {BATCH} members, {mode}, {planner}, \
                     statistics {statistics:?}: {sql}"
                );
            }
        }
    }
}

/// The leaf of the task runs of `class` that takes the sends of now, with its
/// leaf of superseded attempts.
async fn leaf_of_now(
    fx: &TaskSendFixture,
    client: &tokio_postgres::Client,
    class: i16,
) -> InputLeaf {
    let id = fx.mint_id_at_db_now().await;
    let task_runs: String = client
        .query_one(
            "SELECT perennial.perennial_task_fact_leaf_name('perennial_task_runs', $1, $2)",
            &[&class, &id],
        )
        .await
        .expect("the name of the leaf of now")
        .get(0);
    InputLeaf {
        retention_class_id: class,
        superseded_attempts: task_runs.replace(
            "perennial_task_runs",
            "perennial_task_run_superseded_attempts",
        ),
        workflow_runs: "perennial_workflow_runs".to_owned(),
        task_runs,
    }
}

/// Checks that the plan of each form of the input read of `leaf`, for any
/// values and under the settings of a kept session, reads the task runs of the
/// leaf by their primary key and never reads the whole leaf.
async fn assert_the_input_read_goes_by_the_key(
    client: &tokio_postgres::Client,
    leaf: &InputLeaf,
    state: &str,
) {
    let key: String = client
        .query_one(
            "SELECT c.relname::text FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
             WHERE i.indrelid = ('perennial.' || $1)::regclass AND i.indisprimary",
            &[&leaf.task_runs],
        )
        .await
        .expect("the primary key of the leaf")
        .get(0);
    for sql in [input_read_sql(leaf, false), input_read_sql(leaf, true)] {
        let plan = plan_in_a_core_session(client, &sql).await;
        assert!(
            reads_index(&plan, &key),
            "{state}: the input read does not read the leaf by its key: {plan:#?}"
        );
        let whole: Vec<&str> = whole_relation_reads(&plan)
            .into_iter()
            .filter(|line| {
                line.contains(leaf.task_runs.as_str())
                    || line.contains(leaf.superseded_attempts.as_str())
            })
            .collect();
        assert!(
            whole.is_empty(),
            "{state}: the input read reads a whole leaf {whole:?}: {plan:#?}"
        );
    }
}

/// A connection holds the input read prepared for a leaf, and the server
/// keeps the plan that it made at the first read on that connection: perhaps
/// for an empty leaf. The plan for any values reads the task runs by their key
/// in each state of the leaf: empty, grown with no statistics, and grown with
/// statistics.
#[tokio::test]
async fn the_kept_plan_of_the_input_read_goes_by_the_key_in_each_state_of_its_leaf() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let leaf = leaf_of_now(&fx, &client, fx.period_14d_class).await;
    assert_the_input_read_goes_by_the_key(&client, &leaf, "an empty leaf").await;

    let claimed = claimed_batch(&fx).await;
    let [of_the_batch, _owned] = input_reads_of(&client, &claimed).await;
    assert_eq!(
        of_the_batch,
        input_read_sql(&leaf, false),
        "the batch is in the leaf of now"
    );
    assert_the_input_read_goes_by_the_key(&client, &leaf, "a grown leaf, no statistics").await;

    client
        .batch_execute(&format!("ANALYZE perennial.{}", leaf.task_runs))
        .await
        .expect("the statistics of the leaf");
    assert_the_input_read_goes_by_the_key(&client, &leaf, "a grown leaf with statistics").await;
}

/// The workflow runs that grow the leaf of the plan test of the begin of step
/// attempts.
const GROWN_RUNS: i64 = 50;

/// Checks that the plan of the begin update of step attempts on `leaf`, for any
/// values and under the settings of a kept session, reads the leaf and never
/// reads the whole of it.
async fn assert_the_begin_of_steps_reads_no_whole_leaf(
    client: &tokio_postgres::Client,
    leaf: &str,
    state: &str,
) {
    let plan = plan_in_a_core_session(client, &begin_update_steps_sql(leaf)).await;
    assert!(
        plan.iter().any(|line| line.contains(leaf)),
        "{state}: the plan does not name the leaf: {plan:#?}"
    );
    let whole: Vec<&str> = whole_relation_reads(&plan)
        .into_iter()
        .filter(|line| line.contains(leaf))
        .collect();
    assert!(
        whole.is_empty(),
        "{state}: the begin of step attempts reads a whole leaf {whole:?}: {plan:#?}"
    );
}

/// A connection holds the begin update of step attempts prepared for a leaf of
/// the workflow runs, and the server can keep the plan that it made for a new
/// leaf. The plan for any values reads no leaf as a whole: a leaf with one run
/// and no statistics, and the same leaf with more runs and statistics.
///
/// The name of the leaf is read from the row of the first run. A run that
/// starts after a change of the period goes to another leaf, and the leaf of
/// the first run is then smaller: the test holds for it too.
#[tokio::test]
async fn the_kept_plan_of_the_begin_of_step_attempts_reads_no_leaf_as_a_whole() {
    const PARENT: &str = "dur.begin_plan";
    let config = HarnessConfig::default().with_workflow(durable_spec(PARENT));
    let h = GraphTestHarness::new(config).await;
    let client = h.db.connect().await;
    let first = h.start_graph(PARENT, 1, b"{}").await;
    let leaf = h.run_leaf_of(first).await;
    let new = "a leaf with one run and no statistics";
    assert_the_begin_of_steps_reads_no_whole_leaf(&client, &leaf, new).await;

    for _run in 1..GROWN_RUNS {
        let _run_id = h.start_graph(PARENT, 1, b"{}").await;
    }
    client
        .batch_execute(&format!("ANALYZE perennial.{leaf}"))
        .await
        .expect("the statistics of the leaf");
    assert_the_begin_of_steps_reads_no_whole_leaf(&client, &leaf, "a grown leaf with statistics")
        .await;
    h.teardown().await;
}

/// The run and the claim generation are one pair: two items of one batch that name
/// the generations of each other begin nothing.
#[tokio::test]
async fn an_item_with_the_claim_generation_of_another_item_does_not_begin() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let queue_id = fx.ids.queues["default"];
    let route = ClaimRouteInput {
        route_id: route_id_for(&client, queue_id, 1).await,
        queue_id,
        queue_priority: 50,
        execution_mode: ExecutionMode::Isolated,
    };
    let _first = send_plain(&fx, "plain_task", b"{}").await;
    let _second = send_plain(&fx, "plain_task", b"{}").await;
    let pass = claim_attempts(&fx.core, StatementLog::Off, &claim_request(&fx, route, 2))
        .await
        .expect("a claim pass");
    let right: Vec<BeginAttemptItem> = pass
        .claimed
        .iter()
        .map(|claimed| BeginAttemptItem::from_claimed(claimed, None))
        .collect();
    assert_eq!(right.len(), 2);
    let mut swapped = right.clone();
    swapped[0].claim_generation = right[1].claim_generation;
    swapped[1].claim_generation = right[0].claim_generation;

    for (items, begins) in [(swapped, false), (right, true)] {
        let answer = begin_attempt_batch(
            &fx.core,
            StatementLog::Off,
            fx.ids.worker_id,
            &items,
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("a begin");
        for item in &items {
            let outcome = &answer.outcomes[&item.task_run_id];
            assert_eq!(
                matches!(outcome, BeginAttemptOutcome::Begun { .. }),
                begins,
                "{outcome:?}"
            );
        }
    }
}
