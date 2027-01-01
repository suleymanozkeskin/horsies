//! The plan of a send of one item with no key and the priority of its queue: its nodes are
//! counted. It has no step for a key, and it reads no row of its task, queue or route. The server
//! starts and ends every node of a plan at each run of the statement, also a node that finds no
//! row, so a step that the usual send does not need costs each send.

use std::collections::BTreeSet;

use serde_json::Value;

use super::SEND_ONE_ITEM;
use crate::broker::round_trip_ceilings::SEND_ONE_ITEM_PLAN_NODES;
use crate::history::identity::uuid7::mint_task_id;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_db::db::send_defaults_cache::RegisteredTarget;
use perennial_core_db::db::KEPT_SESSION_SETUP_SQL;
use perennial_core_model::core::defaults::LOCK_NS_CALL;

/// The nodes of the plan at `node` and below it, with every step and every sub-plan.
fn nodes_of(node: &Value) -> Vec<&Value> {
    let below = node.get("Plans").and_then(Value::as_array);
    std::iter::once(node)
        .chain(below.into_iter().flatten().flat_map(nodes_of))
        .collect()
}

/// The tables that the plan reads or writes.
fn tables_of(nodes: &[&Value]) -> BTreeSet<String> {
    nodes
        .iter()
        .filter_map(|node| node.get("Relation Name").and_then(Value::as_str))
        .map(str::to_owned)
        .collect()
}

/// The values of a send of one `plain_task` with the priority of its queue, as the arguments of
/// an `EXECUTE`.
fn values(fx: &TaskSendFixture) -> String {
    let id = mint_task_id().expect("a task run id");
    let (class, priority) = (fx.period_14d_class, fx.plain_task.own_queue.priority);
    let RegisteredTarget {
        registry,
        task_name_id,
        options_id,
        route_id,
    } = fx
        .plain_task
        .target("plain_task", None)
        .expect("a route on its queue");
    let registry = registry.stored();
    format!(
        "'{id}', gen_random_uuid(), NULL, now(), NULL, 0, NULL, NULL, NULL, {priority}, 1, {class}, \
         '{{}}', NULL, true, {task_name_id}, {options_id}, {route_id}, '{registry}', NULL, 0, 2, \
         {LOCK_NS_CALL}, false, 'perennial_route_', 'send', now() + interval '1 year'"
    )
}

/// The plan of one run of [`SEND_ONE_ITEM`] with the settings of a kept session, and with
/// the rows that each node gave. The send is rolled back.
async fn plan_of_a_send(client: &tokio_postgres::Client, values: &str) -> Value {
    let types: Vec<&str> = SEND_ONE_ITEM
        .parameter_types()
        .iter()
        .map(|parameter| parameter.sql_name())
        .collect();
    client
        .batch_execute(&format!(
            "{KEPT_SESSION_SETUP_SQL}; BEGIN; PREPARE send ({}) AS {}",
            types.join(", "),
            SEND_ONE_ITEM.sql()
        ))
        .await
        .expect("prepare the send");
    let row = client
        .query_one(
            &format!("EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE send ({values})"),
            &[],
        )
        .await
        .expect("send the item");
    client
        .batch_execute("ROLLBACK; DEALLOCATE send")
        .await
        .expect("undo the send");
    let explained: Value = row.get(0);
    explained[0]["Plan"].clone()
}

#[tokio::test]
async fn a_send_of_one_item_reads_no_row_of_its_task_and_has_a_counted_plan() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;

    let plan = plan_of_a_send(&client, &values(&fx)).await;

    let nodes = nodes_of(&plan);
    assert_eq!(
        plan["Actual Rows"].as_f64(),
        Some(1.0),
        "the send writes its run: {plan:#}"
    );
    let expected = [
        "perennial_attempt_queue",
        "perennial_cluster_settings",
        "perennial_feed_pending",
        "perennial_partition_ranges",
        "perennial_task_runs",
    ];
    assert_eq!(tables_of(&nodes), expected.map(str::to_owned).into());
    let kinds: Vec<&str> = nodes
        .iter()
        .filter_map(|node| node["Node Type"].as_str())
        .collect();
    assert_eq!(nodes.len(), SEND_ONE_ITEM_PLAN_NODES, "{kinds:?}");
}
