//! The send of many tasks in one statement does work in proportion to its items: its
//! joins never compare the items with each other. A join of the items with the targets of
//! the call (the pairs of a task and a queue) may compare each item with each target.

use serde_json::Value;

use super::SEND_ITEMS;
use crate::history::identity::uuid7::mint_task_id;
use crate::test_support::queue_plans::PLANNERS;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_db::db::send_defaults_cache::RegisteredTarget;
use perennial_core_db::db::KEPT_SESSION_SETUP_SQL;
use perennial_core_model::core::defaults::LOCK_NS_CALL;

/// Enough items that a comparison of every pair is far above the ceiling.
const ITEMS: usize = 250;

/// The joins of the statement that have the items on one side and the targets on the
/// other: the one that gives each item the rows of the registry.
const JOINS_WITH_THE_TARGETS: usize = 1;

/// The rows that the joins at `node` and below it refused, in all their loops.
fn rows_refused_by_joins(node: &Value) -> f64 {
    let number = |name: &str| node.get(name).and_then(Value::as_f64).unwrap_or(0.0);
    let children = node.get("Plans").and_then(Value::as_array);
    number("Rows Removed by Join Filter") * number("Actual Loops")
        + children
            .into_iter()
            .flatten()
            .map(rows_refused_by_joins)
            .sum::<f64>()
}

/// The values of a batch of [`ITEMS`] items of `plain_task`, which go to the queues
/// `queues` in turn; `None` is the queue of the task. The batch is one call and owes its
/// notices.
fn send_values(fx: &TaskSendFixture, queues: &[Option<&str>]) -> String {
    let class = fx.period_14d_class;
    let of_queues: Vec<RegisteredTarget> = queues
        .iter()
        .map(|queue| {
            fx.plain_task
                .target("plain_task", *queue)
                .expect("a route on the queue")
        })
        .collect();
    let ids = |id_of: fn(&RegisteredTarget) -> i32| {
        let ids: Vec<String> = of_queues
            .iter()
            .map(|target| id_of(target).to_string())
            .collect();
        format!("ARRAY[{}]::integer[]", ids.join(","))
    };
    let registry = fx.plain_task.registry.stored();
    let new_ids = || {
        let ids: Vec<String> = (0..ITEMS)
            .map(|_| format!("'{}'", mint_task_id().expect("a task run id")))
            .collect();
        format!("ARRAY[{}]::uuid[]", ids.join(","))
    };
    let each = |value: &str| format!("array_fill({value}, ARRAY[{ITEMS}])");
    let target_of_item: Vec<String> = (0..ITEMS)
        .map(|item| (item % queues.len() + 1).to_string())
        .collect();
    [
        new_ids(),
        format!("ARRAY[{}]::bigint[]", target_of_item.join(",")),
        new_ids(),
        each("NULL::uuid"),
        each("NULL::uuid"),
        each("now()"),
        each("NULL::timestamptz"),
        each("0::bigint"),
        each("NULL::timestamptz"),
        each("NULL::bigint"),
        each("NULL::smallint"),
        each("50::smallint"),
        each("1::smallint"),
        each(&format!("{class}::smallint")),
        each("'{}'::bytea"),
        each("NULL::text"),
        each("NULL::bytea"),
        each("NULL::bigint"),
        each("true"),
        ids(|target| target.task_name_id),
        ids(|target| target.options_id),
        ids(|target| target.route_id),
        format!("array_fill('{registry}'::uuid, ARRAY[{}])", queues.len()),
        "2".to_owned(),
        "NULL".to_owned(),
        "NULL".to_owned(),
        "0".to_owned(),
        "'perennial_route_'".to_owned(),
        "'send'".to_owned(),
        LOCK_NS_CALL.to_string(),
        "false".to_owned(),
        "true".to_owned(),
        "now() + interval '1 year'".to_owned(),
    ]
    .join(", ")
}

/// The plan of one send with `values` under the settings `planner`, with its real rows. The
/// send is rolled back.
async fn plan_of_a_send(client: &tokio_postgres::Client, planner: &str, values: &str) -> Value {
    client
        .batch_execute(&format!(
            "BEGIN; {planner}; \
             PREPARE send (uuid[], bigint[], uuid[], uuid[], uuid[], timestamptz[], \
                 timestamptz[], bigint[], timestamptz[], bigint[], smallint[], smallint[], \
                 smallint[], smallint[], bytea[], text[], bytea[], bigint[], boolean[], \
                 integer[], integer[], integer[], uuid[], bigint, timestamptz, \
                 timestamptz, bigint, text, text, int, boolean, boolean, timestamptz) AS {}",
            SEND_ITEMS.sql()
        ))
        .await
        .expect("prepare the send");
    let row = client
        .query_one(
            &format!("EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE send ({values})"),
            &[],
        )
        .await
        .expect("send the items");
    client
        .batch_execute("ROLLBACK; DEALLOCATE send")
        .await
        .expect("undo the send");
    let explained: Value = row.get(0);
    explained[0]["Plan"].clone()
}

#[tokio::test]
async fn a_send_of_many_items_compares_an_item_with_the_targets_at_most() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(KEPT_SESSION_SETUP_SQL)
        .await
        .expect("the session settings of the core");
    let all_queues = [None, Some("default"), Some("secondary"), Some("capped")];
    for queues in [&all_queues[..1], &all_queues[..]] {
        for planner in PLANNERS {
            let values = send_values(&fx, queues);
            let plan = plan_of_a_send(&client, planner, &values).await;
            assert_eq!(
                plan.get("Actual Rows").and_then(Value::as_f64),
                Some(ITEMS as f64),
                "every item is sent: {plan:#}"
            );
            let refused = rows_refused_by_joins(&plan);
            let ceiling = ITEMS * queues.len() * JOINS_WITH_THE_TARGETS;
            assert!(
                refused <= ceiling as f64,
                "{refused} rows refused by joins for {ITEMS} items and {} targets, at most \
                 {ceiling}, planner {planner:?}: {plan:#}",
                queues.len()
            );
        }
    }
}
