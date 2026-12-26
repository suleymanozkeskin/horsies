//! The drop of one leaf of a workflow run, as retention drops it: the whole table
//! goes, and every statement that names it fails.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::Client;
use uuid::Uuid;

/// The table of the run rows.
pub(crate) const RUNS: &str = "horsies_workflow_runs";

/// The leaf of [`RUNS`] that holds the row of `run`.
pub(crate) async fn leaf_of(client: &Client, run: Uuid) -> String {
    client
        .query_one(
            "SELECT c.relname::text FROM horsies.horsies_workflow_runs r \
             JOIN pg_class c ON c.oid = r.tableoid WHERE r.id = $1",
            &[&run],
        )
        .await
        .expect("the leaf of the run")
        .get(0)
}

/// Whether the schema has a table with the name `leaf`.
async fn is_there(client: &Client, leaf: &str) -> bool {
    client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = 'horsies' AND c.relname = $1::text)",
            &[&leaf],
        )
        .await
        .expect("look for the leaf")
        .get(0)
}

/// Drops the leaf of `table` that belongs to `run`: the one with the class and
/// the period of the leaf of its run row.
///
/// Panics when the leaf is not there before the drop, or is there after it.
pub(crate) async fn drop_leaf(client: &Client, run: Uuid, table: &str) {
    let run_leaf = leaf_of(client, run).await;
    let class_and_period = run_leaf
        .strip_prefix(RUNS)
        .expect("the leaf of the run has the name of its table first");
    let leaf = format!("{table}{class_and_period}");
    assert!(is_there(client, &leaf).await, "{leaf} is there");
    client
        .batch_execute(&format!("DROP TABLE horsies.{leaf} CASCADE"))
        .await
        .expect("drop the leaf");
    assert!(!is_there(client, &leaf).await, "{leaf} is gone");
}
