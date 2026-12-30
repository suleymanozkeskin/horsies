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

use crate::broker::claims::is_undefined_table;
use crate::broker::error::BrokerError;
use crate::workflow_engine::leaf_answer::READ_LEAVES_NOW;
use perennial_core_db::db::CorePool;

/// The table of the run rows.
pub(crate) const RUNS: &str = "perennial_workflow_runs";

/// The leaf of [`RUNS`] that holds the row of `run`.
pub(crate) async fn leaf_of(client: &Client, run: Uuid) -> String {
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

/// Whether the schema has a table with the name `leaf`.
async fn is_there(client: &Client, leaf: &str) -> bool {
    client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = 'perennial' AND c.relname = $1::text)",
            &[&leaf],
        )
        .await
        .expect("look for the leaf")
        .get(0)
}

/// Renames the table of the feed groups, which each event write names beside the events
/// leaf of its run. The database of `client` belongs to one test, so no other test misses
/// the table.
pub(crate) async fn take_the_feed_table_away(client: &Client) {
    client
        .batch_execute(
            "ALTER TABLE perennial.perennial_feed_pending RENAME TO perennial_feed_pending_gone",
        )
        .await
        .expect("rename the table of the feed groups");
}

/// Whether `error` is the refusal of the event of a step change
/// (`step_events_record_step_changes`) because a table that it names is missing.
pub(crate) fn is_of_a_step_change_with_no_table(error: &BrokerError) -> bool {
    matches!(
        error,
        BrokerError::Statement(failure)
            if is_undefined_table(failure)
                && failure.statement() == "step_events_record_step_changes"
    )
}

/// Checks that no wake-up on `pool` read whether the leaves of its run are there: the
/// statement that met the missing leaf gave the answer itself.
pub(crate) fn assert_no_read_of_the_leaves(pool: &CorePool) {
    let sent = pool.sent_by_name().so_far();
    let read = READ_LEAVES_NOW.name();
    assert!(!sent.contains_key(read), "{read} was sent: {sent:?}");
}

/// Adds a second end of the step `step_seq` of `run`, whose task succeeded, to the inbox
/// of the run: the first one is there and is not taken yet.
pub(crate) async fn repeat_the_end_of_a_step(client: &Client, run: Uuid, step_seq: i32) {
    let written = client
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_inbox ( \
                 workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
                 kind, outcome_kind, command, fact_kind, ending_task_policy \
             ) SELECT i.workflow_run_id, nextval('perennial.perennial_workflow_run_inbox_seq'), \
                 i.other_run_id, i.signal_seq, i.step_seq, \
                 i.kind, i.outcome_kind, i.command, i.fact_kind, i.ending_task_policy \
             FROM perennial.perennial_workflow_run_inbox i \
             WHERE i.workflow_run_id = $1 AND i.kind = 1 AND i.step_seq = $2",
            &[&run, &step_seq],
        )
        .await
        .expect("repeat the item of the end");
    assert_eq!(written, 1, "one end of step {step_seq} is in the inbox");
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
        .batch_execute(&format!("DROP TABLE perennial.{leaf} CASCADE"))
        .await
        .expect("drop the leaf");
    assert!(!is_there(client, &leaf).await, "{leaf} is gone");
}
