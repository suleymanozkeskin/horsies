//! Helpers of the tests of `broker::round_trip_ceilings`.

use crate::durable_test_support::graph_harness::{GraphTestHarness, HarnessConfig};
use perennial_core_db::db::CorePool;
use perennial_core_store::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
use perennial_core_store::broker::owed_notices::PumpPool;
use perennial_core_store::broker::pools::transaction_mode_core_pool_for_test_url;
use perennial_core_store::broker::round_trip_ceilings::RoundTrips;
use perennial_core_store::broker::send_in_one_statement::{
    send_in_one_statement, OneStatementRequest, OneStatementSend, StatementForm,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, prepare_task_send_batch, PrepareSendConfig, TaskSendBatch, TaskSendItem,
};
use perennial_core_store::test_support::round_trip_ceilings::{counted, counted_named, LOG};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_in_one_statement, ClassCompare, OneStatementStart, StartLineage, StartWorkflowItemOutcome,
};
use std::future::Future;
use uuid::Uuid;

/// The rows of `table`, and the entries of its indexes: each index holds one entry for each
/// row that its condition takes. A BRIN index holds none: it has one summary for a range of
/// pages, and a write adds no entry for its row.
pub async fn rows_and_entries(client: &tokio_postgres::Client, table: &'static str) -> (i64, i64) {
    let conditions: Vec<String> = client
        .query(
            "SELECT coalesce(pg_get_expr(i.indpred, i.indrelid), 'true') FROM pg_index i \
             JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_am a ON a.oid = c.relam \
             WHERE i.indrelid = ('perennial.' || $1)::regclass AND a.amname <> 'brin'",
            &[&table],
        )
        .await
        .expect("the indexes of a table")
        .iter()
        .map(|row| row.get(0))
        .collect();
    let mut counts = vec!["count(*)".to_owned()];
    let of_index = |condition: &String| format!("count(*) FILTER (WHERE {condition})");
    counts.extend(conditions.iter().map(of_index));
    let sql = format!(
        "SELECT ARRAY[{}]::int8[] FROM perennial.{table}",
        counts.join(", ")
    );
    let counted: Vec<i64> = client
        .query_one(&sql, &[])
        .await
        .expect("count a table")
        .get(0);
    let (rows, entries) = counted.split_first().expect("the count of the rows");
    (*rows, entries.iter().sum())
}

/// One send of the item `item`, a run of `plain_task` of `fx`, with the statement for one item on
/// `pool`, with `drain`.
pub async fn send_one_with_the_statement(
    pool: &CorePool,
    drain: NoticeDrain<'_>,
    (fx, item): (&TaskSendFixture, &TaskSendItem),
) -> (RoundTrips, Vec<String>) {
    let config = PrepareSendConfig::default();
    let batch =
        prepare_task_send_batch(&TaskSendBatch::new(vec![item.clone()]), &config).expect("a send");
    let request = OneStatementRequest {
        items: &batch.items,
        made_with: &fx.plain_task,
        lineage: None,
        mode: SendMode::Fresh,
        form: StatementForm::ByCount,
    };
    let sent = send_in_one_statement(pool, LOG, drain, request);
    let (round_trips, statements, answer) = counted_named(pool, sent).await;
    assert!(
        matches!(answer, Ok(OneStatementSend::Sent(_))),
        "{answer:?}"
    );
    (round_trips, statements)
}

/// A pool for a transaction pooler on the database of `fx` that made one send by the
/// transaction, so it knows the retention class of `item`.
pub async fn pool_for_a_transaction_pooler(fx: &TaskSendFixture, item: &TaskSendItem) -> CorePool {
    let pool = transaction_mode_core_pool_for_test_url(fx.pool.url(), 2);
    let prepared = prepare_task_send(item, &PrepareSendConfig::default()).expect("prepare send");
    let drain = NoticeDrain::LeaveInOutbox;
    let _knows_the_class = send_task(&pool, LOG, drain, &prepared, SendMode::Fresh)
        .await
        .expect("send");
    pool
}

pub async fn graph_harness() -> GraphTestHarness {
    let mut h = GraphTestHarness::new(HarnessConfig::default()).await;
    h.register_builder("wf.main", 1, |_| {
        Ok(
            perennial_core_store::workflow_engine::graph_runtime::GraphBlueprint {
                nodes:
                    vec![perennial_core_store::workflow_engine::graph_runtime::GraphNodeSpec::task(
                1,
                "only",
                perennial_core_store::workflow_engine::graph_runtime::GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
                end: perennial_core_store::workflow_engine::graph_runtime::GraphEndRule::all_of(
                    Some(1),
                    vec![
                        perennial_core_store::workflow_engine::graph_runtime::GraphEdge::succeeded(
                            1,
                        ),
                    ],
                ),
            },
        )
    });
    h
}

/// As [`start_item_in_one_statement`], on `pool` with the drain `drain`.
pub async fn start_with_the_statement(
    h: &GraphTestHarness,
    pool: &CorePool,
    drain: NoticeDrain<'_>,
) -> Uuid {
    let item = WorkflowStartItem::new("wf.main", Some(1), h.workflow_class_id, b"{}".to_vec());
    let prepared =
        prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("prepare");
    let started = start_in_one_statement(
        pool,
        LOG,
        drain,
        &prepared,
        StartLineage::Caller,
        ClassCompare::NotCompared,
    )
    .await
    .expect("the statement answers");
    match started {
        OneStatementStart::Started(answer) => match answer.item {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other @ StartWorkflowItemOutcome::Replayed { .. } => {
                panic!("expected Started: {other:?}")
            }
        },
        OneStatementStart::NotWritten(why) => panic!("the statement starts the run: {why:?}"),
    }
}
