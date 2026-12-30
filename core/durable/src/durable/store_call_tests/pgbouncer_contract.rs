//! The tests of `broker::pgbouncer_contract_tests` that use the layer durable.

use perennial_core_db::db::LoopWork;
use perennial_core_model::core::config::PostgresConfig;
use perennial_core_model::core::declarations::{
    RetentionClassDeclaration, RetentionFamily, RetentionKind,
};
use perennial_core_store::broker::connect::ProcessConnection;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    NoticeDrain, SendItemOutcome, SendMode, SEND_DOORBELL_PAYLOAD,
};
use perennial_core_store::broker::pgbouncer_contract_tests::{
    connect_worker, register_and_cover, send_probe, PgbouncerUrls,
};
use perennial_core_store::broker::round_trip_ceilings::{
    RING_DOORBELL_STATEMENT, SEND_ONE_ITEM_STATEMENT,
};
use perennial_core_store::broker::send_in_one_statement::{
    send_in_one_statement, OneStatementRequest, OneStatementSend, StatementForm,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send_batch, PrepareSendConfig, TaskSendBatch, TaskSendItem,
};
use perennial_core_store::test_support::owed_notices::send_every_owed_notice;
use perennial_core_store::test_support::route_doorbells::RouteDoorbells;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::sql::{TestPool, TestPoolOptions};
use std::time::Duration;

/// Sends of the transaction-pool test: enough statements to meet a
/// prepared-statement collision if the main pool used named statements.
const REPEATED_SENDS: usize = 30;

/// The task that the probe registration declares and the probes send.
const PROBE_TASK: &str = "pgbouncer_probe_task";

/// The loops of a worker parent, as the worker builder passes them.
const WORKER_LOOPS: LoopWork = LoopWork::WorkerParent {
    beat_interval: Duration::from_secs(5),
};

/// Python's pool settings of these tests, with the two connections of the
/// worker profile pool's reserve on top: four connections, no overflow.
fn sized(mut config: PostgresConfig) -> PostgresConfig {
    config.pool_size = 4;
    config.max_overflow = 0;
    config
}

fn forever_class() -> RetentionClassDeclaration {
    RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Forever,
    }
}

/// One send of [`PROBE_TASK`] with the statement for one item on the main pool of
/// `connection`.
async fn send_probe_with_one_statement(
    connection: &ProcessConnection,
    retention_class: i16,
) -> uuid::Uuid {
    let item = TaskSendItem::new(PROBE_TASK, retention_class, b"{}".to_vec());
    let batch = prepare_task_send_batch(
        &TaskSendBatch::new(vec![item]),
        &PrepareSendConfig::default(),
    )
    .expect("prepare the send");
    let request = OneStatementRequest {
        items: &batch.items,
        made_with: None,
        lineage: None,
        mode: SendMode::Fresh,
        form: StatementForm::ByCount,
    };
    let open = connection.core().pools().expect("the connect's pools");
    let drain = NoticeDrain::LeaveInOutbox;
    let answer = send_in_one_statement(open.main(), StatementLog::Off, drain, request)
        .await
        .expect("the statement answers through the main pool");
    let items = match answer {
        OneStatementSend::Sent(answer) => answer.items,
        OneStatementSend::NotWritten(why) => panic!("the statement writes a usual send: {why:?}"),
    };
    match items.as_slice() {
        [SendItemOutcome::Sent { task_run_id, .. }] => *task_run_id,
        other => panic!("one item is sent, got {other:?}"),
    }
}

async fn direct_pool(url: &str) -> TestPool {
    TestPoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .expect("connect the direct pool")
}

/// A send of one item through the transaction pool is one statement, and no second
/// statement goes to PgBouncer with it: the count of the pool by statement name holds the
/// statement of the send once for each send, and no follower. Each of the sends is
/// written and owes the notice of its route in the outbox; a listener on the direct URL
/// hears no doorbell before a drain, and the doorbell of the route after it.
#[tokio::test]
#[cfg_attr(
    not(feature = "pgbouncer-fixture-tests"),
    ignore = "needs the PgBouncer fixture of clients/python/tests/fixtures/pgbouncer and the feature pgbouncer-fixture-tests"
)]
async fn a_send_of_one_item_through_the_transaction_pool_owes_its_notice() {
    let urls = PgbouncerUrls::create().await;
    let connection = connect_worker(&sized(PostgresConfig::from_pgbouncer_urls(
        urls.transaction.clone(),
        urls.direct.clone(),
    )))
    .await
    .expect("the worker connects through the transaction pool");
    let retention_class = register_and_cover(&urls.direct, &connection).await;
    // A send by the transaction: the pool then knows the retention class of the probe.
    let _knows_the_class = send_probe(&connection, retention_class).await;
    let direct = direct_pool(&urls.direct).await;
    let owed_doorbells = || async {
        let owed: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE payload = $1",
        )
        .bind(SEND_DOORBELL_PAYLOAD)
        .fetch_one(&direct)
        .await
        .expect("count the owed doorbells");
        owed
    };
    let owed_before = owed_doorbells().await;
    let mut doorbells = RouteDoorbells::listen(&urls.direct).await;
    let open = connection.core().pools().expect("the connect's pools");
    let sent_before = open.main().sent_by_name().so_far();

    let mut task_run_ids = Vec::with_capacity(REPEATED_SENDS);
    for _ in 0..REPEATED_SENDS {
        task_run_ids.push(send_probe_with_one_statement(&connection, retention_class).await);
    }

    let sent = open.main().sent_by_name().since(&sent_before);
    drop(open);
    assert_eq!(
        sent.get(SEND_ONE_ITEM_STATEMENT).copied(),
        Some(REPEATED_SENDS as u64),
        "each send is its one statement: {sent:?}"
    );
    assert_eq!(
        sent.get(RING_DOORBELL_STATEMENT),
        None,
        "no follower goes through the transaction pool: {sent:?}"
    );
    assert_eq!(doorbells.rung_with(SEND_DOORBELL_PAYLOAD).await, 0);
    assert_eq!(
        owed_doorbells().await - owed_before,
        REPEATED_SENDS as i64,
        "each send owes one row"
    );
    send_every_owed_notice(&direct).await;
    // One drain takes every owed row. The rows of one route are equal notices, and the
    // server gives one notice for the equal notices of one transaction.
    assert_eq!(doorbells.rung_with(SEND_DOORBELL_PAYLOAD).await, 1);
    let stored: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_task_runs WHERE id = ANY($1::uuid[])",
    )
    .bind(&task_run_ids)
    .fetch_one(&direct)
    .await
    .expect("count the sent rows");
    assert_eq!(stored, REPEATED_SENDS as i64);
    direct.close().await;
    let _closed = connection.close().await;
    urls.drop().await;
}
