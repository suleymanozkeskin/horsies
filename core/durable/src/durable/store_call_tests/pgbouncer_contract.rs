//! The tests of `broker::pgbouncer_contract_tests` that use the layer durable.

use std::sync::Arc;

use super::super::step_session_tests::{step_on, BodyEnds, WEAKENS_LATER_STATEMENTS};
use super::super::tests::DurableFixture;
use perennial_core_db::db::{CheckoutClass, CorePool, LoopWork, TypedStatement};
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
    connect_worker, register_and_cover, send_probe, transaction_url_of_database, PgbouncerUrls,
};
use perennial_core_store::broker::pools::transaction_mode_core_pool_for_test_url;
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
use perennial_core_store::test_support::registry_reads::defaults_of;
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
/// `connection`, with what the registry of `direct` gives.
async fn send_probe_with_one_statement(
    connection: &ProcessConnection,
    direct: &TestPool,
    retention_class: i16,
) -> uuid::Uuid {
    let item = TaskSendItem::new(PROBE_TASK, retention_class, b"{}".to_vec());
    let batch = prepare_task_send_batch(
        &TaskSendBatch::new(vec![item]),
        &PrepareSendConfig::default(),
    )
    .expect("prepare the send");
    let read = defaults_of(direct, PROBE_TASK).await;
    let request = OneStatementRequest {
        items: &batch.items,
        made_with: &read,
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
        task_run_ids
            .push(send_probe_with_one_statement(&connection, &direct, retention_class).await);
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

/// The settings that a later statement of the engine relies on, and the server process.
static READ_RELIED_ON: TypedStatement = TypedStatement::new(
    "test_read_relied_on",
    "SELECT concat_ws(' ', current_user, current_setting('synchronous_commit'), \
                current_setting('client_min_messages'), \
                current_setting('default_transaction_isolation'), \
                current_setting('default_transaction_read_only'), \
                current_setting('statement_timeout'), current_setting('lock_timeout'), \
                current_setting('session_replication_role')) AS settings, \
            pg_backend_pid() AS pid",
    &[],
);

/// What one statement alone reads on a connection of `pool`: the settings, and the server process.
async fn relied_on(pool: &CorePool) -> (String, i32) {
    let deadline = pool.caller_work_deadline();
    let mut connection = pool
        .checkout(CheckoutClass::Batch)
        .await
        .expect("a connection");
    let rows = connection
        .query(&READ_RELIED_ON.bind().finish(), deadline)
        .await
        .expect("read the settings");
    let row = rows.first().expect("one row");
    (row.get("settings"), row.get("pid"))
}

/// The body of a database step sets `synchronous_commit`, `statement_timeout` and five more for
/// the session, through PgBouncer in transaction mode. The next statement on that server session
/// comes from another client of the pooler, as from another worker. It has the values of the
/// server, whether the body returned or raised.
#[tokio::test]
#[cfg_attr(
    not(feature = "pgbouncer-fixture-tests"),
    ignore = "needs the PgBouncer fixture of clients/python/tests/fixtures/pgbouncer and the feature pgbouncer-fixture-tests"
)]
async fn a_client_of_the_transaction_pool_meets_no_setting_of_a_step_body_of_another_client() {
    for ends in [BodyEnds::Returns, BodyEnds::Raises] {
        let fx = DurableFixture::new().await;
        // The client of the test database sets nothing, so it has the settings of the server.
        let of_the_server: String = fx
            .db
            .client()
            .query_one(READ_RELIED_ON.sql(), &[])
            .await
            .expect("read the settings of the server")
            .get("settings");
        let pooled = transaction_url_of_database(fx.db.name());
        let steps = Arc::new(transaction_mode_core_pool_for_test_url(&pooled, 1));
        let run = step_on(&fx, Arc::clone(&steps), &WEAKENS_LATER_STATEMENTS, ends).await;
        assert_eq!(run.sent.get("of_the_body"), Some(&7), "{ends:?}");

        let another_client = transaction_mode_core_pool_for_test_url(&pooled, 1);
        let (settings, pid) = relied_on(&another_client).await;
        assert_eq!(
            pid, run.after.pid,
            "{ends:?}: the server session of the step"
        );
        assert_eq!(settings, of_the_server, "{ends:?}");
    }
}
