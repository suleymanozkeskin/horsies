//! Statement-counting tests: one per path of the signed table. Each warms
//! the pool first (a first use of a connection prepares its statements), then
//! counts the statements that one call sends.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::{
    RoundTrips, Written, BEGIN_PLAIN, BEGIN_STEP, CLAIM_ONE_CAPPED_POOL, CLAIM_UNCAPPED,
    END_BATCH_ONE_ITEM, INPUT_READ_PLAIN, INPUT_READ_STEP, NOTICE_OWED_BY_ONE_SEND,
    NOTICE_RUNG_WITH_ONE_SEND, ONE_SEND_WRITES, PUBLISHED_WORKFLOW_VALUE_READ, SEND_AFTER_A_DEPLOY,
    SEND_BY_TRANSACTION_KEYED, SEND_BY_TRANSACTION_UNKEYED, SEND_OF_A_WARM_CLIENT,
    SEND_OF_ONE_ITEM_STATEMENTS, SEND_ONE_KEYED, SEND_ONE_UNKEYED, SEND_WHOSE_KEY_EXISTS,
    START_AFTER_A_DEPLOY, START_OF_A_WARM_CLIENT, START_OF_ONE_RUN_STATEMENTS, TYPED_WAIT_ENDED,
    TYPED_WAIT_LIVE, TYPED_WORKFLOW_WAIT_ENDED, TYPED_WORKFLOW_WAIT_LIVE, WAKE_UP_BEGIN,
    WAKE_UP_CLAIM, WORKFLOW_START_BY_TRANSACTION, WORKFLOW_START_ONE_RUN,
};
use crate::broker::claims::{
    begin_attempt_batch, claim_attempts, claim_wake_ups, read_task_run_inputs, BeginAttemptItem,
    BeginAttemptOutcome, ClaimAttemptsRequest, ClaimRouteInput, ClaimWakeUpsRequest,
    ClaimedAttempt, SkippedTaskNameIds, TaskRunInputKey,
};
use crate::broker::connect::{connect_process, ConnectingProcess};
use crate::broker::connected::Connected;
use crate::broker::connected::ConnectedScope;
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::owed_notices::PumpPool;
use crate::broker::pools::transaction_mode_core_pool_for_test_url;
use crate::broker::published_values::{
    read_workflow_published_value, PublishedValueData, ReadWorkflowPublishedValueOutcome,
};
use crate::broker::send_in_one_statement::{
    send_in_one_statement, OneStatementRequest, OneStatementSend, StatementForm,
};
use crate::broker::terminalization::{
    end_task_run_batch, EndBatchOptions, EndTaskRunItem, EndTaskRunKind,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::durable::wake_up::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};
use crate::history::enqueue::{
    prepare_task_send, prepare_task_send_batch, PrepareSendConfig, TaskSendBatch, TaskSendItem,
};
use crate::operations::commands::run_commands::{PauseWorkflowRun, WorkflowCommandFacts};
use crate::operations::commands::types::{CommandId, OperatorReason};
use crate::operations::reads::{ExpectedDefinition, ReadRunEndHooks, WaitTaskRun, WaitWorkflowRun};
use crate::operations::wire::families::sends::test_support as wire;
use crate::operations::wire::WireReply;
use crate::operations::{dispatch, CoreOperation};
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::workflow_engine::expected_run::ExpectedForm;
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use crate::workflow_engine::start_statement::{
    start_in_one_statement, ClassCompare, OneStatementStart, StartLineage,
};
use crate::workflow_engine::start_statement::{
    start_workflow, StartMode, StartWorkflowItemOutcome,
};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{AttemptEndedBy, SeatEndCode};
use perennial_core_model::core::call_site::CallMode;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::declarations::RetentionKind;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::core::value_codec::{CodecRoot, NoValueCodec};
use perennial_core_model::refusal::{RegisteredName, TaskRunId, WorkflowRunId};

/// The statement log of the counted calls: it names the statements in the
/// report of each count.
const LOG: StatementLog = StatementLog::Info;

/// The wait that reads once. A longer wait whose limit passes during its first
/// read reads once more: its last read begins at the limit.
const FIRST_READ_ONLY: Duration = Duration::ZERO;

/// Runs `work` and gives the statements that the connections of `pool` sent
/// meanwhile, with its answer.
async fn counted<T, F: Future<Output = T>>(pool: &CorePool, work: F) -> (RoundTrips, T) {
    let (count, _names, answer) = counted_named(pool, work).await;
    (count, answer)
}

/// As [`counted`], with the names of the statements that the log of the
/// work shows (a transaction command has no name there).
async fn counted_named<T, F: Future<Output = T>>(
    pool: &CorePool,
    work: F,
) -> (RoundTrips, Vec<String>, T) {
    let capture = crate::test_support::LogCapture::new();
    let _installed = capture.set_default();
    let before = pool.statements_sent();
    let answer = work.await;
    let count = pool.statements_sent() - before;
    let names: Vec<String> = capture
        .events()
        .iter()
        .filter(|event| event.target == "perennial.sql")
        .filter_map(|event| event.field("statement").map(str::to_owned))
        .collect();
    eprintln!("STATEMENTS {names:?}");
    (count, names, answer)
}

/// Pins `count` under `ceiling` and prints the pair for the report.
fn within(path: &str, count: RoundTrips, ceiling: RoundTrips) {
    eprintln!("ROUND_TRIPS {path} = {count} (ceiling {ceiling})");
    assert!(
        count <= ceiling,
        "{path} took {count} round trips; its signed ceiling is {ceiling}"
    );
}

async fn send_item(fx: &TaskSendFixture, item: &TaskSendItem) -> Uuid {
    let prepared = prepare_task_send(item, &PrepareSendConfig::default()).expect("prepare send");
    let answer = send_task(
        &fx.core,
        LOG,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send");
    match answer.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

async fn route_of(fx: &TaskSendFixture, queue: &str, priority: i16) -> ClaimRouteInput {
    let client = crate::test_support::connect(fx.pool.url()).await;
    let queue_id = fx.ids.queues[queue];
    let route_id: i32 = client
        .query_one(
            "SELECT route_id FROM perennial.perennial_claim_routes \
             WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
            &[&queue_id],
        )
        .await
        .expect("the route of the queue")
        .get(0);
    ClaimRouteInput {
        route_id,
        queue_id,
        queue_priority: priority,
        execution_mode: ExecutionMode::Isolated,
    }
}

fn claim_one(worker_id: i32, route: ClaimRouteInput) -> ClaimAttemptsRequest {
    ClaimAttemptsRequest {
        worker_id,
        routes: vec![route],
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    }
}

async fn claim_one_of(fx: &TaskSendFixture, route: ClaimRouteInput) -> ClaimedAttempt {
    let claimed = claim_attempts(&fx.core, LOG, &claim_one(fx.ids.worker_id, route))
        .await
        .expect("claim");
    claimed.claimed.into_iter().next().expect("one row due")
}

#[tokio::test]
async fn a_send_of_one_unkeyed_item_by_the_transaction_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _warm = send_item(&fx, &item).await;
    let (count, _) = counted(&fx.core, send_item(&fx, &item)).await;
    within(
        "send by transaction, one unkeyed item",
        count,
        SEND_BY_TRANSACTION_UNKEYED,
    );
}

#[tokio::test]
async fn a_send_of_one_keyed_item_by_the_transaction_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let keyed = |key: &str| {
        let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
        item.once = Some(SendOnce::new(key, 3600).expect("a key"));
        item
    };
    let _warm = send_item(&fx, &keyed("warm")).await;
    let (count, _) = counted(&fx.core, send_item(&fx, &keyed("measured"))).await;
    within(
        "send by transaction, one keyed item",
        count,
        SEND_BY_TRANSACTION_KEYED,
    );
}

/// The statements that the one-statement send of `items` takes on a warm pool.
async fn counted_short_send(fx: &TaskSendFixture, items: Vec<TaskSendItem>) -> RoundTrips {
    let config = PrepareSendConfig::default();
    let batch = prepare_task_send_batch(&TaskSendBatch::new(items), &config).expect("a send");
    let request = OneStatementRequest {
        items: &batch.items,
        made_with: None,
        lineage: None,
        mode: SendMode::Fresh,
        form: StatementForm::ByCount,
    };
    let sent = send_in_one_statement(&fx.core, LOG, NoticeDrain::LeaveInOutbox, request);
    let (count, answer) = counted(&fx.core, sent).await;
    match answer.expect("the statement answers") {
        OneStatementSend::Sent(answer) => assert_eq!(answer.items.len(), batch.items.len()),
        OneStatementSend::NotWritten(why) => panic!("the statement writes a usual send: {why:?}"),
    }
    count
}

#[tokio::test]
async fn a_send_of_one_item_or_of_a_thousand_takes_one_round_trip() {
    let fx = TaskSendFixture::new().await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _knows_the_class = send_item(&fx, &item).await;
    // The first send of one item on a connection reads the answer of its statement before it
    // prepares the statement of the doorbell. Each later one goes in one round trip.
    let first = counted_short_send(&fx, vec![item.clone()]).await;
    assert_eq!(first, 2, "the first send of one item on its connection");
    for size in [1, 1_000] {
        let count = counted_short_send(&fx, vec![item.clone(); size]).await;
        within("send, unkeyed", count, SEND_ONE_UNKEYED);
    }
    let mut keyed = item;
    keyed.once = Some(SendOnce::new("measured", 3600).expect("a key"));
    let count = counted_short_send(&fx, vec![keyed]).await;
    within("send, one keyed item", count, SEND_ONE_KEYED);
}

/// The rows of `table`, and the entries of its indexes: each index holds one entry for each
/// row that its condition takes.
async fn rows_and_entries(client: &tokio_postgres::Client, table: &'static str) -> (i64, i64) {
    let conditions: Vec<String> = client
        .query(
            "SELECT coalesce(pg_get_expr(i.indpred, i.indrelid), 'true') FROM pg_index i \
             WHERE i.indrelid = ('perennial.' || $1)::regclass",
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

/// The writes of one send with the notice `notice`: [`ONE_SEND_WRITES`], then the notice.
fn writes_with(notice: Written) -> Vec<Written> {
    ONE_SEND_WRITES.into_iter().chain([notice]).collect()
}

/// What `send` writes to the tables of [`ONE_SEND_WRITES`] and to the outbox of the
/// notices, in the order of [`writes_with`].
async fn written_by(fx: &TaskSendFixture, send: impl Future<Output = ()>) -> Vec<Written> {
    let client = crate::test_support::connect(fx.pool.url()).await;
    let tables: Vec<&'static str> = writes_with(NOTICE_OWED_BY_ONE_SEND)
        .into_iter()
        .map(|written| written.table)
        .collect();
    let mut before = Vec::new();
    for table in tables.iter().copied() {
        before.push(rows_and_entries(&client, table).await);
    }
    send.await;
    let mut written = Vec::new();
    for (table, (rows, entries)) in tables.into_iter().zip(before) {
        let (rows_now, entries_now) = rows_and_entries(&client, table).await;
        written.push(Written {
            table,
            rows: rows_now - rows,
            index_entries: entries_now - entries,
        });
    }
    written
}

/// The statement for one item owes no notice row; the transaction owes one.
#[tokio::test]
async fn a_send_writes_exactly_the_rows_and_index_entries_that_its_promises_need() {
    let fx = TaskSendFixture::new().await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _knows_the_class = send_item(&fx, &item).await;
    let one = written_by(&fx, async {
        let _count = counted_short_send(&fx, vec![item.clone()]).await;
    })
    .await;
    assert_eq!(one, writes_with(NOTICE_RUNG_WITH_ONE_SEND));
    let by_transaction = written_by(&fx, async {
        let _sent = send_item(&fx, &item).await;
    })
    .await;
    assert_eq!(
        by_transaction,
        writes_with(NOTICE_OWED_BY_ONE_SEND),
        "the transaction"
    );
}

/// One send of one item on a warm pool: its two statements by name, in one round trip. No
/// transaction command is in the count, so each of the two is a transaction of its own.
#[tokio::test]
async fn a_send_of_one_item_is_its_two_statements_in_one_round_trip() {
    let fx = TaskSendFixture::new().await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _knows_the_class = send_item(&fx, &item).await;
    let _warm = counted_short_send(&fx, vec![item.clone()]).await;
    let config = PrepareSendConfig::default();
    let batch = prepare_task_send_batch(&TaskSendBatch::new(vec![item]), &config).expect("a send");
    let request = OneStatementRequest {
        items: &batch.items,
        made_with: None,
        lineage: None,
        mode: SendMode::Fresh,
        form: StatementForm::ByCount,
    };

    let sent = send_in_one_statement(&fx.core, LOG, NoticeDrain::LeaveInOutbox, request);
    let (round_trips, statements, answer) = counted_named(&fx.core, sent).await;

    assert!(
        matches!(answer, Ok(OneStatementSend::Sent(_))),
        "{answer:?}"
    );
    assert_eq!(statements, SEND_OF_ONE_ITEM_STATEMENTS);
    assert_eq!(round_trips, SEND_ONE_UNKEYED);
}

/// One send of the item `item` with the statement for one item on `pool`, with `drain`.
async fn send_one_with_the_statement(
    pool: &CorePool,
    drain: NoticeDrain<'_>,
    item: &TaskSendItem,
) -> (RoundTrips, Vec<String>) {
    let config = PrepareSendConfig::default();
    let batch =
        prepare_task_send_batch(&TaskSendBatch::new(vec![item.clone()]), &config).expect("a send");
    let request = OneStatementRequest {
        items: &batch.items,
        made_with: None,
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
async fn pool_for_a_transaction_pooler(fx: &TaskSendFixture, item: &TaskSendItem) -> CorePool {
    let pool = transaction_mode_core_pool_for_test_url(fx.pool.url(), 2);
    let prepared = prepare_task_send(item, &PrepareSendConfig::default()).expect("prepare send");
    let drain = NoticeDrain::LeaveInOutbox;
    let _knows_the_class = send_task(&pool, LOG, drain, &prepared, SendMode::Fresh)
        .await
        .expect("send");
    pool
}

/// Through a transaction pooler a send of one item is its first statement alone, in one
/// round trip: no second statement is written, and the commit owes the notice.
#[tokio::test]
async fn a_send_of_one_item_for_a_transaction_pooler_is_one_statement_that_owes_its_notice() {
    let fx = TaskSendFixture::new().await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let pool = pool_for_a_transaction_pooler(&fx, &item).await;
    let _warm = send_one_with_the_statement(&pool, NoticeDrain::LeaveInOutbox, &item).await;

    let written = written_by(&fx, async {
        let (round_trips, statements) =
            send_one_with_the_statement(&pool, NoticeDrain::LeaveInOutbox, &item).await;
        assert_eq!(statements, [SEND_OF_ONE_ITEM_STATEMENTS[0]]);
        assert_eq!(round_trips, SEND_ONE_UNKEYED);
    })
    .await;

    assert_eq!(written, writes_with(NOTICE_OWED_BY_ONE_SEND));
    pool.close();
}

/// A send of one item starts a drain of the owed notices exactly when its commit owes
/// one: through a transaction pooler it pokes the pump of its process, and on a pool that
/// keeps its sessions it does not.
#[tokio::test]
async fn a_send_of_one_item_starts_a_drain_only_when_its_commit_owes() {
    let fx = TaskSendFixture::new().await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let client = wire::client_on(fx.pool.url());
    // The first send of a client goes by the transaction, and its pool then knows the class.
    for _warm in 0..2 {
        let args = json!({
            "task": wire::task("plain_task"),
            "item": { "input": wire::whole(b"1"), "due": { "kind": "now" } },
        });
        let opened = wire::call(&client, "send_task", args, b"1").await;
        assert!(matches!(opened, WireReply::Answered { .. }));
    }
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    let pooled = pool_for_a_transaction_pooler(&fx, &item).await;
    crate::test_support::owed_notices::send_every_owed_notice(&fx.pool).await;
    crate::test_support::owed_notices::pump_until_idle(pools.pump()).await;

    let before = pools.pump().counts();
    let _rung = send_one_with_the_statement(pools.main(), NoticeDrain::Pump(&pools), &item).await;
    let after_the_pair = pools.pump().counts();
    assert_eq!(
        (after_the_pair.pokes, after_the_pair.runs),
        (before.pokes, before.runs),
        "a send that rings its doorbell starts no drain"
    );

    let _owed = send_one_with_the_statement(&pooled, NoticeDrain::Pump(&pools), &item).await;
    assert_eq!(pools.pump().counts().pokes, before.pokes + 1);
    crate::test_support::owed_notices::pump_until_idle(pools.pump()).await;
    let after_the_drain = pools.pump().counts();
    assert!(
        after_the_drain.drains > before.drains,
        "{after_the_drain:?}"
    );
    let reader = crate::test_support::connect(fx.pool.url()).await;
    assert_eq!(
        rows_and_entries(&reader, "perennial_notice_outbox").await.0,
        0
    );
    pooled.close();
}

/// The sends of a client, with the read of the defaults: each send is one round trip, and
/// no drain of owed notices follows it. A send that silently took the transaction would
/// show as 11 more round trips and one drain.
#[tokio::test]
async fn a_warm_client_sends_with_one_round_trip_and_no_drain() {
    const SENDS: RoundTrips = 20;
    let fx = TaskSendFixture::new().await;
    let client = wire::client_on(fx.pool.url());
    let send = || async {
        let args = json!({
            "task": wire::task("plain_task"),
            "item": { "input": wire::whole(b"1"), "due": { "kind": "now" } },
        });
        match wire::call(&client, "send_task", args, b"1").await {
            WireReply::Answered { .. } => {}
            WireReply::Refused { meta } => {
                panic!("the send answers: {}", String::from_utf8_lossy(&meta))
            }
        }
    };
    // The first send goes by the transaction, and its commit starts a drain on the main pool.
    send().await;
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    crate::test_support::owed_notices::pump_until_idle(pools.pump()).await;
    // The first send by the statement prepares the statement of the doorbell on its
    // connection. The pool gives the connection that came back last, so each later send has
    // that connection.
    for _warm in 0..2 {
        send().await;
    }
    let pump_before = pools.pump().counts();
    let (count, ()) = counted(pools.main(), async {
        for _send in 0..SENDS {
            send().await;
        }
    })
    .await;
    let pump_after = pools.pump().counts();
    eprintln!("ROUND_TRIPS sends of a warm client = {count} for {SENDS} sends");
    assert_eq!(count, SENDS, "one round trip for each send");
    assert_eq!(
        (pump_after.runs, pump_after.drains),
        (pump_before.runs, pump_before.drains),
        "no drain follows a send of one item"
    );
}

/// One send of `plain_task` by `client` that names no priority and no retention.
async fn send_with_left_out_options(client: &crate::client::ClientCore) {
    let args = json!({
        "task": wire::task("plain_task"),
        "item": { "input": wire::whole(b"1"), "due": { "kind": "now" } },
    });
    match wire::call(client, "send_task", args, b"1").await {
        WireReply::Answered { .. } => {}
        WireReply::Refused { meta } => {
            panic!("the send answers: {}", String::from_utf8_lossy(&meta))
        }
    }
}

/// The statement that drains the owed notices of a pool, by its name. The drain of a
/// send runs in a task of its own beside the sends: one counted send can show its own
/// drain and the one of the send before it. So the statements of a send leave it out.
const NOTICE_DRAIN_STATEMENT: &str = "send_owed_notices";

/// Runs `work`, the send `path`, and gives the statements that `pool` sent meanwhile,
/// each with its count, without the drains of owed notices ([`NOTICE_DRAIN_STATEMENT`]),
/// and the answer of `work`. Prints the statements for the report.
async fn statements_of_a_send<T, F: Future<Output = T>>(
    path: &str,
    pool: &CorePool,
    work: F,
) -> (BTreeMap<&'static str, RoundTrips>, T) {
    let before = pool.sent_by_name().so_far();
    let answer = work.await;
    let mut sent = pool.sent_by_name().since(&before);
    let _drains: Option<RoundTrips> = sent.remove(NOTICE_DRAIN_STATEMENT);
    eprintln!("STATEMENTS_BY_NAME {path} = {sent:?}");
    (sent, answer)
}

/// A deploy changes an option that the pool of a client remembers. The first send after
/// it asks the statement, which writes nothing. A read of the registry shows the other
/// option, so the call builds the send again with a read of the registry, and the
/// statement writes that send. No statement of a transaction goes. The next send takes
/// one statement: the pool remembers the options of the registry again.
#[tokio::test]
async fn the_first_send_of_a_client_after_a_deploy_builds_again_and_the_next_takes_one_statement() {
    let fx = TaskSendFixture::new().await;
    let client = wire::client_on(fx.pool.url());
    for _warm in 0..2 {
        send_with_left_out_options(&client).await;
    }
    let deployed = crate::test_support::sql::query(
        "UPDATE perennial.perennial_queues SET priority = priority + 1",
    )
    .execute(&fx.pool)
    .await
    .expect("the deploy of the priority");
    assert!(deployed.rows_affected() >= 1, "the deploy changed a queue");
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    let send = || send_with_left_out_options(&client);

    let (after_the_deploy, ()) =
        statements_of_a_send("first send after a deploy", pools.main(), send()).await;
    let (next, ()) = statements_of_a_send("next send", pools.main(), send()).await;

    assert_eq!(after_the_deploy, BTreeMap::from(SEND_AFTER_A_DEPLOY));
    assert_eq!(next, BTreeMap::from(SEND_OF_A_WARM_CLIENT));
}

/// A deploy that gives the plain task other stored options with the same attempts: a copy
/// of its options row with another id. The priority of its queue and its retention class
/// stay.
const OTHER_STORED_OPTIONS_OF_THE_PLAIN_TASK: &str = "\
    WITH copy AS ( \
        INSERT INTO perennial.perennial_task_options (options_id, options_digest, options) \
        SELECT (SELECT max(options_id) + 1 FROM perennial.perennial_task_options), \
               gen_random_uuid(), o.options \
        FROM perennial.perennial_task_options o \
        JOIN perennial.perennial_task_names t ON t.options_id = o.options_id \
        WHERE t.name = 'plain_task' \
        RETURNING options_id \
    ) \
    UPDATE perennial.perennial_task_names t SET options_id = copy.options_id \
    FROM copy WHERE t.name = 'plain_task'";

/// The first send of a client after a deploy gave the task other stored options, with the
/// same attempts, priority and class. The statement compares the id of the stored options
/// and writes nothing. The read shows another id, so the call builds its send again and
/// one statement writes it: the statements of [`SEND_AFTER_A_DEPLOY`], and no transaction.
/// The next send takes one statement.
#[tokio::test]
async fn the_first_send_after_a_deploy_of_other_stored_options_builds_again_with_no_transaction() {
    let fx = TaskSendFixture::new().await;
    let client = wire::client_on(fx.pool.url());
    for _warm in 0..2 {
        send_with_left_out_options(&client).await;
    }
    let deployed = crate::test_support::sql::query(OTHER_STORED_OPTIONS_OF_THE_PLAIN_TASK)
        .execute(&fx.pool)
        .await
        .expect("the deploy of the stored options");
    assert_eq!(
        deployed.rows_affected(),
        1,
        "the deploy gave the task other stored options"
    );
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    let send = || send_with_left_out_options(&client);

    let (after_the_deploy, ()) = statements_of_a_send(
        "first send after a deploy of other stored options",
        pools.main(),
        send(),
    )
    .await;
    let (next, ()) = statements_of_a_send("next send", pools.main(), send()).await;

    assert_eq!(after_the_deploy, BTreeMap::from(SEND_AFTER_A_DEPLOY));
    assert_eq!(next, BTreeMap::from(SEND_OF_A_WARM_CLIENT));
}

/// A send of a client whose key exists. The statement writes nothing. A read of the
/// registry shows that it still gives the remembered options, so the transaction of the
/// same send answers with the run of the key. The call builds no second send: the
/// statement of the send and the read of the defaults go once each, and every statement
/// of the send is in the pinned list.
#[tokio::test]
async fn a_send_of_a_client_whose_key_exists_takes_one_statement_before_its_transaction() {
    let fx = TaskSendFixture::new().await;
    let client = wire::client_on(fx.pool.url());
    for _warm in 0..2 {
        send_with_left_out_options(&client).await;
    }
    let keyed = || async {
        let args = json!({
            "task": wire::task("plain_task"),
            "item": {
                "input": wire::whole(b"1"),
                "due": { "kind": "now" },
                "key": wire::key("order-1"),
            },
        });
        match wire::call(&client, "send_task", args, b"1").await {
            WireReply::Answered { meta, .. } => {
                let document: serde_json::Value =
                    serde_json::from_slice(&meta).expect("the answer is JSON");
                document["answer"]["item"]["kind"].clone()
            }
            WireReply::Refused { meta } => {
                panic!("the send answers: {}", String::from_utf8_lossy(&meta))
            }
        }
    };
    assert_eq!(keyed().await, json!("sent"));
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");

    let (sent, kind) = statements_of_a_send("send whose key exists", pools.main(), keyed()).await;

    assert_eq!(kind, json!("replayed"));
    assert_eq!(sent, BTreeMap::from(SEND_WHOSE_KEY_EXISTS));
}

#[tokio::test]
async fn an_uncapped_claim_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let route = route_of(&fx, "default", 50).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _warm_a = send_item(&fx, &item).await;
    let _warm_b = claim_one_of(&fx, route).await;
    let _due = send_item(&fx, &item).await;
    let (count, claimed) = counted(
        &fx.core,
        claim_attempts(&fx.core, LOG, &claim_one(fx.ids.worker_id, route)),
    )
    .await;
    assert_eq!(claimed.expect("claim").claimed.len(), 1);
    within("claim, uncapped", count, CLAIM_UNCAPPED);
}

#[tokio::test]
async fn a_claim_on_one_capped_pool_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let route = route_of(&fx, "capped", 30).await;
    let item = TaskSendItem::new("capped_task", fx.period_14d_class, b"{}".to_vec());
    let _warm_a = send_item(&fx, &item).await;
    let _warm_b = claim_one_of(&fx, route).await;
    let _due = send_item(&fx, &item).await;
    let (count, claimed) = counted(
        &fx.core,
        claim_attempts(&fx.core, LOG, &claim_one(fx.ids.worker_id, route)),
    )
    .await;
    assert_eq!(claimed.expect("claim").claimed.len(), 1);
    within("claim, one capped pool", count, CLAIM_ONE_CAPPED_POOL);
}

/// A plain attempt that is claimed, with the pool warm for the next call.
async fn claimed_plain_attempt(fx: &TaskSendFixture) -> ClaimedAttempt {
    let route = route_of(fx, "default", 50).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _ = send_item(fx, &item).await;
    claim_one_of(fx, route).await
}

#[tokio::test]
async fn the_input_read_of_a_plain_attempt_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let warm = claimed_plain_attempt(&fx).await;
    let _warm = read_task_run_inputs(&fx.core, LOG, &[TaskRunInputKey::of_claimed(&warm)])
        .await
        .expect("warm read");
    let attempt = claimed_plain_attempt(&fx).await;
    let key = TaskRunInputKey::of_claimed(&attempt);
    let (count, read) = counted(&fx.core, read_task_run_inputs(&fx.core, LOG, &[key])).await;
    assert!(read.expect("read").found.contains_key(&attempt.task_run_id));
    within("input read, plain", count, INPUT_READ_PLAIN);
}

/// The input reads of one connection in a test that counts its prepares.
const INPUT_READS: usize = 5;

/// Sends, claims and reads the input of [`INPUT_READS`] plain attempts, one
/// after the other, with the reads on `reader`. The id of each run is of the
/// clock of the database, which the test moves: so the run is in the leaf of
/// that clock.
async fn read_plain_inputs_on(fx: &TaskSendFixture, reader: &CorePool) {
    for _ in 0..INPUT_READS {
        let route = route_of(fx, "default", 50).await;
        let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
        item.task_run_id = Some(fx.mint_id_at_db_now().await);
        let sent = send_item(fx, &item).await;
        let attempt = claim_one_of(fx, route).await;
        assert_eq!(attempt.task_run_id, sent);
        let read = read_task_run_inputs(reader, LOG, &[TaskRunInputKey::of_claimed(&attempt)])
            .await
            .expect("read");
        assert!(read.found.contains_key(&attempt.task_run_id));
    }
}

/// The input read names the leaf of its task runs, and a connection holds it
/// prepared for the leaf. The reads of five jobs on one leaf send one Parse:
/// the first one, as a round trip of its own. The first read on the leaf of
/// the next day sends one more. A count of Parse messages: an automatic
/// ANALYZE makes a session plan again, and it sends no Parse.
#[tokio::test]
async fn the_input_read_is_prepared_once_for_a_connection_and_a_leaf() {
    let fx = TaskSendFixture::new().await;
    let one_connection = crate::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 1);

    read_plain_inputs_on(&fx, &one_connection).await;
    assert_eq!(one_connection.leaf_statements_prepared(), 1);

    let _next_day = fx.advance_clock(Duration::from_secs(24 * 60 * 60)).await;
    fx.ensure_coverage_now().await;
    read_plain_inputs_on(&fx, &one_connection).await;
    assert_eq!(one_connection.leaf_statements_prepared(), 2);

    one_connection.close();
}

#[tokio::test]
async fn the_begin_of_a_plain_attempt_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    for _ in 0..2 {
        let warm = claimed_plain_attempt(&fx).await;
        let read = read_task_run_inputs(&fx.core, LOG, &[TaskRunInputKey::of_claimed(&warm)])
            .await
            .expect("read");
        let scope = read.found[&warm.task_run_id].deadline_scope;
        let _begun = begin_attempt_batch(
            &fx.core,
            LOG,
            fx.ids.worker_id,
            &[BeginAttemptItem::from_claimed(&warm, scope)],
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("begin");
    }
    let attempt = claimed_plain_attempt(&fx).await;
    let read = read_task_run_inputs(&fx.core, LOG, &[TaskRunInputKey::of_claimed(&attempt)])
        .await
        .expect("read");
    let scope = read.found[&attempt.task_run_id].deadline_scope;
    let item = BeginAttemptItem::from_claimed(&attempt, scope);
    let (count, begun) = counted(
        &fx.core,
        begin_attempt_batch(
            &fx.core,
            LOG,
            fx.ids.worker_id,
            &[item],
            NoticeDrain::LeaveInOutbox,
        ),
    )
    .await;
    assert_eq!(begun.expect("begin").outcomes.len(), 1);
    within("begin, plain", count, BEGIN_PLAIN);
}

#[tokio::test]
async fn the_end_batch_of_one_item_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let mut counts = Vec::new();
    for _ in 0..2 {
        let attempt = claimed_plain_attempt(&fx).await;
        let read = read_task_run_inputs(&fx.core, LOG, &[TaskRunInputKey::of_claimed(&attempt)])
            .await
            .expect("read");
        let scope = read.found[&attempt.task_run_id].deadline_scope;
        let _begun = begin_attempt_batch(
            &fx.core,
            LOG,
            fx.ids.worker_id,
            &[BeginAttemptItem::from_claimed(&attempt, scope)],
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("begin");
        let item = EndTaskRunItem {
            task_run_id: attempt.task_run_id,
            retention_class_id: attempt.retention_class_id,
            ended_by: AttemptEndedBy::Worker,
            fence: Some(AttemptFence {
                task_run_id: attempt.task_run_id,
                claim_generation: attempt.claim_generation,
                worker_id: fx.ids.worker_id,
                attempt: attempt.attempt,
            }),
            seat_end: Some(SeatEndCode::BodyEnded),
            exit_facts: None,
            key: crate::broker::terminalization::RunKey::NoKey,
            codec_root: Some(CodecRoot::task_run(attempt.task_run_id)),
            kind: EndTaskRunKind::Completed {
                result: Some(
                    perennial_core_model::core::value_codec::PlainStoredValue::of_plain(b"{}"),
                ),
            },
        };
        let (count, ended) = counted(
            &fx.core,
            end_task_run_batch(
                &fx.core,
                LOG,
                None,
                &[item],
                EndBatchOptions::default(),
                None,
            ),
        )
        .await;
        assert_eq!(ended.expect("end").results.len(), 1);
        counts.push(count);
    }
    within("end batch, one item", counts[1], END_BATCH_ONE_ITEM);
}

/// A client scope on the test database, as the app opens it.
async fn connect_plain(url: &str) -> Connected {
    let settings = perennial_core_model::client_settings::app_settings::DatabaseSettings {
        pool_size: 4,
        log_statements: true,
        ..crate::client::DatabaseSettings::with_defaults(
            perennial_core_model::manifest::core_database_url(url),
        )
    };
    let inputs = crate::broker::connect_inputs::ConnectInputs::parse(
        &settings,
        crate::broker::PoolProfile::Producer,
    )
    .expect("the settings of the test database parse");
    let connection = connect_process(&inputs, ClientFamily::Rust, ConnectingProcess::App)
        .await
        .expect("an app connects to the migrated test database");
    Connected::new(
        ConnectedScope::Client(Box::new(connection)),
        Arc::new(NoValueCodec),
    )
}

/// Runs `op` as the app does and gives the statements that it sent on the
/// main pool of `on`.
async fn counted_call<O: CoreOperation>(on: &Connected, op: O) -> (RoundTrips, O::Answer) {
    let pools = on.open_pools().expect("the pools of the client");
    let (count, answer) = counted(
        pools.main(),
        dispatch(on, op, CallMode::FIRST_FROM_APP, &FaultSeam::Production),
    )
    .await;
    (count, answer.expect("the call answers"))
}

fn named(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a name")
}

fn typed_task_wait(run: TaskRunId, definition: &str) -> WaitTaskRun {
    WaitTaskRun {
        run,
        expected: ExpectedDefinition::Named(named(definition)),
        max_wait: crate::operations::wire::families::reads::MaxWait::new(FIRST_READ_ONLY)
            .expect("the first read-only wait is inside the wait bound"),
    }
}

#[tokio::test]
async fn a_typed_wait_on_a_live_run_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let warm = TaskRunId::new(send_item(&fx, &item).await);
    let _warm = counted_call(&on, typed_task_wait(warm, "plain_task")).await;
    let run = TaskRunId::new(send_item(&fx, &item).await);
    let (count, _) = counted_call(&on, typed_task_wait(run, "plain_task")).await;
    within("typed wait, live run", count, TYPED_WAIT_LIVE);
}

#[tokio::test]
async fn a_typed_wait_on_an_ended_run_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let warm = send_item(&fx, &item).await;
    let _ = fx.end_task_run_completed(warm, fx.period_14d_class).await;
    let _warm = counted_call(&on, typed_task_wait(TaskRunId::new(warm), "plain_task")).await;
    let run = send_item(&fx, &item).await;
    let _ = fx.end_task_run_completed(run, fx.period_14d_class).await;
    let (count, _) = counted_call(&on, typed_task_wait(TaskRunId::new(run), "plain_task")).await;
    within("typed wait, ended run", count, TYPED_WAIT_ENDED);
}

async fn graph_harness() -> GraphTestHarness {
    let mut h = GraphTestHarness::new(HarnessConfig::default()).await;
    h.register_builder("wf.main", 1, |_| {
        Ok(crate::workflow_engine::graph_runtime::GraphBlueprint {
            nodes: vec![crate::workflow_engine::graph_runtime::GraphNodeSpec::task(
                1,
                "only",
                crate::workflow_engine::graph_runtime::GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: crate::workflow_engine::graph_runtime::GraphEndRule::all_of(
                Some(1),
                vec![crate::workflow_engine::graph_runtime::GraphEdge::succeeded(
                    1,
                )],
            ),
        })
    });
    h
}

async fn start_item(h: &GraphTestHarness) -> Uuid {
    let item = WorkflowStartItem::new("wf.main", Some(1), h.workflow_class_id, b"{}".to_vec());
    let prepared =
        prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("prepare");
    match start_workflow(
        &h.pool,
        LOG,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .expect("start")
    .item
    {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => workflow_run_id,
        other @ StartWorkflowItemOutcome::Replayed { .. } => panic!("expected Started: {other:?}"),
    }
}

#[tokio::test]
async fn a_workflow_start_stays_within_its_ceiling() {
    let h = graph_harness().await;
    let _warm = start_item(&h).await;
    let (count, _) = counted(&h.pool, start_item(&h)).await;
    within(
        "workflow start by the transaction",
        count,
        WORKFLOW_START_BY_TRANSACTION,
    );
    h.teardown().await;
}

/// One start of `wf.main` by the statement for one run, which must write it.
async fn start_item_in_one_statement(h: &GraphTestHarness) -> Uuid {
    start_with_the_statement(h, &h.pool, NoticeDrain::LeaveInOutbox).await
}

/// As [`start_item_in_one_statement`], on `pool` with the drain `drain`.
async fn start_with_the_statement(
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

/// The rows and the index entries of `tables` of the database of `h`, in the order of
/// `tables`.
async fn rows_and_entries_of_tables(
    h: &GraphTestHarness,
    tables: &[&'static str],
) -> Vec<(i64, i64)> {
    let mut counts = Vec::with_capacity(tables.len());
    for &table in tables {
        counts.push(rows_and_entries(h.db.client(), table).await);
    }
    counts
}

/// One start of one run on a warm pool is its one statement and the statement that rings its
/// doorbell, by name, in one round trip: no transaction command is in the count. It writes
/// one run, one wake-up entry and one feed group, as the transaction does. It owes no
/// notice, and the transaction owes one.
#[tokio::test]
async fn a_workflow_start_of_one_run_is_one_statement_in_one_round_trip() {
    const TABLES: [&str; 4] = [
        "perennial_workflow_runs",
        "perennial_wake_up_queue",
        "perennial_feed_pending",
        "perennial_notice_outbox",
    ];
    const OUTBOX: usize = 3;
    let h = graph_harness().await;
    let _knows_the_class = start_item(&h).await;
    let _warm = start_item_in_one_statement(&h).await;
    let before = rows_and_entries_of_tables(&h, &TABLES).await;

    let (round_trips, statements, _run) =
        counted_named(&h.pool, start_item_in_one_statement(&h)).await;

    assert_eq!(statements, START_OF_ONE_RUN_STATEMENTS);
    assert_eq!(round_trips, WORKFLOW_START_ONE_RUN);
    let by_statement: Vec<(i64, i64)> = rows_and_entries_of_tables(&h, &TABLES)
        .await
        .iter()
        .zip(&before)
        .map(|(after, before)| (after.0 - before.0, after.1 - before.1))
        .collect();
    let before = rows_and_entries_of_tables(&h, &TABLES).await;
    let _by_transaction = start_item(&h).await;
    let by_transaction: Vec<(i64, i64)> = rows_and_entries_of_tables(&h, &TABLES)
        .await
        .iter()
        .zip(&before)
        .map(|(after, before)| (after.0 - before.0, after.1 - before.1))
        .collect();
    assert_eq!(
        by_statement[..OUTBOX],
        by_transaction[..OUTBOX],
        "{TABLES:?}"
    );
    assert!(by_statement[..OUTBOX].iter().all(|table| table.0 == 1));
    let owed = (by_statement[OUTBOX].0, by_transaction[OUTBOX].0);
    assert_eq!(owed, (0, 1), "only the transaction owes a notice");
    h.teardown().await;
}

/// The starts of a client that names no retention: each start is one round trip, and no
/// drain of owed notices follows it. A start that silently took the transaction would show
/// as 9 more round trips and one drain.
#[tokio::test]
async fn a_warm_client_starts_runs_with_one_round_trip_each_and_no_drain() {
    const STARTS: RoundTrips = 20;
    let h = graph_harness().await;
    let client = wire::client_on(h.db.url());
    let start = || start_with_retention(&client, serde_json::Value::Null);
    // The first start goes by the transaction, and its commit starts a drain on the main pool.
    start().await;
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    crate::test_support::owed_notices::pump_until_idle(pools.pump()).await;
    // The first start by the statement prepares the statement of the doorbell on its
    // connection. The pool gives the connection that came back last, so each later start has
    // that connection.
    for _warm in 0..2 {
        start().await;
    }
    let pump_before = pools.pump().counts();
    let (count, ()) = counted(pools.main(), async {
        for _start in 0..STARTS {
            start().await;
        }
    })
    .await;
    let pump_after = pools.pump().counts();
    assert_eq!(count, STARTS, "one round trip for each start");
    assert_eq!(
        (pump_after.runs, pump_after.drains),
        (pump_before.runs, pump_before.drains),
        "no drain follows a start of one run"
    );
    h.teardown().await;
}

/// Through a transaction pooler a start of one run is its first statement alone, in one round
/// trip. Its commit owes the notice, and it pokes the pump of its process, which sends it. A
/// start on a pool that keeps its sessions pokes nothing.
#[tokio::test]
async fn a_start_of_one_run_starts_a_drain_only_when_its_commit_owes() {
    let h = graph_harness().await;
    let client = wire::client_on(h.db.url());
    for _warm in 0..2 {
        start_with_retention(&client, serde_json::Value::Null).await;
    }
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");
    let pooled = transaction_mode_core_pool_for_test_url(h.db.url(), 2);
    let item = WorkflowStartItem::new("wf.main", Some(1), h.workflow_class_id, b"{}".to_vec());
    let prepared =
        prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("prepare");
    let drain = NoticeDrain::Pump(&pools);
    let _knows_the_class = start_workflow(&pooled, LOG, drain, &prepared, StartMode::Fresh)
        .await
        .expect("a start by the transaction");
    crate::test_support::owed_notices::pump_until_idle(pools.pump()).await;

    let before = pools.pump().counts();
    let _rung = start_with_the_statement(&h, pools.main(), drain).await;
    let after_the_pair = pools.pump().counts();
    assert_eq!(
        (after_the_pair.pokes, after_the_pair.runs),
        (before.pokes, before.runs),
        "a start that rings its doorbell starts no drain"
    );

    let (round_trips, statements, _run) =
        counted_named(&pooled, start_with_the_statement(&h, &pooled, drain)).await;
    assert_eq!(statements, [START_OF_ONE_RUN_STATEMENTS[0]]);
    assert_eq!(round_trips, WORKFLOW_START_ONE_RUN);
    assert_eq!(pools.pump().counts().pokes, before.pokes + 1);
    crate::test_support::owed_notices::pump_until_idle(pools.pump()).await;
    let reader = crate::test_support::connect(h.db.url()).await;
    assert_eq!(
        rows_and_entries(&reader, "perennial_notice_outbox").await.0,
        0
    );
    drop(reader);
    pooled.close();
    h.teardown().await;
}

/// One start of `wf.main` by `client` whose retention is `retention`; `Null` names none.
async fn start_with_retention(client: &crate::client::ClientCore, retention: serde_json::Value) {
    let mut item = wire::workflow_item(wire::whole(b"{\"n\":1}"));
    item["retention"] = retention;
    let args = json!({
        "workflow": { "name": "wf.main", "version": 1, "form": { "kind": "graph" } },
        "item": item,
    });
    match wire::call(client, "start_workflow", args, b"{\"n\":1}").await {
        WireReply::Answered { .. } => {}
        WireReply::Refused { meta } => {
            panic!("the start answers: {}", String::from_utf8_lossy(&meta))
        }
    }
}

/// The statements of the start `path`: as [`statements_of_a_send`], for a start that
/// gives no answer to the test. The drain of the notice of a start has the same statement
/// ([`NOTICE_DRAIN_STATEMENT`]).
async fn statements_of_a_start(
    path: &str,
    pool: &CorePool,
    work: impl Future<Output = ()>,
) -> BTreeMap<&'static str, RoundTrips> {
    let (sent, ()) = statements_of_a_send(path, pool, work).await;
    sent
}

/// A start that names no retention, by a client whose pool remembers the class of the
/// version: the one statement and its doorbell, with no read of the class and no
/// transaction.
#[tokio::test]
async fn a_warm_client_starts_a_run_that_names_no_retention_with_one_statement() {
    let h = graph_harness().await;
    let client = wire::client_on(h.db.url());
    let start = || start_with_retention(&client, serde_json::Value::Null);
    for _warm in 0..2 {
        start().await;
    }
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");

    let sent = statements_of_a_start("start of a warm client", pools.main(), start()).await;

    assert_eq!(sent, BTreeMap::from(START_OF_A_WARM_CLIENT));
    h.teardown().await;
}

/// A deploy changes the retention class of the version that the pool of a client
/// remembers. The first start after it asks the statement, which writes nothing. A read
/// shows the other class, so the call builds the start again with a read of the registry,
/// and the statement writes that start. No statement of a transaction goes. The next start
/// takes one statement.
///
/// The counts hold only when the pool has read the new class before, so the test makes one
/// start in that class first.
#[tokio::test]
async fn the_first_start_of_a_client_after_a_deploy_builds_again_and_the_next_takes_one_statement()
{
    const DAYS_OF_THE_DEPLOY: i16 = 30;
    let config = HarnessConfig::default().with_workflow_class_below(RetentionKind::Period {
        days: DAYS_OF_THE_DEPLOY,
    });
    let h = GraphTestHarness::new(config).await;
    let client = wire::client_on(h.db.url());
    let new_class = json!({ "kind": "days", "days": DAYS_OF_THE_DEPLOY });
    start_with_retention(&client, new_class).await;
    let start = || start_with_retention(&client, serde_json::Value::Null);
    for _warm in 0..2 {
        start().await;
    }
    let deployed =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_workflow_versions \
                 SET retention_class_id = ( \
                     SELECT retention_class_id FROM perennial.perennial_retention_classes \
                     WHERE family = 2 AND retention_class_id <> $1)",
                &[&h.workflow_class_id],
            )
            .await
            .expect("the deploy of the class");
    assert!(deployed >= 1, "the deploy changed a version");
    let on = client.connected_in_test();
    let pools = on.open_pools().expect("the pools of the client");

    let after_the_deploy =
        statements_of_a_start("first start after a deploy", pools.main(), start()).await;
    let next = statements_of_a_start("next start", pools.main(), start()).await;

    assert_eq!(after_the_deploy, BTreeMap::from(START_AFTER_A_DEPLOY));
    assert_eq!(next, BTreeMap::from(START_OF_A_WARM_CLIENT));
    h.teardown().await;
}

fn wake_up_claim(h: &GraphTestHarness) -> ClaimWakeUpsRequest {
    ClaimWakeUpsRequest {
        worker_id: h.ids.worker_id,
        routes: h.all_wake_up_routes(),
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    }
}

#[tokio::test]
async fn a_wake_up_claim_and_begin_stay_within_their_ceilings() {
    let h = graph_harness().await;
    let _ = start_item(&h).await;
    let warm = claim_wake_ups(&h.pool, LOG, &wake_up_claim(&h))
        .await
        .expect("warm claim");
    assert_eq!(warm.claimed.len(), 1);
    let _ = start_item(&h).await;
    let (claim_count, claimed) =
        counted(&h.pool, claim_wake_ups(&h.pool, LOG, &wake_up_claim(&h))).await;
    let entry = claimed
        .expect("claim")
        .claimed
        .into_iter()
        .next()
        .expect("a wake-up due");
    within("wake-up claim", claim_count, WAKE_UP_CLAIM);
    let request = BeginWakeUpRequest {
        workflow_run_id: entry.workflow_run_id,
        retention_class_id: entry.retention_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: entry.claim_generation,
        served_version_ids: None,
        crash_limit: None,
    };
    let (begin_count, begun) = counted(&h.pool, begin_wake_up(&h.pool, LOG, &request)).await;
    assert!(matches!(
        begun.expect("begin"),
        BeginWakeUpOutcome::Begun(_)
    ));
    within("wake-up begin", begin_count, WAKE_UP_BEGIN);
    h.teardown().await;
}

fn typed_workflow_wait(run: Uuid) -> WaitWorkflowRun {
    WaitWorkflowRun {
        run: WorkflowRunId::new(run),
        expected: ExpectedDefinition::Named(named("wf.main")),
        form: ExpectedForm::Any,
        max_wait: crate::operations::wire::families::reads::MaxWait::new(FIRST_READ_ONLY)
            .expect("the first read-only wait is inside the wait bound"),
    }
}

#[tokio::test]
async fn a_typed_workflow_wait_on_a_live_run_stays_within_its_ceiling() {
    let h = graph_harness().await;
    let on = connect_plain(h.db.url()).await;
    let warm = start_item(&h).await;
    let _warm = counted_call(&on, typed_workflow_wait(warm)).await;
    let run = start_item(&h).await;
    let (count, _) = counted_call(&on, typed_workflow_wait(run)).await;
    within(
        "typed workflow wait, live run",
        count,
        TYPED_WORKFLOW_WAIT_LIVE,
    );
    h.teardown().await;
}

/// How often a pause of a run of its own, as a call on a ref of `expected`, looks for
/// its run. Each look reads the row of the run once, with or without its definition.
/// The round trips of a pause are no measure for this: the drain of its notices runs
/// beside it on the same pool.
async fn looks_of_a_pause(
    h: &GraphTestHarness,
    on: &Connected,
    expected: ExpectedDefinition,
) -> usize {
    let run = WorkflowRunId::new(start_item(h).await);
    let reason = OperatorReason::new("a counted pause".to_owned()).expect("a reason");
    let facts = WorkflowCommandFacts {
        run,
        expected,
        form: ExpectedForm::Any,
        command_id: CommandId::mint().expect("a command id"),
        reason,
    };
    let pools = on.open_pools().expect("the pools of the client");
    let pause = PauseWorkflowRun { facts };
    let call = dispatch(on, pause, CallMode::FIRST_FROM_APP, &FaultSeam::Production);
    let (_count, statements, answer) = counted_named(pools.main(), call).await;
    let _paused = answer.expect("the call answers");
    statements
        .iter()
        .filter(|name| {
            matches!(
                name.as_str(),
                "workflow_reads_locate_by_id" | "workflow_reads_definition_by_id"
            )
        })
        .count()
}

/// The check that a run is a run of the definition that the ref names also finds the
/// run: a call on a typed ref does not look for the run a second time.
#[tokio::test]
async fn a_call_on_a_typed_workflow_ref_looks_for_its_run_once() {
    let h = graph_harness().await;
    let on = connect_plain(h.db.url()).await;
    let run = start_item(&h).await;
    let hooks = |expected| ReadRunEndHooks {
        run: WorkflowRunId::new(run),
        expected,
        form: ExpectedForm::Any,
    };
    let _warm = counted_call(&on, hooks(ExpectedDefinition::Any)).await;
    let (untyped, _) = counted_call(&on, hooks(ExpectedDefinition::Any)).await;
    let (typed, _) = counted_call(&on, hooks(ExpectedDefinition::Named(named("wf.main")))).await;
    assert_eq!(typed, untyped, "the read of the end hooks");

    let untyped = looks_of_a_pause(&h, &on, ExpectedDefinition::Any).await;
    let typed = looks_of_a_pause(&h, &on, ExpectedDefinition::Named(named("wf.main"))).await;
    assert_eq!((untyped, typed), (1, 1), "the looks of a pause");
    h.teardown().await;
}

#[tokio::test]
async fn a_typed_workflow_wait_on_an_ended_run_stays_within_its_ceiling() {
    let mut h = graph_harness().await;
    h.on_task("t.a", |_| {
        crate::workflow_engine::port_tests::support::TaskHandlerOutcome::ok_json(
            &serde_json::json!(1),
        )
    });
    let on = connect_plain(h.db.url()).await;
    let warm = start_item(&h).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    let _warm = counted_call(&on, typed_workflow_wait(warm)).await;
    let run = start_item(&h).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    let (count, _) = counted_call(&on, typed_workflow_wait(run)).await;
    within(
        "typed workflow wait, ended run",
        count,
        TYPED_WORKFLOW_WAIT_ENDED,
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_read_of_a_published_value_of_a_workflow_run_stays_within_its_ceiling() {
    let spec = WorkflowSpecConfig::graph("wf.pub").with_published_value("status");
    let mut h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
    h.on_task("t.a", |_| {
        crate::workflow_engine::port_tests::support::TaskHandlerOutcome::ok_json(
            &serde_json::json!({"progress": 50}),
        )
    });
    h.register_builder("wf.pub", 1, |_| {
        let mut node = crate::workflow_engine::graph_runtime::GraphTaskNodeSpec::new("t.a");
        node.publish_as = Some("status".to_owned());
        Ok(crate::workflow_engine::graph_runtime::GraphBlueprint {
            nodes: vec![crate::workflow_engine::graph_runtime::GraphNodeSpec::task(
                1,
                "a",
                node,
                vec![],
            )],
            end: crate::workflow_engine::graph_runtime::GraphEndRule::all_of(
                Some(1),
                vec![crate::workflow_engine::graph_runtime::GraphEdge::succeeded(
                    1,
                )],
            ),
        })
    });
    let location = WorkflowRunLocation {
        workflow_run_id: h.start_graph("wf.pub", 1, b"{}").await,
        retention_class_id: h.workflow_class_id,
    };
    let _ = h.drive_until_quiescent(None, 50).await;
    let read = || read_workflow_published_value(&h.pool, LOG, location, "status", None);
    // The first read fills the class cache of the pool.
    let _warm = read().await.expect("the first read");
    let (count, answer) = counted(&h.pool, read()).await;
    let ReadWorkflowPublishedValueOutcome::Found(found) = answer.expect("the read") else {
        panic!("the published value reads");
    };
    assert_eq!(
        found.value,
        PublishedValueData::Decoded(br#"{"progress":50}"#.to_vec())
    );
    // guarantee: R17p
    assert!(count <= PUBLISHED_WORKFLOW_VALUE_READ, "{count} statements");
    h.teardown().await;
}

/// The input read and the begin of a step attempt: a started graph whose
/// wake-up sent its step task.
async fn claimed_step_attempt(h: &GraphTestHarness) -> ClaimedAttempt {
    let _run = start_item(h).await;
    let _ = h.pump_one_wake_up(None).await.expect("the wake-up runs");
    let claimed = claim_attempts(
        &h.pool,
        LOG,
        &ClaimAttemptsRequest {
            worker_id: h.ids.worker_id,
            routes: h.all_attempt_routes(),
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim");
    claimed.claimed.into_iter().next().expect("a step attempt")
}

#[tokio::test]
async fn the_input_read_and_the_begin_of_a_step_attempt_stay_within_their_ceilings() {
    let h = graph_harness().await;
    for _ in 0..2 {
        let warm = claimed_step_attempt(&h).await;
        let read = read_task_run_inputs(&h.pool, LOG, &[TaskRunInputKey::of_claimed(&warm)])
            .await
            .expect("read");
        let scope = read.found[&warm.task_run_id].deadline_scope;
        let _ = begin_attempt_batch(
            &h.pool,
            LOG,
            h.ids.worker_id,
            &[BeginAttemptItem::from_claimed(&warm, scope)],
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("begin");
    }
    let attempt = claimed_step_attempt(&h).await;
    assert_eq!(attempt.origin, crate::broker::claims::ORIGIN_WORKFLOW_STEP);
    let key = TaskRunInputKey::of_claimed(&attempt);
    let (read_count, read) = counted(&h.pool, read_task_run_inputs(&h.pool, LOG, &[key])).await;
    let scope = read.expect("read").found[&attempt.task_run_id].deadline_scope;
    within("input read, step", read_count, INPUT_READ_STEP);
    let item = BeginAttemptItem::from_claimed(&attempt, scope);
    let (begin_count, begun) = counted(
        &h.pool,
        begin_attempt_batch(
            &h.pool,
            LOG,
            h.ids.worker_id,
            &[item],
            NoticeDrain::LeaveInOutbox,
        ),
    )
    .await;
    assert_eq!(begun.expect("begin").outcomes.len(), 1);
    within("begin, step", begin_count, BEGIN_STEP);
    h.teardown().await;
}

/// The begins of step attempts on one connection in the test that counts the
/// prepares of their update.
const STEP_BEGINS: usize = 3;

/// The begin update of step attempts names the leaf of their workflow runs,
/// and a connection holds it prepared for the leaf. The begins of three step
/// attempts, of three runs on one leaf, prepare it once.
#[tokio::test]
async fn the_begin_update_of_step_attempts_is_prepared_once_for_a_connection_and_a_leaf() {
    let h = graph_harness().await;
    let one_connection = crate::broker::pools::session_core_pool_for_test_url(h.db.url(), 1);
    for _ in 0..STEP_BEGINS {
        let attempt = claimed_step_attempt(&h).await;
        let key = TaskRunInputKey::of_claimed(&attempt);
        let read = read_task_run_inputs(&h.pool, LOG, &[key])
            .await
            .expect("read");
        let scope = read.found[&attempt.task_run_id].deadline_scope;
        let begun = begin_attempt_batch(
            &one_connection,
            LOG,
            h.ids.worker_id,
            &[BeginAttemptItem::from_claimed(&attempt, scope)],
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("begin");
        assert!(matches!(
            begun.outcomes[&attempt.task_run_id],
            BeginAttemptOutcome::Begun { .. }
        ));
    }
    assert_eq!(
        one_connection.leaf_statements_prepared_of("claims_begin_update_batch_steps"),
        1
    );
    one_connection.close();
    h.teardown().await;
}

/// A batch with no workflow step reads no workflow run and locks none: the
/// claim and the begin of plain attempts run no statement that names a
/// workflow run.
#[tokio::test]
async fn a_batch_with_no_workflow_step_runs_no_workflow_lock_and_no_workflow_state_read() {
    let fx = TaskSendFixture::new().await;
    let route = route_of(&fx, "default", 50).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _ = send_item(&fx, &item).await;
    let (_, claim_names, claimed) = counted_named(
        &fx.core,
        claim_attempts(&fx.core, LOG, &claim_one(fx.ids.worker_id, route)),
    )
    .await;
    let attempt = claimed
        .expect("claim")
        .claimed
        .into_iter()
        .next()
        .expect("one due");
    let key = TaskRunInputKey::of_claimed(&attempt);
    let (_, input_names, read) =
        counted_named(&fx.core, read_task_run_inputs(&fx.core, LOG, &[key])).await;
    let scope = read.expect("read").found[&attempt.task_run_id].deadline_scope;
    let (_, begin_names, begun) = counted_named(
        &fx.core,
        begin_attempt_batch(
            &fx.core,
            LOG,
            fx.ids.worker_id,
            &[BeginAttemptItem::from_claimed(&attempt, scope)],
            NoticeDrain::LeaveInOutbox,
        ),
    )
    .await;
    assert_eq!(begun.expect("begin").outcomes.len(), 1);
    let workflow_statements: Vec<&String> = claim_names
        .iter()
        .chain(&input_names)
        .chain(&begin_names)
        .filter(|name| name.contains("workflow"))
        .collect();
    assert!(
        workflow_statements.is_empty(),
        "a batch with no step ran {workflow_statements:?}"
    );
}

/// The statement of an autocommit claim sets `synchronous_commit = off` for
/// its own implicit commit: a trigger that fires at the commit reads `off`.
#[tokio::test]
async fn an_autocommit_claim_commits_with_synchronous_commit_off() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(
            "CREATE TABLE public.commit_setting_log (setting text NOT NULL); \
             CREATE FUNCTION public.note_commit_setting() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
                 INSERT INTO public.commit_setting_log VALUES (current_setting('synchronous_commit')); \
                 RETURN NULL; \
             END $$; \
             CREATE CONSTRAINT TRIGGER note_commit_setting AFTER UPDATE ON perennial.perennial_attempt_queue \
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.note_commit_setting();",
        )
        .await
        .expect("install the commit probe");
    let route = route_of(&fx, "default", 50).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let plain_id = send_item(&fx, &item).await;
    client
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET priority = priority WHERE task_run_id = $1",
            &[&plain_id],
        )
        .await
        .expect("an update that is not a claim");
    let before_claim: Vec<String> = commit_settings(&client).await;
    assert_eq!(
        before_claim,
        vec!["on".to_owned()],
        "the control commits on"
    );
    let claimed = claim_attempts(&fx.core, LOG, &claim_one(fx.ids.worker_id, route))
        .await
        .expect("claim");
    assert_eq!(claimed.claimed.len(), 1);
    let after_claim = commit_settings(&client).await;
    assert_eq!(
        after_claim,
        vec!["on".to_owned(), "off".to_owned()],
        "the claim commits off"
    );
}

async fn commit_settings(client: &tokio_postgres::Client) -> Vec<String> {
    client
        .query(
            "SELECT setting FROM public.commit_setting_log ORDER BY ctid",
            &[],
        )
        .await
        .expect("read the log")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// A cached list of the classes of a family that lacks the class of a run
/// does not hide the run: the read lists the family again before it calls the
/// run absent. The pool of the read is a pool of its own, so that its cache
/// holds only the class that the test puts in it.
#[tokio::test]
async fn a_run_of_a_class_that_the_cached_list_lacks_is_found_after_the_family_is_listed_again() {
    let fx = TaskSendFixture::new().await;
    let item = TaskSendItem::new("plain_task", fx.period_30d_class, b"{}".to_vec());
    let run = send_item(&fx, &item).await;
    let _ = fx.end_task_run_completed(run, fx.period_30d_class).await;
    let reading_pool = crate::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 2);
    let other_class = perennial_core_db::db::retention_class_cache::CachedClass {
        family: perennial_core_model::core::declarations::RetentionFamily::Task,
        meta: perennial_core_db::db::retention_class_cache::RetentionClassMeta::Period {
            leaf_days: 1,
        },
    };
    reading_pool.retention_class_cache().remember_family(
        perennial_core_model::core::declarations::RetentionFamily::Task,
        &[(fx.period_14d_class, other_class)],
    );
    let read =
        crate::broker::history_reads::read_task_run_end(&reading_pool, LOG, run, None, None, None)
            .await
            .expect("read");
    assert!(matches!(
        read,
        crate::history::reads::TaskReadOutcome::Found(crate::history::reads::TaskEndRead::Ended(_))
    ));
    reading_pool.close();
}
