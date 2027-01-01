//! The tests of `broker::round_trip_ceilings` that use the layer durable.

use crate::durable::wake_up::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::durable_test_support::round_trip_ceilings::{
    graph_harness, pool_for_a_transaction_pooler, rows_and_entries, send_one_with_the_statement,
    start_with_the_statement,
};
use perennial_core_model::core::call_site::CallMode;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::refusal::WorkflowRunId;
use perennial_core_operations::operations::commands::run_commands::{
    PauseWorkflowRun, WorkflowCommandFacts,
};
use perennial_core_operations::operations::commands::types::{CommandId, OperatorReason};
use perennial_core_operations::operations::dispatch;
use perennial_core_operations::operations::reads::hooks::ReadRunEndHooks;
use perennial_core_operations::operations::reads::target::ExpectedDefinition;
use perennial_core_operations::operations::reads::workflow_wait::WaitWorkflowRun;
use perennial_core_operations::operations_test_support::round_trip_ceilings::{
    connect_plain, counted_call, named, FIRST_READ_ONLY,
};
use perennial_core_store::broker::claims::{
    begin_attempt_batch, claim_attempts, claim_wake_ups, read_task_run_inputs, BeginAttemptItem,
    BeginAttemptOutcome, ClaimAttemptsRequest, ClaimWakeUpsRequest, ClaimedAttempt,
    SkippedTaskNameIds, TaskRunInputKey,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::enqueue_task::{NoticeDrain, SendMode};
use perennial_core_store::broker::owed_notices::PumpPool;
use perennial_core_store::broker::published_values::{
    read_workflow_published_value, PublishedValueData, ReadWorkflowPublishedValueOutcome,
};
use perennial_core_store::broker::round_trip_ceilings::{
    RoundTrips, Written, BEGIN_STEP, INPUT_READ_STEP, NOTICE_OWED_BY_ONE_SEND,
    NOTICE_RUNG_WITH_ONE_SEND, ONE_SEND_WRITES, PUBLISHED_WORKFLOW_VALUE_READ,
    SEND_OF_ONE_ITEM_STATEMENTS, SEND_ONE_KEYED, SEND_ONE_KEYED_ITEM_STATEMENT, SEND_ONE_UNKEYED,
    START_OF_ONE_RUN_STATEMENTS, TYPED_WORKFLOW_WAIT_ENDED, TYPED_WORKFLOW_WAIT_LIVE,
    WAKE_UP_BEGIN, WAKE_UP_CLAIM, WORKFLOW_START_BY_TRANSACTION, WORKFLOW_START_ONE_RUN,
};
use perennial_core_store::broker::send_in_one_statement::{
    send_in_one_statement, OneStatementRequest, OneStatementSend, StatementForm,
};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::{
    prepare_task_send_batch, PrepareSendConfig, TaskSendBatch, TaskSendItem,
};
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::round_trip_ceilings::{
    counted, counted_named, send_item, within, LOG,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::workflow_engine::expected_run::ExpectedForm;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, StartMode, StartWorkflowItemOutcome,
};
use std::future::Future;
use std::time::Duration;
use uuid::Uuid;

/// The statements that the one-statement send of `items` takes on a warm pool.
async fn counted_short_send(fx: &TaskSendFixture, items: Vec<TaskSendItem>) -> RoundTrips {
    let config = PrepareSendConfig::default();
    let batch = prepare_task_send_batch(&TaskSendBatch::new(items), &config).expect("a send");
    let request = OneStatementRequest {
        items: &batch.items,
        made_with: &fx.plain_task,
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

/// The writes of one send with the notice `notice`: [`ONE_SEND_WRITES`], then the notice.
fn writes_with(notice: Written) -> Vec<Written> {
    ONE_SEND_WRITES.into_iter().chain([notice]).collect()
}

/// What `send` writes to the tables of [`ONE_SEND_WRITES`] and to the outbox of the
/// notices, in the order of [`writes_with`].
async fn written_by(fx: &TaskSendFixture, send: impl Future<Output = ()>) -> Vec<Written> {
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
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
        made_with: &fx.plain_task,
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

/// One send of one item with a new key on a warm pool: the statement for a keyed item and
/// the statement of the doorbell, in one round trip.
#[tokio::test]
async fn a_send_of_one_keyed_item_is_its_own_statement_and_the_doorbell_in_one_round_trip() {
    let fx = TaskSendFixture::new().await;
    let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _knows_the_class = send_item(&fx, &item).await;
    let _warm = counted_short_send(&fx, vec![item.clone()]).await;
    item.once = Some(SendOnce::new("counted", 3600).expect("a key"));

    let (round_trips, statements) =
        send_one_with_the_statement(&fx.core, NoticeDrain::LeaveInOutbox, (&fx, &item)).await;

    assert_eq!(
        statements,
        [
            SEND_ONE_KEYED_ITEM_STATEMENT,
            SEND_OF_ONE_ITEM_STATEMENTS[1]
        ]
    );
    assert_eq!(round_trips, SEND_ONE_KEYED);
}

/// Through a transaction pooler a send of one item is its first statement alone, in one
/// round trip: no second statement is written, and the commit owes the notice.
#[tokio::test]
async fn a_send_of_one_item_for_a_transaction_pooler_is_one_statement_that_owes_its_notice() {
    let fx = TaskSendFixture::new().await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let pool = pool_for_a_transaction_pooler(&fx, &item).await;
    let _warm = send_one_with_the_statement(&pool, NoticeDrain::LeaveInOutbox, (&fx, &item)).await;

    let written = written_by(&fx, async {
        let (round_trips, statements) =
            send_one_with_the_statement(&pool, NoticeDrain::LeaveInOutbox, (&fx, &item)).await;
        assert_eq!(statements, [SEND_OF_ONE_ITEM_STATEMENTS[0]]);
        assert_eq!(round_trips, SEND_ONE_UNKEYED);
    })
    .await;

    assert_eq!(written, writes_with(NOTICE_OWED_BY_ONE_SEND));
    pool.close();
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

async fn wake_up_claim(h: &GraphTestHarness) -> ClaimWakeUpsRequest {
    ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    }
}

#[tokio::test]
async fn a_wake_up_claim_and_begin_stay_within_their_ceilings() {
    let h = graph_harness().await;
    let _ = start_item(&h).await;
    let request = wake_up_claim(&h).await;
    let warm = claim_wake_ups(&h.pool, LOG, &request)
        .await
        .expect("warm claim");
    assert_eq!(warm.claimed.len(), 1);
    let _ = start_item(&h).await;
    let (claim_count, claimed) = counted(&h.pool, claim_wake_ups(&h.pool, LOG, &request)).await;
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
        max_wait: perennial_core_operations::operations::wire::families::reads::MaxWait::new(
            FIRST_READ_ONLY,
        )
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
        crate::durable_test_support::graph_harness::TaskHandlerOutcome::ok_json(&serde_json::json!(
            1
        ))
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
        crate::durable_test_support::graph_harness::TaskHandlerOutcome::ok_json(
            &serde_json::json!({"progress": 50}),
        )
    });
    h.register_builder("wf.pub", 1, |_| {
        let mut node =
            perennial_core_store::workflow_engine::graph_runtime::GraphTaskNodeSpec::new("t.a");
        node.publish_as = Some("status".to_owned());
        Ok(
            perennial_core_store::workflow_engine::graph_runtime::GraphBlueprint {
                nodes: vec![
                    perennial_core_store::workflow_engine::graph_runtime::GraphNodeSpec::task(
                        1,
                        "a",
                        node,
                        vec![],
                    ),
                ],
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
            registration: registration_of(&h.pool, h.ids.worker_id).await,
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
    assert_eq!(
        attempt.origin,
        perennial_core_store::broker::claims::ORIGIN_WORKFLOW_STEP
    );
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
    let one_connection =
        perennial_core_store::broker::pools::session_core_pool_for_test_url(h.db.url(), 1);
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
