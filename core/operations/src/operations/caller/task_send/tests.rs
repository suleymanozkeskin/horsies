//! Tests of the task sends and reruns in the caller's transaction: the rows
//! written through a driver adapter and through the core's own transaction,
//! the held and the deferred forms, a batch of 1,000 items, and the failure
//! of a statement on the caller's transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use uuid::Uuid;

use super::*;
use crate::operations::caller::database::CallerDatabase;
use crate::operations::caller::test_adapter::TestCallerTransaction;
use crate::operations::dispatch_caller;
use crate::operations::sends::task_send::{RerunTaskRun, SendTask, SendTaskBatch};
use perennial_core_db::db::IsolationLevel;
use perennial_core_model::catalog::{DeployCode, TransientCode};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::defaults::{
    RUN_TO_ARRIVE_NOTICE_PAYLOAD, WAITING_RUNS_NOTICE_CHANNEL,
};
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::sql_state::{SqlStateCode, SqlStateOf};
use perennial_core_model::core::value_codec::NoValueCodec;
use perennial_core_model::core::SendOnce;
use perennial_core_model::refusal::{CallerStatementCause, Refusal, RefusalKind};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ConnectedScope;
use perennial_core_store::broker::core_rows::{checkout_batch, roll_back, StatementLog};
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::outbox::call_names::{decode_outbox_task_send, OutboxRetention};
use perennial_core_store::broker::outbox::{
    decode_caller_command_payload, ensure_app_outbox_schema, outbox_send_row, AppOutbox,
    CallerBatchOutcome, CallerCommandKind, CallerSendOutcome, HeldCallOrigin,
};
use perennial_core_store::broker::pools::{
    open_pools_for_test_url, session_core_pool_for_test_url,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendBatch, TaskSendDue,
    TaskSendItem,
};
use perennial_core_store::history::rerun::caller::OwnTransaction;
use perennial_core_store::history::rerun::{
    CallerRerunOutcome, CallerResult, CallerStatement, CallerTransaction, TaskRerunRequest,
};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::TestDatabase;

fn perennial() -> CallerDatabase {
    CallerDatabase::Engine
}

pub(super) fn name() -> AppDatabaseName {
    AppDatabaseName::parse("billing").expect("an app database name")
}

pub(super) fn config() -> PrepareSendConfig<'static> {
    PrepareSendConfig::default()
}

pub(super) fn item(fixture: &TaskSendFixture, task: &str, input: &[u8]) -> TaskSendItem {
    let mut item = TaskSendItem::new(task, fixture.period_14d_class, input.to_vec());
    item.max_attempts = 2;
    item
}

pub(super) async fn connected(fixture: &TaskSendFixture) -> Connected {
    Connected::for_test_url(fixture.pool.url()).await
}

pub(super) async fn count_runs(fixture: &TaskSendFixture, id: Uuid) -> i64 {
    sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs WHERE id = $1")
        .bind(id)
        .fetch_one(&fixture.pool)
        .await
        .expect("count the task runs of an id")
}

/// The columns of a written run and its queue entry that do not depend on its
/// id or on the clock: what two adapters must write alike.
async fn fingerprint(fixture: &TaskSendFixture, id: Uuid) -> String {
    sql::query_scalar(
        "SELECT t.priority::text || '|' || t.max_attempts::text || '|' || \
                t.retention_class_id::text || '|' || t.route_id::text || '|' || \
                t.origin::text || '|' || q.state::text || '|' || \
                coalesce(q.run_limit_id::text, '-') || '|' || encode(t.input, 'hex') \
         FROM perennial.perennial_task_runs t \
         JOIN perennial.perennial_attempt_queue q ON q.task_run_id = t.id \
         WHERE t.id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await
    .expect("read the fingerprint of a run")
}

fn refused_kind<T: std::fmt::Debug>(result: Result<T, Refusal>) -> RefusalKind {
    result.expect_err("the call is refused").kind
}

#[tokio::test]
async fn an_unkeyed_send_is_written_inline_and_commits_and_rolls_back_with_the_caller() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    for commit in [true, false] {
        let send = SendTask::prepare(&item(&fixture, "plain_task", b"{\"a\":1}"), &config())
            .expect("prepares");
        let id = send.task_run_id().uuid();
        let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
        let outcome = dispatch_caller(
            &on,
            SendTaskInCaller::new(send, name()),
            &mut caller,
            &FaultSeam::Production,
        )
        .await
        .expect("the send is written in the caller's transaction");
        assert!(matches!(
            outcome,
            CallerSendAnswer::Engine(CallerSendOutcome::Written { .. })
        ));
        assert_eq!(
            count_runs(&fixture, id).await,
            0,
            "the caller has not committed"
        );
        match commit {
            true => caller.commit().await,
            false => caller.rollback().await,
        }
        assert_eq!(count_runs(&fixture, id).await, i64::from(commit));
    }
}

/// A class that is kept for ever takes no inline send before its partitions
/// exist. The refusal is the one of a Perennial database fault in the caller's
/// transaction. It comes before a write, so the transaction itself still works.
#[tokio::test]
async fn an_inline_send_before_the_partitions_of_its_class_exist_is_refused_as_not_open() {
    let fixture = TaskSendFixture::new().await;
    let class = fixture.forever_class;
    sql::query(&format!(
        "DROP TABLE perennial.perennial_task_runs_c{class}"
    ))
    .execute(&fixture.pool)
    .await
    .expect("drop a partition of the class");
    let on = connected(&fixture).await;
    let mut kept = item(&fixture, "plain_task", b"{\"a\":1}");
    kept.retention_class_id = class;
    let send = SendTask::prepare(&kept, &config()).expect("prepares");
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;

    let refused = dispatch_caller(
        &on,
        SendTaskInCaller::new(send, name()),
        &mut caller,
        &FaultSeam::Production,
    )
    .await;
    assert_eq!(
        refused_kind(refused),
        RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::Transient(TransientCode::IdRangeNotOpen),
        }
    );

    let other = SendTask::prepare(&item(&fixture, "plain_task", b"{\"a\":1}"), &config())
        .expect("prepares");
    let id = other.task_run_id().uuid();
    let written = dispatch_caller(
        &on,
        SendTaskInCaller::new(other, name()),
        &mut caller,
        &FaultSeam::Production,
    )
    .await;
    assert!(written.is_ok(), "the transaction goes on: {written:?}");
    caller.commit().await;
    assert_eq!(count_runs(&fixture, id).await, 1);
}

#[tokio::test]
async fn an_inline_send_of_a_limited_task_waits_in_state_7_and_takes_no_limit_lock() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let mut limited = item(&fixture, "wait_whole_task", b"{}");
    limited.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_whole"));
    let send = SendTask::prepare(&limited, &config()).expect("prepares");
    let id = send.task_run_id().uuid();
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    dispatch_caller(
        &on,
        SendTaskInCaller::new(send, name()),
        &mut caller,
        &FaultSeam::Production,
    )
    .await
    .expect("the limited send is written");
    caller.commit().await;
    let state: i16 = sql::query_scalar(
        "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await
    .expect("read the queue state");
    assert_eq!(state, 7);
}

/// The notices of a run that a worker arrives at its limit, owed in `caller`'s
/// open transaction.
async fn owed_arrivals(caller: &TestCallerTransaction) -> i64 {
    caller
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox \
             WHERE channel = $1 AND payload = $2",
            &[&WAITING_RUNS_NOTICE_CHANNEL, &RUN_TO_ARRIVE_NOTICE_PAYLOAD],
        )
        .await
        .expect("read the owed notices")
        .get(0)
}

#[tokio::test]
async fn an_inline_send_owes_the_notice_of_its_arrival_when_its_run_is_limited() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let limited = |due: TaskSendDue| {
        let mut limited = item(&fixture, "wait_whole_task", b"{}");
        limited.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_whole"));
        limited.due = due;
        limited
    };
    let later = TaskSendDue::AfterDelay(std::time::Duration::from_secs(3_600));
    for (sent, arrivals) in [
        (limited(TaskSendDue::Immediate), 1),
        (limited(later), 1),
        (item(&fixture, "plain_task", b"{}"), 0),
    ] {
        let send = SendTask::prepare(&sent, &config()).expect("prepares");
        let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
        dispatch_caller(
            &on,
            SendTaskInCaller::new(send, name()),
            &mut caller,
            &FaultSeam::Production,
        )
        .await
        .expect("the send is written");
        assert_eq!(owed_arrivals(&caller).await, arrivals, "{:?}", sent.due);
        caller.rollback().await;
    }
}

/// A prepared batch of 1,000 plain sends whose inputs carry `tag`.
fn thousand(fixture: &TaskSendFixture, tag: u32) -> SendTaskBatch {
    let items: Vec<TaskSendItem> = (0..1000)
        .map(|n| {
            item(
                fixture,
                "plain_task",
                format!("{{\"{tag}\":{n}}}").as_bytes(),
            )
        })
        .collect();
    SendTaskBatch::prepare(&TaskSendBatch::new(items), &config()).expect("prepares")
}

fn ids_of(batch: &SendTaskBatch) -> Vec<Uuid> {
    batch
        .prepared()
        .items
        .iter()
        .map(|i| i.task_run_id)
        .collect()
}

/// Writes `batch` through the core's own transaction and commits it.
async fn write_through_own_transaction(
    fixture: &TaskSendFixture,
    on: &Connected,
    batch: SendTaskBatch,
) -> CallerBatchAnswer {
    let pool = session_core_pool_for_test_url(fixture.pool.url(), 2);
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout_batch(
        &pool,
        &perennial_core_store::broker::enqueue_task::LOAD_QUEUES_BY_NAME,
        deadline,
    )
    .await
    .expect("checkout");
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let answer = {
        let mut own = OwnTransaction::new(&mut transaction, deadline);
        dispatch_caller(
            on,
            SendTaskBatchInCaller::new(batch, name()),
            &mut own,
            &FaultSeam::Production,
        )
        .await
        .expect("the batch is written through the core's own transaction")
    };
    transaction
        .commit(deadline)
        .await
        .expect("commit the own transaction");
    answer
}

#[tokio::test]
async fn a_batch_of_1000_items_is_written_inline_through_both_adapters_with_the_same_rows() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let (driver_batch, own_batch) = (thousand(&fixture, 1), thousand(&fixture, 1));
    let (driver_ids, own_ids) = (ids_of(&driver_batch), ids_of(&own_batch));

    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    let answer = dispatch_caller(
        &on,
        SendTaskBatchInCaller::new(driver_batch, name()),
        &mut caller,
        &FaultSeam::Production,
    )
    .await
    .expect("the batch is written through the driver adapter");
    assert!(matches!(
        answer,
        CallerBatchAnswer::Engine(CallerBatchOutcome::Written { .. })
    ));
    caller.commit().await;
    let answer = write_through_own_transaction(&fixture, &on, own_batch).await;
    assert!(matches!(
        answer,
        CallerBatchAnswer::Engine(CallerBatchOutcome::Written { .. })
    ));

    for (driver_id, own_id) in driver_ids.iter().zip(&own_ids) {
        assert_eq!(count_runs(&fixture, *driver_id).await, 1);
        assert_eq!(count_runs(&fixture, *own_id).await, 1);
    }
    for index in [0, 999] {
        assert_eq!(
            fingerprint(&fixture, driver_ids[index]).await,
            fingerprint(&fixture, own_ids[index]).await
        );
    }
}

#[tokio::test]
async fn a_keyed_send_is_held_for_the_relay_and_writes_no_run_inline() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let mut keyed = item(&fixture, "plain_task", b"{\"k\":1}");
    keyed.once = Some(SendOnce::new("held-key", 60).expect("a key"));
    let send = SendTask::prepare(&keyed, &config()).expect("prepares");
    let id = send.task_run_id().uuid();
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    let outcome = dispatch_caller(
        &on,
        SendTaskInCaller::new(send, name()),
        &mut caller,
        &FaultSeam::Production,
    )
    .await
    .expect("the keyed send is held");
    assert!(matches!(
        outcome,
        CallerSendAnswer::Engine(CallerSendOutcome::Deferred { .. })
    ));
    caller.commit().await;
    assert_eq!(count_runs(&fixture, id).await, 0);
    let held: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_caller_commands WHERE command_id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await
    .expect("count the held commands");
    assert_eq!(held, 1);
}

#[tokio::test]
async fn a_send_in_the_outbox_of_a_separate_app_database_is_queued_there() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let app_db = TestDatabase::create_empty().await;
    let app_pool = session_core_pool_for_test_url(app_db.url(), 4);
    let outbox_name = AppDatabaseName::parse("billing_app").expect("a name");
    let outbox = AppOutbox::in_public_schema_without_notice(outbox_name);
    ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    let send = SendTask::prepare(&item(&fixture, "plain_task", b"{\"o\":1}"), &config())
        .expect("prepares");
    let id = send.task_run_id().uuid();
    let row = outbox_send_row(&outbox, send.prepared(), OutboxRetention::Days(14)).expect("a row");
    let mut caller = TestCallerTransaction::begin(app_db.url()).await;
    let outcome = dispatch_caller(
        &on,
        SendTaskInCaller::new_outbox(row, name()),
        &mut caller,
        &FaultSeam::Production,
    )
    .await
    .expect("the send is queued");
    assert!(matches!(outcome, CallerSendAnswer::Queued { .. }));
    caller.commit().await;
    let app_test_pool = sql::TestPoolOptions::new()
        .max_connections(2)
        .connect(app_db.url())
        .await
        .expect("connect the app database");
    let queued: i64 =
        sql::query_scalar("SELECT count(*) FROM perennial_app_outbox WHERE command_id = $1")
            .bind(id)
            .fetch_one(&app_test_pool)
            .await
            .expect("count the queued calls");
    assert_eq!(queued, 1);
    let stored: Vec<u8> =
        sql::query_scalar("SELECT payload FROM perennial_app_outbox WHERE command_id = $1")
            .bind(id)
            .fetch_one(&app_test_pool)
            .await
            .expect("the stored payload");
    assert_eq!(
        decode_outbox_task_send(&stored)
            .expect("the names decoder reads the row")
            .task_run_id,
        id
    );
    assert!(
        decode_caller_command_payload(CallerCommandKind::TaskSend, &stored).is_err(),
        "the held decoder refuses an outbox row"
    );
    assert_eq!(count_runs(&fixture, id).await, 0);
}

/// A caller transaction that fails the statement `failing` with SQLSTATE
/// `40001` and passes the others through.
struct FailsOn {
    inner: TestCallerTransaction,
    failing: &'static str,
}

#[derive(Debug, thiserror::Error)]
#[error("injected serialization failure")]
struct Injected;

impl CallerTransaction for FailsOn {
    type Error = Injected;

    async fn run(&mut self, statement: &CallerStatement) -> Result<CallerResult, Injected> {
        match statement.name() == self.failing {
            true => Err(Injected),
            false => self.inner.run(statement).await.map_err(|_| Injected),
        }
    }

    fn sql_state(_error: &Injected) -> SqlStateOf {
        SqlStateOf::Database(SqlStateCode::parse("40001").expect("a SQLSTATE"))
    }
}

/// On each way of a send of one item: the one call writes it, or the statements do when the send
/// names a priority that its route never had.
#[tokio::test]
async fn a_statement_that_fails_with_40001_answers_caller_transaction_failed_and_leaves_the_transaction_open(
) {
    let fixture = TaskSendFixture::new().await;
    let by_the_one_call = item(&fixture, "plain_task", b"{}");
    let mut by_the_statements = by_the_one_call.clone();
    by_the_statements.priority = 77;
    for (item, failing) in [
        (by_the_one_call, "enqueue_send_one_item_by_function"),
        (
            by_the_statements,
            "enqueue_caller_insert_task_runs_queue_and_feed",
        ),
    ] {
        assert_a_statement_with_40001_leaves_the_transaction_open(&fixture, &item, failing).await;
    }
}

async fn assert_a_statement_with_40001_leaves_the_transaction_open(
    fixture: &TaskSendFixture,
    item: &TaskSendItem,
    failing: &'static str,
) {
    let on = connected(fixture).await;
    let read = fixture.plain_task.clone();
    let send = SendTask::prepare_read(item, &config(), read).expect("prepares");
    let mut caller = FailsOn {
        inner: TestCallerTransaction::begin(fixture.pool.url()).await,
        failing,
    };
    let kind = refused_kind(
        dispatch_caller(
            &on,
            SendTaskInCaller::new(send, name()),
            &mut caller,
            &FaultSeam::Production,
        )
        .await,
    );
    assert_eq!(
        kind,
        RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::Transient(TransientCode::DatabaseTransactionConflict)
        },
        "{failing}"
    );
    // The core neither committed nor rolled back: the caller's transaction is open and usable.
    let still_open: i64 = caller
        .inner
        .client()
        .query_one("SELECT 1::bigint", &[])
        .await
        .expect("the caller's connection still runs statements")
        .get(0);
    assert_eq!(still_open, 1);
    let status: String = caller
        .inner
        .client()
        .query_one(
            "SELECT CASE WHEN now() = statement_timestamp() THEN 'x' ELSE 'in-transaction' END",
            &[],
        )
        .await
        .expect("the transaction answers")
        .get(0);
    assert_eq!(status, "in-transaction");
    caller.inner.rollback().await;
}

#[tokio::test]
async fn a_send_of_an_unregistered_task_in_the_callers_transaction_is_refused_before_its_statements(
) {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let send =
        SendTask::prepare(&item(&fixture, "no_such_task", b"{}"), &config()).expect("prepares");
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    let kind = refused_kind(
        dispatch_caller(
            &on,
            SendTaskInCaller::new(send, name()),
            &mut caller,
            &FaultSeam::Production,
        )
        .await,
    );
    assert_eq!(kind, RefusalKind::Deploy(DeployCode::TaskNotRegistered));
    caller.rollback().await;
}

#[tokio::test]
async fn an_unreachable_database_before_the_callers_statements_is_caller_transaction_failed_not_transient(
) {
    let fixture = TaskSendFixture::new().await;
    let unreachable = Connected::new(
        ConnectedScope::WakeUpChild {
            pools: open_pools_for_test_url(
                "postgresql://postgres@127.0.0.1:1/perennial_p4_c2a_unused",
            ),
            log: StatementLog::Off,
        },
        Arc::new(NoValueCodec),
    );
    let send =
        SendTask::prepare(&item(&fixture, "plain_task", b"{}"), &config()).expect("prepares");
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    let kind = refused_kind(
        dispatch_caller(
            &unreachable,
            SendTaskInCaller::new(send, name()),
            &mut caller,
            &FaultSeam::Production,
        )
        .await,
    );
    assert!(
        matches!(
            kind,
            RefusalKind::CallerTransactionFailed {
                cause: CallerStatementCause::Transient(
                    TransientCode::DatabaseUnreachable | TransientCode::DatabasePoolWaitTimedOut
                )
            }
        ),
        "got {kind:?}"
    );
    let untouched: i64 = caller
        .client()
        .query_one("SELECT 1::bigint", &[])
        .await
        .expect("the caller's transaction is untouched")
        .get(0);
    assert_eq!(untouched, 1);
    caller.rollback().await;
}

async fn failed_source(fixture: &TaskSendFixture) -> Uuid {
    sql::query(
        "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
         VALUES (9101, 'CUSTOM_FAIL') ON CONFLICT (code) DO NOTHING",
    )
    .execute(&fixture.pool)
    .await
    .expect("seed an error code");
    let prepared =
        prepare_task_send(&item(fixture, "plain_task", b"{\"s\":1}"), &config()).expect("prepares");
    let id = match send_task(
        &fixture.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("the source sends")
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let generation: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(id)
    .bind(fixture.ids.worker_id)
    .fetch_one(&fixture.pool)
    .await
    .expect("begin the attempt");
    let _status: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 2::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint, p_error_code => 'CUSTOM_FAIL', \
             p_error_message => 'boom')",
    )
    .bind(id)
    .bind(fixture.period_14d_class)
    .bind(fixture.ids.worker_id)
    .bind(generation)
    .fetch_one(&fixture.pool)
    .await
    .expect("end the attempt as failed");
    id
}

#[tokio::test]
async fn a_rerun_in_the_callers_transaction_writes_the_new_run_inline_with_its_lineage() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let source = failed_source(&fixture).await;
    let rerun = RerunTaskRun::prepare(
        TaskRerunRequest::new(source, fixture.period_14d_class, "retry"),
        "billing_task".to_owned(),
    )
    .expect("prepares");
    let new_id = rerun.new_run().uuid();
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    let outcome = dispatch_caller(
        &on,
        RerunTaskRunInCaller::new(rerun, perennial(), name()),
        &mut caller,
        &FaultSeam::Production,
    )
    .await
    .expect("the rerun is written");
    assert!(matches!(
        outcome,
        CallerRerunAnswer::Engine(CallerRerunOutcome::Written { .. })
    ));
    caller.commit().await;
    let origin: i16 =
        sql::query_scalar("SELECT origin FROM perennial.perennial_task_runs WHERE id = $1")
            .bind(new_id)
            .fetch_one(&fixture.pool)
            .await
            .expect("read the origin");
    assert_eq!(origin, 3);
}

#[tokio::test]
async fn a_rerun_in_a_database_step_carries_its_parent_run_and_step() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let source = failed_source(&fixture).await;
    let rerun = RerunTaskRun::prepare(
        TaskRerunRequest::new(source, fixture.period_14d_class, "retry step"),
        "billing_task".to_owned(),
    )
    .expect("prepares");
    let new_id = rerun.new_run().uuid();
    let parent = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0abc);
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    let outcome = dispatch_caller(
        &on,
        RerunTaskRunInCaller::new(rerun, perennial(), name())
            .with_origin(HeldCallOrigin::database_step(parent, 7)),
        &mut caller,
        &FaultSeam::Production,
    )
    .await
    .expect("the rerun is written");
    assert!(matches!(
        outcome,
        CallerRerunAnswer::Engine(CallerRerunOutcome::Written { .. })
    ));
    caller.commit().await;
    let row = sql::query(
        "SELECT origin, sent_by_workflow_run_id, sent_by_step_seq \
         FROM perennial.perennial_task_runs WHERE id = $1",
    )
    .bind(new_id)
    .fetch_one(&fixture.pool)
    .await
    .expect("read the rerun lineage");
    let origin: i16 = row.get("origin");
    let sent_by: Option<Uuid> = row.get("sent_by_workflow_run_id");
    let step: Option<i32> = row.get("sent_by_step_seq");
    assert_eq!((origin, sent_by, step), (3, Some(parent), Some(7)));
}

#[tokio::test]
async fn a_rerun_of_a_run_that_has_not_ended_is_refused_in_the_callers_transaction() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let prepared = prepare_task_send(&item(&fixture, "plain_task", b"{}"), &config()).expect("p");
    send_task(
        &fixture.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("sends");
    let rerun = RerunTaskRun::prepare(
        TaskRerunRequest::new(prepared.task_run_id, fixture.period_14d_class, "early"),
        "billing_task".to_owned(),
    )
    .expect("prepares");
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    let kind = refused_kind(
        dispatch_caller(
            &on,
            RerunTaskRunInCaller::new(rerun, perennial(), name()),
            &mut caller,
            &FaultSeam::Production,
        )
        .await,
    );
    assert_eq!(kind, RefusalKind::RerunRefusedSourceNotEnded);
    caller.rollback().await;
}

#[test]
fn every_caller_refusal_set_holds_the_transient_codes_of_the_prelude_and_the_statement_failure() {
    for set in [
        refusals::SEND_IN_CALLER_REFUSALS,
        refusals::SEND_BATCH_IN_CALLER_REFUSALS,
        refusals::RERUN_TASK_IN_CALLER_REFUSALS,
    ] {
        assert!(set.contains(&perennial_core_model::refusal::RefusalCode::DatabaseUnreachable));
        assert!(set.contains(&perennial_core_model::refusal::RefusalCode::CallerTransactionFailed));
        assert!(set.contains(&perennial_core_model::refusal::RefusalCode::SendsAndStartsTurnedOff));
    }
}

/// A call of another app database and a call whose storage is not the storage
/// of its `call_answer` path answer two codes. The three causes that were one
/// stored-record defect are three defect causes.
#[test]
fn each_cause_of_a_refused_outbox_call_answers_its_own_code_or_defect() {
    use crate::client_calls::refusal_of::RefusalOf;
    use crate::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
    use perennial_core_model::catalog::InvalidCallCode;
    use perennial_core_model::refusal::{
        CallField, ContractDefect, DefectCause, Failure, StoredWhat,
    };
    use perennial_core_store::broker::outbox::{DeferredCallStorage, OutboxError};

    let site = CallSite {
        call: CallName::Send,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::ReadOnly,
    };
    let invalid = |error: OutboxError| match error.failure(&site) {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("a defect, not a refusal: {defect:?}"),
    };
    let cause = |error: OutboxError| match error.failure(&site) {
        Failure::Defect(defect) => defect.cause,
        Failure::Refused { kind, .. } => panic!("a refusal, not a defect: {kind:?}"),
    };
    assert_eq!(
        invalid(OutboxError::CallOfAnotherDatabase {
            expected: name(),
            actual: name(),
        }),
        RefusalKind::InvalidCall {
            code: InvalidCallCode::CallOfAnotherDatabase,
            field: CallField::Call
        }
    );
    assert_eq!(
        invalid(OutboxError::CallStorageMismatch {
            expected: DeferredCallStorage::SameDbInline,
            actual: DeferredCallStorage::SameDbHeld,
        }),
        RefusalKind::InvalidCall {
            code: InvalidCallCode::CallStorageMismatch,
            field: CallField::Call
        }
    );
    assert_eq!(
        cause(OutboxError::MalformedPayload { reason: "x" }),
        DefectCause::ContractBroken {
            what: ContractDefect::HeldCommandPayloadMalformed
        }
    );
    assert_eq!(
        cause(OutboxError::CorruptCommandRecord {
            reason: "x".to_owned()
        }),
        DefectCause::StoredValueCorrupt {
            what: StoredWhat::CommandRecord
        }
    );
    assert_eq!(
        cause(OutboxError::AnswerDetailOverMaximum {
            actual_bytes: 2,
            limit_bytes: 1
        }),
        DefectCause::ContractBroken {
            what: ContractDefect::AnswerDetailOverMaximum
        }
    );
}
