//! Tests of a task send that fails: the error hides the input, a closed
//! pooled connection is retryable, and the trace carrier is stored.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use uuid::Uuid;

use crate::broker::claims::{
    claim_attempts, read_task_run_inputs, ClaimAttemptsRequest, ClaimRouteInput,
    SkippedTaskNameIds, TaskRunInputKey,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode, SendTaskError,
};
use crate::broker::pools::session_core_pool_for_test_url_with_timeout;
use crate::history::enqueue::{
    prepare_task_send, PrepareSendConfig, SendValidationError, TaskSendItem, TaskSendTrace,
};
use crate::test_support::fault_proxy::TaskFaultProxy;
use crate::test_support::registries::registration_of;
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_db::db::CorePool;
use perennial_core_model::core::task::execution::ExecutionMode;

/// A marker that is part of an input value and of no error text.
const INPUT_MARKER: &str = "input-marker-8c1f3a";

/// The pool connections of a proxied pool.
const PROXIED_CONNECTIONS: u32 = 1;

/// How long a call through the proxy lasts at most, in seconds.
const PROXIED_CALL_BOUND_SECONDS: u32 = 5;

/// The polls that a test makes for a state of the server.
const STATE_POLL_LIMIT: usize = 100;

/// The time between two polls.
const STATE_POLL_INTERVAL: Duration = Duration::from_millis(50);

fn item_with_input(fx: &TaskSendFixture, input: &str) -> TaskSendItem {
    TaskSendItem::new("plain_task", fx.period_14d_class, input.as_bytes().to_vec())
}

async fn send_item_on(
    pool: &CorePool,
    item: &TaskSendItem,
) -> Result<SendItemOutcome, SendTaskError> {
    let prepared = prepare_task_send(item, &PrepareSendConfig::default()).expect("prepare send");
    send_task(
        pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .map(|sent| sent.item)
}

async fn task_run_count(fx: &TaskSendFixture) -> i64 {
    sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs")
        .fetch_one(&fx.pool)
        .await
        .expect("count the task runs")
}

/// Cancels the one backend of this database that waits for a lock on the
/// task runs, and returns its pid. Bounded by [`STATE_POLL_LIMIT`] polls.
async fn cancel_the_statement_that_waits_for_the_table(fx: &TaskSendFixture) -> i32 {
    for _poll in 0..STATE_POLL_LIMIT {
        let waiting: Option<i32> = sql::query_scalar(
            "SELECT pid FROM pg_locks \
             WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
               AND relation = 'perennial.perennial_task_runs'::regclass \
               AND NOT granted \
             LIMIT 1",
        )
        .fetch_optional(&fx.pool)
        .await
        .expect("read the lock waits");
        if let Some(pid) = waiting {
            let cancelled: bool = sql::query_scalar("SELECT pg_cancel_backend($1)")
                .bind(pid)
                .fetch_one(&fx.pool)
                .await
                .expect("cancel the waiting statement");
            assert!(cancelled, "backend {pid} was not cancelled");
            return pid;
        }
        tokio::time::sleep(STATE_POLL_INTERVAL).await;
    }
    panic!("no statement waited for the task run table within the poll bound");
}

#[tokio::test]
async fn a_failed_send_names_its_cause_and_holds_no_input_value() {
    let fx = TaskSendFixture::new().await;
    let item = item_with_input(&fx, &format!("{{\"secret\":\"{INPUT_MARKER}\"}}"));
    let mut lock_holder = fx.pool.begin().await.expect("open the lock holder");
    sql::query("LOCK TABLE perennial.perennial_task_runs IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock_holder)
        .await
        .expect("lock the task run table");

    let (sent, _cancelled_pid) = tokio::join!(
        send_item_on(&fx.core, &item),
        cancel_the_statement_that_waits_for_the_table(&fx),
    );
    lock_holder
        .rollback()
        .await
        .expect("release the task run table lock");

    let failure = sent.expect_err("the cancelled statement fails the send");
    let SendTaskError::Broker(cause) = &failure else {
        panic!("expected a failed statement, got {failure:?}");
    };
    assert!(
        cause.is_retryable(),
        "a cancelled statement may clear: {cause}"
    );
    assert!(
        failure.to_string().contains("canceling statement"),
        "the error names its cause: {failure}"
    );
    assert!(
        !format!("{failure:?}").contains(INPUT_MARKER),
        "the error holds a bound input value: {failure:?}"
    );
    assert!(!failure.to_string().contains(INPUT_MARKER));
    assert_eq!(task_run_count(&fx).await, 0, "the failed send wrote no run");
}

#[tokio::test]
async fn a_send_on_a_closed_pooled_connection_is_retryable_and_the_next_send_writes() {
    let fx = TaskSendFixture::new().await;
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let pool = session_core_pool_for_test_url_with_timeout(
        &proxy.proxy_url_for(fx.pool.url()),
        PROXIED_CONNECTIONS,
        PROXIED_CALL_BOUND_SECONDS,
    );
    send_item_on(&pool, &item_with_input(&fx, "{\"value\":5}"))
        .await
        .expect("the first send opens the connection");
    assert_eq!(task_run_count(&fx).await, 1);

    proxy.cut_connections();
    let closed = send_item_on(&pool, &item_with_input(&fx, "{\"value\":6}")).await;
    let failure = closed.expect_err("a send on a closed connection fails");
    assert!(
        matches!(&failure, SendTaskError::Broker(cause) if cause.is_retryable()),
        "the failure is retryable: {failure:?}"
    );
    assert_eq!(
        task_run_count(&fx).await,
        1,
        "the failed send wrote nothing"
    );

    proxy.restore_connections();
    send_item_on(&pool, &item_with_input(&fx, "{\"value\":7}"))
        .await
        .expect("the next send reconnects and writes");
    assert_eq!(task_run_count(&fx).await, 2);
    pool.close();
}

/// The route and queue of the `default` queue in isolated mode.
async fn isolated_route(fx: &TaskSendFixture) -> ClaimRouteInput {
    let queue_id = fx.ids.queues["default"];
    let route_id: i32 = sql::query_scalar(
        "SELECT route_id FROM perennial.perennial_claim_routes \
         WHERE kind = 1 AND queue_id = $1 AND execution_mode = $2",
    )
    .bind(queue_id)
    .bind(ExecutionMode::Isolated.to_db_code())
    .fetch_one(&fx.pool)
    .await
    .expect("resolve the claim route");
    ClaimRouteInput {
        route_id,
        queue_id,
        queue_priority: 50,
        execution_mode: ExecutionMode::Isolated,
    }
}

/// Claims the one waiting task run and reads its stored trace pair at begin.
async fn trace_pair_at_begin(
    fx: &TaskSendFixture,
    task_run_id: Uuid,
) -> (Option<Uuid>, Option<String>) {
    let claimed = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: vec![isolated_route(fx).await],
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(120),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim the task run");
    let attempt = claimed
        .claimed
        .iter()
        .find(|attempt| attempt.task_run_id == task_run_id)
        .expect("the task run is claimed");
    let read = read_task_run_inputs(
        &fx.core,
        StatementLog::Off,
        &[TaskRunInputKey::of_claimed(attempt)],
    )
    .await
    .expect("read the input of the claimed attempt");
    let row = read
        .found
        .get(&task_run_id)
        .expect("the claimed attempt has its row");
    (row.trace_id, row.trace_carrier.clone())
}

#[tokio::test]
async fn a_send_stores_its_checked_carrier_and_the_claim_returns_it_at_begin() {
    let fx = TaskSendFixture::new().await;
    let trace_id = Uuid::from_u128(0x0102_0304_0506_4708_8910_1112_1314_1516);
    let carrier = "{\"traceparent\":\"00-0102-03-01\",\"tracestate\":\"a=1\"}".to_owned();
    let mut traced = item_with_input(&fx, "{}");
    traced.trace = Some(TaskSendTrace {
        trace_id,
        trace_carrier: carrier.clone(),
    });
    let SendItemOutcome::Sent { task_run_id, .. } = send_item_on(&fx.core, &traced)
        .await
        .expect("a traced send")
    else {
        panic!("expected a new run");
    };
    assert_eq!(
        trace_pair_at_begin(&fx, task_run_id).await,
        (Some(trace_id), Some(carrier)),
        "the begin read returns the stored pair"
    );

    let SendItemOutcome::Sent {
        task_run_id: plain_id,
        ..
    } = send_item_on(&fx.core, &item_with_input(&fx, "{}"))
        .await
        .expect("an untraced send")
    else {
        panic!("expected a new run");
    };
    assert_eq!(trace_pair_at_begin(&fx, plain_id).await, (None, None));
}

#[tokio::test]
async fn a_carrier_over_the_bound_is_refused_before_any_row_is_written() {
    let fx = TaskSendFixture::new().await;
    let mut over = item_with_input(&fx, "{}");
    over.trace = Some(TaskSendTrace {
        trace_id: Uuid::from_u128(7),
        trace_carrier: "c".repeat(4097),
    });
    assert!(matches!(
        prepare_task_send(&over, &PrepareSendConfig::default()),
        Err(SendValidationError::TraceCarrierTooLarge {
            actual_bytes: 4097,
            ..
        })
    ));
    assert_eq!(task_run_count(&fx).await, 0, "nothing is written");
}
