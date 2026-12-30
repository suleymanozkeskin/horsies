//! The tests of `broker::outbox::caller_timing_tests` that use the layer worker.

use crate::worker::relay::relay_same_db_commands;
use chrono::{DateTime, Duration, Utc};
use perennial_core_db::db::IsolationLevel;
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_durable::durable_test_support::outbox_caller_timing::{
    database_time, harness, hold_start, key, main_database, send_of, start_of, TEST_CHECKOUT,
};
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::SendMode;
use perennial_core_store::broker::outbox::send_in_caller_tx;
use perennial_core_store::history::enqueue::TaskSendDue;
use perennial_core_store::history::identity::uuid7::mint_task_id;
use perennial_core_store::workflow_engine::start::{WorkflowStartDeadline, WorkflowStartDue};
use uuid::Uuid;

/// Every clock read of the database is this many hours ahead from now on, as the
/// relay reads it after no worker ran for so long.
const RELAY_IS_LATE_HOURS: i64 = 2;

async fn let_the_relay_be_late(h: &GraphTestHarness) {
    h.db.client()
        .batch_execute(&format!(
            "CREATE OR REPLACE FUNCTION perennial.perennial_now() RETURNS timestamptz \
             LANGUAGE sql STABLE PARALLEL SAFE \
             AS 'SELECT now() + interval ''{RELAY_IS_LATE_HOURS} hours'''; \
             CREATE OR REPLACE FUNCTION perennial.perennial_clock_timestamp() RETURNS timestamptz \
             LANGUAGE sql VOLATILE PARALLEL SAFE \
             AS 'SELECT clock_timestamp() + interval ''{RELAY_IS_LATE_HOURS} hours'''"
        ))
        .await
        .expect("move the clock of the database");
}

/// A keyed send with the delay `delay` and a keyed start with the delay `delay`
/// and a deadline of the same length after it, held in one committed transaction.
async fn hold_delayed_calls(h: &GraphTestHarness, delay: std::time::Duration) -> (Uuid, Uuid) {
    let mut send = send_of(h, mint_task_id().expect("an id"), Some(key()));
    send.due = TaskSendDue::AfterDelay(delay);
    let mut start = start_of(h, mint_task_id().expect("an id"), Some(key()));
    start.due = WorkflowStartDue::AfterDelay(delay);
    start.deadline = WorkflowStartDeadline::AfterDue(delay);
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let (log, main) = (StatementLog::Off, main_database());
    let _held = send_in_caller_tx(&mut tx, log, main, &send, SendMode::Fresh, deadline)
        .await
        .expect("the held send");
    assert_eq!(hold_start(&mut tx, &start, deadline).await, Ok(()));
    tx.commit(deadline).await.expect("commit the caller");
    (send.task_run_id, start.workflow_run_id)
}

async fn relay_both(h: &GraphTestHarness) {
    let report = relay_same_db_commands(&h.pool, StatementLog::Off, None, None, RELAY_BATCH)
        .await
        .expect("the relay pass");
    assert_eq!(report.applied, 2, "{report:?}");
}

async fn time_of_run(h: &GraphTestHarness, read: &str, run: Uuid) -> DateTime<Utc> {
    let row = h.db.client().query_one(read, &[&run]).await;
    row.expect("read the time of the run").get(0)
}

const DUE_OF_SEND: &str =
    "SELECT due_at FROM perennial.perennial_attempt_queue WHERE task_run_id = $1";

const DUE_OF_START: &str =
    "SELECT due_at FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1";

/// A reminder in three hours was held for two hours: it comes three hours after
/// the call, and not five.
#[tokio::test]
async fn a_delay_of_a_held_call_counts_from_the_call_and_not_from_its_late_relay() {
    let h = harness().await;
    let delay = std::time::Duration::from_secs(3 * 3_600);
    let length = Duration::from_std(delay).expect("a length");
    let before = database_time(&h).await - Duration::seconds(1);
    let (sent, started) = hold_delayed_calls(&h, delay).await;
    let after = database_time(&h).await + Duration::seconds(1);
    let_the_relay_be_late(&h).await;
    relay_both(&h).await;

    let deadline_of_start = "SELECT deadline FROM perennial.perennial_workflow_runs WHERE id = $1";
    for (name, read, run, from_call) in [
        ("the send", DUE_OF_SEND, sent, length),
        ("the start", DUE_OF_START, started, length),
        ("the deadline", deadline_of_start, started, length * 2),
    ] {
        let stored = time_of_run(&h, read, run).await;
        assert!(
            before + from_call <= stored && stored <= after + from_call,
            "{name}: {stored} for a call between {before} and {after}"
        );
    }
    h.teardown().await;
}

/// The delay of the calls passed while nothing relayed them: both are due at once.
#[tokio::test]
async fn a_held_call_whose_delay_passed_before_its_relay_is_due_at_once() {
    let h = harness().await;
    let delay = std::time::Duration::from_secs(90 * 60);
    let (sent, started) = hold_delayed_calls(&h, delay).await;
    let_the_relay_be_late(&h).await;
    relay_both(&h).await;

    let relayed_at = database_time(&h).await + Duration::hours(RELAY_IS_LATE_HOURS);
    for (name, read, run) in [
        ("the send", DUE_OF_SEND, sent),
        ("the start", DUE_OF_START, started),
    ] {
        let due_at = time_of_run(&h, read, run).await;
        assert!(due_at <= relayed_at, "{name}: {due_at} after {relayed_at}");
    }
    h.teardown().await;
}
