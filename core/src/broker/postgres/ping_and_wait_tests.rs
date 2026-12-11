//! Ports of Python `clients/python/tests/unit/test_broker_postgres.py` rows of the result
//! wait: the end of a result wait that its caller drops (with the workflow
//! result wait of `clients/python/tests/unit/test_workflow_handle_async_cleanup.py`).
//!
//! The database tests run on the database of their test runtime
//! (`terminalization_matrix::migrated_pool`), with the broker's listener on
//! the same database under an application name of the test's own, so the
//! listener's backend is the only one with that name.

use std::time::{Duration, Instant};

use uuid::Uuid;

use super::PostgresBroker;
use crate::broker::SendKind;
use crate::core::config::EnqueueRetention;
use crate::test_support::sql::{self, TestListener, TestPool};
use crate::test_support::{migrated_database_url, migrated_pool};
use crate::workflow_engine::query::wait_workflow_end;

/// The polls of [`wait_for_listener_statement`], 20 ms apart: at most 5 s.
const LISTENER_STATEMENT_POLLS: u32 = 250;

/// The pause between two polls of [`wait_for_listener_statement`].
const LISTENER_STATEMENT_POLL_INTERVAL: Duration = Duration::from_millis(20);

/// The LISTEN and UNLISTEN of the result wait's channel, as the listener
/// sends them (a quoted identifier).
const LISTEN_TASK_DONE: &str = "LISTEN \"task_done\"";
const UNLISTEN_TASK_DONE: &str = "UNLISTEN \"task_done\"";

/// The LISTEN and UNLISTEN of the workflow result wait's channel.
const LISTEN_RUN_DONE: &str = "LISTEN \"horsies_run_done\"";
const UNLISTEN_RUN_DONE: &str = "UNLISTEN \"horsies_run_done\"";

/// A broker on the database of this test whose listener connects with
/// `application_name`.
async fn listener_broker(application_name: &str) -> (PostgresBroker, TestPool) {
    let url = migrated_database_url().await;
    let separator = if url.contains('?') { '&' } else { '?' };
    let pool = migrated_pool().await;
    let broker = PostgresBroker::from_test_url_and_session_url(
        pool.url(),
        &format!("{url}{separator}application_name={application_name}"),
        crate::ClientFamily::Rust,
    );
    (broker, pool)
}

/// Whether the last statement of the backend of `application_name` became
/// `statement` within [`LISTENER_STATEMENT_POLLS`] polls.
async fn wait_for_listener_statement(
    pool: &TestPool,
    application_name: &str,
    statement: &str,
) -> bool {
    for _ in 0..LISTENER_STATEMENT_POLLS {
        let last: Option<String> =
            sql::query_scalar("SELECT query FROM pg_stat_activity WHERE application_name = $1")
                .bind(application_name)
                .fetch_optional(pool)
                .await
                .expect("read the listener backend");
        if last.as_deref() == Some(statement) {
            return true;
        }
        tokio::time::sleep(LISTENER_STATEMENT_POLL_INTERVAL).await;
    }
    false
}

/// Python `TestGetRawResultRecordAsync::test_cancellation_still_completes_unsubscribe_cleanup`:
/// a result wait that its caller drops while it waits leaves no LISTEN
/// behind. The drop of the subscription is synchronous, so no second cancel
/// can interrupt it; the listener then UNLISTENs the channel of the wait.
#[tokio::test]
async fn a_result_wait_dropped_while_it_waits_unlistens_its_channel() {
    let application_name = format!("result_wait_drop_{}", Uuid::new_v4().simple());
    let (broker, pool) = listener_broker(&application_name).await;
    let task_id = broker
        .enqueue(
            "result_wait_drop",
            "{}",
            "default",
            100,
            None,
            None,
            None,
            None,
            None,
            None,
            crate::SendKey::Unkeyed,
            EnqueueRetention::Forever,
            None,
            SendKind::First,
        )
        .await
        .expect("enqueue a task that stays PENDING");
    let mut wait = Box::pin(broker.get_raw_result_record(task_id, Some(Duration::from_secs(60))));

    let listened = tokio::select! {
        _ended = &mut wait => panic!("the wait for a PENDING task ended before its limit"),
        listened = wait_for_listener_statement(&pool, &application_name, LISTEN_TASK_DONE) => listened,
    };
    assert!(listened, "the wait subscribed on task_done");
    drop(wait);

    assert!(
        wait_for_listener_statement(&pool, &application_name, UNLISTEN_TASK_DONE).await,
        "the dropped wait left its LISTEN behind"
    );
}

/// Python `clients/python/tests/unit/test_workflow_handle_async_cleanup.py::TestWorkflowHandleAsyncCleanup::test_get_async_cancellation_still_completes_unsubscribe`:
/// a workflow result wait (`wait_workflow_end`, the wait of
/// `WorkflowHandle.get`) that its caller drops while it waits leaves no
/// LISTEN behind. The drop of its subscription is synchronous, so no second
/// cancel can interrupt it; the listener then UNLISTENs `horsies_run_done`.
#[tokio::test]
async fn a_workflow_wait_dropped_while_it_waits_unlistens_its_channel() {
    let application_name = format!("workflow_wait_drop_{}", Uuid::new_v4().simple());
    let (broker, pool) = listener_broker(&application_name).await;
    let workflow_id = Uuid::new_v4();
    sql::query(
        "INSERT INTO horsies_runs (
             id, name, status, on_error, definition_key, depth,
             root_run_id, sent_at, created_at, started_at, updated_at, form, build_stage
         ) VALUES ($1, 'workflow_wait_drop', 'ACTIVE', 'fail', $2, 0, $1,
                   NOW(), NOW(), NOW(), NOW(), 'GRAPH', 'BUILT')",
    )
    .bind(workflow_id)
    .bind(format!("test.workflow-wait-drop.{workflow_id}"))
    .execute(&pool)
    .await
    .expect("seed a RUNNING workflow");
    let mut wait = Box::pin(wait_workflow_end(
        &broker,
        workflow_id,
        Some(Duration::from_secs(60)),
    ));

    let listened = tokio::select! {
        _ended = &mut wait => panic!("the wait for a RUNNING workflow ended before its limit"),
        listened = wait_for_listener_statement(&pool, &application_name, LISTEN_RUN_DONE) => listened,
    };
    assert!(listened, "the wait subscribed on horsies_run_done");
    drop(wait);

    let unlistened = wait_for_listener_statement(&pool, &application_name, UNLISTEN_RUN_DONE).await;
    sql::query("DELETE FROM horsies_runs WHERE id = $1")
        .bind(workflow_id)
        .execute(&pool)
        .await
        .expect("delete the workflow");
    assert!(unlistened, "the dropped wait left its LISTEN behind");
}
