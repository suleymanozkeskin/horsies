//! Races of two transactions that register an error code at its first use:
//! two new codes at once, which compute the same id, and one new code twice.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::Client;

use super::harness::{wait_until_blocked_by, LockWait};
use super::support::{checkout_statement, pid_in, signals_fixture, GRAPH};
use perennial_core_db::db::IsolationLevel;
use perennial_core_durable::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use perennial_core_durable::durable::lookup_engine_error_code_id_in;
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::error::BrokerError;

/// Registers `first` in a transaction that commits when the registration of
/// `second` in another transaction waits for it. Returns the id of `first`
/// and the answer for `second`, whose transaction commits when it has an id.
async fn register_beside(
    h: &GraphTestHarness,
    first: &'static str,
    second: &'static str,
) -> (i32, Result<i32, BrokerError>) {
    let observer = h.db.connect().await;
    let deadline = h.pool.caller_work_deadline();
    let mut first_conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut first_tx = first_conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the first");
    let first_pid = pid_in(&mut first_tx, deadline).await;
    let first_id =
        lookup_engine_error_code_id_in(&mut first_tx, StatementLog::Off, first, deadline)
            .await
            .expect("the first code has an id");
    let mut second_conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut second_tx = second_conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the second");
    let (second_id, ()) = tokio::join!(
        lookup_engine_error_code_id_in(&mut second_tx, StatementLog::Off, second, deadline),
        async {
            let _waits = wait_until_blocked_by(&observer, first_pid, LockWait::Row).await;
            first_tx.commit(deadline).await.expect("commit the first");
        }
    );
    if second_id.is_ok() {
        second_tx.commit(deadline).await.expect("commit the second");
    }
    (first_id, second_id)
}

/// The ids of the rows of `code`.
async fn stored_ids(observer: &Client, code: &str) -> Vec<i32> {
    observer
        .query(
            "SELECT error_code_id FROM perennial.perennial_error_codes WHERE code = $1",
            &[&code],
        )
        .await
        .expect("read the ids of a code")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

#[tokio::test]
async fn two_new_codes_at_once_get_an_id_each() {
    let h = signals_fixture().await;
    let (first, second) = register_beside(&h, "RACE_CODE_ONE", "RACE_CODE_TWO").await;
    assert!(
        matches!(second, Ok(second) if second != first),
        "the second code gets an id of its own: {second:?}"
    );
    let observer = h.db.connect().await;
    assert_eq!(stored_ids(&observer, "RACE_CODE_ONE").await, [first]);
    assert_eq!(
        Some(stored_ids(&observer, "RACE_CODE_TWO").await),
        second.ok().map(|id| vec![id])
    );
    h.teardown().await;
}

#[tokio::test]
async fn one_new_code_that_two_transactions_register_at_once_has_one_id() {
    let h = signals_fixture().await;
    let (first, second) = register_beside(&h, "RACE_CODE", "RACE_CODE").await;
    assert!(
        matches!(second, Ok(second) if second == first),
        "the second transaction reads the id of the first: {second:?}"
    );
    let observer = h.db.connect().await;
    assert_eq!(stored_ids(&observer, "RACE_CODE").await, [first]);
    h.teardown().await;
}

/// The timeout of a graph's signal wait writes a code that the database does not hold
/// yet, while another transaction registers another new code: both compute the same id.
#[tokio::test]
async fn a_graph_wake_up_that_writes_a_new_code_beside_another_one_ends_its_step() {
    let h = signals_fixture().await;
    h.install_test_clock().await;
    let timed_out = BuiltInCode::SignalWaitTimedOut.as_str();
    let observer = h.db.connect().await;
    let _forgotten = observer
        .execute(
            "DELETE FROM perennial.perennial_error_codes WHERE code = $1",
            &[&timed_out],
        )
        .await
        .expect("a database that does not hold the code");
    let _run = h.start_graph(GRAPH, 1, b"{}").await;
    let _waits = h.drive_until_quiescent(None, 5).await;
    h.advance_clock(3_601).await;
    let begun = h.begin_next_wake_up_of(GRAPH).await;

    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut other = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the other registration");
    let other_pid = pid_in(&mut other, deadline).await;
    let _other_id =
        lookup_engine_error_code_id_in(&mut other, StatementLog::Off, "RACE_CODE", deadline)
            .await
            .expect("the other code has an id");
    let wake_up = Box::pin(execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    ));
    let (outcome, ()) = tokio::join!(wake_up, async {
        let _waits = wait_until_blocked_by(&observer, other_pid, LockWait::Row).await;
        other
            .commit(deadline)
            .await
            .expect("commit the other registration");
    });
    assert!(
        matches!(outcome, Ok(GraphWakeUpOutcome::Failed { .. })),
        "the wait timed out, and the end rule wants its signal: {outcome:?}"
    );
    assert_eq!(stored_ids(&observer, timed_out).await.len(), 1);
    h.teardown().await;
}
