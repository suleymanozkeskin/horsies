//! The tests of `workflow_engine::signals::calls_tests` that use the layer worker.

use crate::worker::relay::relay_same_db_commands;
use perennial_core_db::db::IsolationLevel;
use perennial_core_durable::durable_test_support::signals::count;
use perennial_core_durable::durable_test_support::signals_calls::{
    calls_fixture, keyed_start, TEST_CHECKOUT,
};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::outbox::{
    call_answer_perennial, start_batch_in_caller_tx, start_in_caller_tx, AppliedCommandOutcome,
    CallAnswerOutcome, CallRefusedAtApply,
};
use perennial_core_store::workflow_engine::start::prepare_workflow_start;

// ---------------------------------------------------------------------------
// Held workflow starts of a caller's transaction
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_held_start_writes_one_queued_command_and_the_relay_starts_the_run_after_the_commit() {
    let h = calls_fixture().await;
    let database = AppDatabaseName::parse("main").expect("name");
    let item = keyed_start(&h, "dur.peer", "held-1", b"{}");
    let prepared = prepare_workflow_start(&item, &Default::default()).expect("prepared");
    let run = prepared.workflow_run_id;
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let rolled = start_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        database.clone(),
        &prepared,
        deadline,
    )
    .await
    .expect("held");
    perennial_core_store::broker::core_rows::roll_back(tx, deadline)
        .await
        .expect("rollback");
    let commands = "SELECT count(*) FROM perennial.perennial_caller_commands WHERE command_id = $1";
    assert_eq!(
        count(&h, commands, rolled.call.command_id).await,
        0,
        "a rollback leaves no row"
    );

    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let held = start_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        database.clone(),
        &prepared,
        deadline,
    )
    .await
    .expect("held");
    let runs = "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1";
    assert_eq!(
        count(&h, runs, run).await,
        0,
        "the start is held, not written"
    );
    tx.commit(deadline).await.expect("commit");
    let answer = call_answer_perennial(&h.pool, StatementLog::Off, &database, &held.call)
        .await
        .expect("answer");
    assert_eq!(answer, CallAnswerOutcome::NotYetApplied);

    let report = relay_same_db_commands(&h.pool, StatementLog::Off, None, None, RELAY_BATCH)
        .await
        .expect("relay");
    assert_eq!(report.applied, 1);
    assert_eq!(count(&h, runs, run).await, 1);
    let answer = call_answer_perennial(&h.pool, StatementLog::Off, &database, &held.call)
        .await
        .expect("answer");
    assert_eq!(
        answer,
        CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowStarted {
            workflow_run_id: run
        })
    );
}

#[tokio::test]
async fn a_held_start_batch_applies_all_or_none_and_a_key_conflict_is_stored_as_its_answer() {
    let h = calls_fixture().await;
    let database = AppDatabaseName::parse("main").expect("name");
    let items = vec![
        keyed_start(&h, "dur.peer", "batch-a", b"{}"),
        keyed_start(&h, "dur.peer", "batch-b", b"{}"),
    ];
    let batch = perennial_core_store::workflow_engine::start::prepare_workflow_start_batch(
        &perennial_core_store::workflow_engine::start::WorkflowStartBatch::new(items),
        &Default::default(),
    )
    .expect("batch");
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let held = start_batch_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        database.clone(),
        &batch,
        None,
        deadline,
    )
    .await
    .expect("held batch");
    let conflicting = prepare_workflow_start(
        &keyed_start(&h, "dur.peer", "batch-a", b"{\"other\":1}"),
        &Default::default(),
    )
    .expect("prepared");
    let conflict = start_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        database.clone(),
        &conflicting,
        deadline,
    )
    .await
    .expect("held conflict");
    tx.commit(deadline).await.expect("commit");

    let report = relay_same_db_commands(&h.pool, StatementLog::Off, None, None, RELAY_BATCH)
        .await
        .expect("relay");
    assert_eq!((report.applied, report.refused.len()), (1, 1));
    let batch_answer = call_answer_perennial(&h.pool, StatementLog::Off, &database, &held.call)
        .await
        .expect("answer");
    assert!(matches!(
        batch_answer,
        CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowBatchApplied {
            item_count: 2,
            started_count: 2,
            replayed_count: 0,
            items: _,
        })
    ));
    let conflict_answer =
        call_answer_perennial(&h.pool, StatementLog::Off, &database, &conflict.call)
            .await
            .expect("answer");
    assert!(matches!(
        conflict_answer,
        CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::WorkflowKeyConflict { existing_workflow_run_id, .. })
            if existing_workflow_run_id == batch.items[0].workflow_run_id
    ));
}
