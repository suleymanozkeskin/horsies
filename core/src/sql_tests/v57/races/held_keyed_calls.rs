//! Races of a keyed send in a caller's transaction, which Perennial holds as a
//! queued command and applies after the caller's commit. The caller's
//! transaction writes only the command row: it holds no key row and no limit
//! key lock, so a send of the same key and the end of the key's holder do
//! not wait for it. The relay's apply is a keyed send: when another send of
//! the key holds the key row, the apply waits for it and stores the answer
//! of the key, a conflict for another request or the replay of its run for
//! the same request.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{count, finishes_without_waiting, wait_until_blocked_by, LockWait};
use super::support::{checkout_statement, pid_in};
use super::task_support::{limited_item, plain_item, sent, take_entry};
use perennial_core_db::db::{IsolationLevel, StatementFailure};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::task::SendOnce;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::{
    apply_send_items_on_tx, SendItemOutcome, SendLimitDisposition, SendMode,
};
use perennial_core_store::broker::outbox::{
    call_answer_perennial, send_in_caller_tx, AppliedCommandOutcome, CallAnswerOutcome,
    CallRefusedAtApply, CallerSendOutcome, DeferredCallRecord,
};
use perennial_core_store::broker::terminalization::{
    end_task_run, EndBatchOptions, EndTaskRunItem,
};
use perennial_core_store::broker::BrokerError;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_worker::worker::relay::relay_same_db_commands;

/// The key of the sends of these races.
const KEY: &str = "held.key";
/// The commands that one relay pass of these races takes at most.
const RELAY_PASS_BATCH: usize = 16;

/// The Perennial database, where a same-database caller's commands live.
fn main_database() -> AppDatabaseName {
    AppDatabaseName::parse("main").expect("a database name")
}

/// `item` with the send key [`KEY`].
fn keyed(mut item: TaskSendItem) -> TaskSendItem {
    item.once = Some(SendOnce::forever(KEY).expect("a key"));
    item
}

/// Holds `item` in a caller's transaction that `then` runs beside, and
/// commits it after `then`; returns the held call and `then`'s output.
async fn held_in_a_caller_tx<T>(
    fx: &TaskSendFixture,
    item: &TaskSendItem,
    then: impl std::future::Future<Output = T>,
) -> (DeferredCallRecord, T) {
    let prepared = prepare_task_send(item, &PrepareSendConfig::default()).expect("a valid send");
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let held = send_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        main_database(),
        &prepared,
        SendMode::Fresh,
        deadline,
    )
    .await
    .expect("the caller's keyed send");
    let call = match held {
        CallerSendOutcome::Deferred { call, .. } => call,
        other @ CallerSendOutcome::Written { .. } => panic!("a keyed send is held: {other:?}"),
    };
    let output = then.await;
    tx.commit(deadline).await.expect("commit the caller");
    (call, output)
}

async fn answer(fx: &TaskSendFixture, call: &DeferredCallRecord) -> CallAnswerOutcome {
    call_answer_perennial(&fx.core, StatementLog::Off, &main_database(), call)
        .await
        .expect("the call's answer")
}

async fn queued_commands(observer: &Client) -> i64 {
    count(
        observer,
        "SELECT count(*) FROM perennial.perennial_caller_commands WHERE state = 1",
        &[],
    )
    .await
}

#[tokio::test]
async fn a_held_keyed_send_holds_no_key_row_and_its_apply_after_the_commit_stores_the_key_conflict()
{
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let other = keyed(plain_item(&fx, "other request"));
    let (call, (taken, _limit)) = held_in_a_caller_tx(
        &fx,
        &keyed(plain_item(&fx, "held request")),
        finishes_without_waiting("a send of the held key", sent(&fx, &other)),
    )
    .await;
    let relayed = relay_same_db_commands(&fx.core, StatementLog::Off, None, None, RELAY_PASS_BATCH)
        .await
        .expect("the relay pass");
    assert_eq!((relayed.applied, relayed.refused.len()), (0, 1));
    let stored = answer(&fx, &call).await;
    assert!(
        matches!(
            &stored,
            CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::KeyConflict { existing_task_run_id, .. })
                if *existing_task_run_id == taken
        ),
        "got {stored:?}"
    );
    assert_eq!(queued_commands(&observer).await, 0);
}

#[tokio::test]
async fn a_held_keyed_send_of_a_limited_task_takes_no_limit_key_lock_and_the_end_of_the_keys_holder_does_not_wait(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let (holder, holds) = sent(&fx, &limited_item(&fx, "holder")).await;
    assert!(
        matches!(holds, SendLimitDisposition::HoldsPlace { .. }),
        "got {holds:?}"
    );
    let fence = take_entry(&fx, &observer, holder, 3).await;
    let end = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(b"{}".to_vec()));
    let (_call, ended) = held_in_a_caller_tx(
        &fx,
        &keyed(limited_item(&fx, "held")),
        finishes_without_waiting(
            "the end of the key's holder",
            end_task_run(
                &fx.core,
                StatementLog::Off,
                None,
                &end,
                EndBatchOptions::default(),
                None,
            ),
        ),
    )
    .await;
    assert!(ended.is_ok(), "got {ended:?}");
}

/// Commits a held call of `item`, then runs one relay pass while an engine
/// send of `first` holds the key row with its run written and not
/// committed; commits that send once the relay's apply waits for it.
/// Returns the run of `first` and the held call.
async fn relay_beside_a_held_send_of_the_key(
    fx: &TaskSendFixture,
    observer: &Client,
    first: &TaskSendItem,
    item: &TaskSendItem,
) -> (Uuid, DeferredCallRecord) {
    let (call, ()) = held_in_a_caller_tx(fx, item, async {}).await;
    let prepared = prepare_task_send(first, &PrepareSendConfig::default()).expect("a valid send");
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let sender = pid_in(&mut tx, deadline).await;
    let applied = apply_send_items_on_tx(
        &mut tx,
        StatementLog::Off,
        std::slice::from_ref(&prepared),
        SendMode::Repeat,
        deadline,
    )
    .await
    .expect("the send that holds the key row");
    let taken = match applied.answer.items.as_slice() {
        [SendItemOutcome::Sent { task_run_id, .. }] => *task_run_id,
        other => panic!("expected one new run, got {other:?}"),
    };
    let (relayed, ()) = tokio::join!(
        relay_same_db_commands(&fx.core, StatementLog::Off, None, None, RELAY_PASS_BATCH),
        async {
            let _apply_waits = wait_until_blocked_by(observer, sender, LockWait::Row).await;
            tx.commit(deadline).await.expect("commit the send");
        }
    );
    let _relayed = relayed.expect("the relay pass");
    (taken, call)
}

#[tokio::test]
async fn a_relayed_apply_that_waits_for_a_held_send_of_its_key_stores_the_key_conflict_for_another_request(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let first = keyed(plain_item(&fx, "first request"));
    let other = keyed(plain_item(&fx, "other request"));
    let (taken, call) = relay_beside_a_held_send_of_the_key(&fx, &observer, &first, &other).await;
    let stored = answer(&fx, &call).await;
    assert!(
        matches!(
            &stored,
            CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::KeyConflict { existing_task_run_id, .. })
                if *existing_task_run_id == taken
        ),
        "got {stored:?}"
    );
    assert_eq!(queued_commands(&observer).await, 0);
}

#[tokio::test]
async fn a_relayed_apply_that_waits_for_a_held_send_of_its_key_replays_that_run_for_the_same_request(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let first = keyed(plain_item(&fx, "one request"));
    let again = keyed(plain_item(&fx, "one request"));
    let (taken, call) = relay_beside_a_held_send_of_the_key(&fx, &observer, &first, &again).await;
    let stored = answer(&fx, &call).await;
    assert!(
        matches!(
            &stored,
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskKeyReplayed { task_run_id, .. })
                if *task_run_id == taken
        ),
        "got {stored:?}"
    );
    assert_eq!(queued_commands(&observer).await, 0);
}

/// A keyed send that waits for the first send of its key, which then rolls
/// back, is the first send of the key: it writes its run and the key row.
#[tokio::test]
async fn a_keyed_send_that_waits_for_a_first_send_that_rolls_back_is_sent() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let config = PrepareSendConfig::default();
    let first = prepare_task_send(&keyed(plain_item(&fx, "one request")), &config).expect("a send");
    let second =
        prepare_task_send(&keyed(plain_item(&fx, "one request")), &config).expect("a send");
    let deadline = fx.core.caller_work_deadline();
    let mut first_conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut first_tx = first_conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the first");
    let first_pid = pid_in(&mut first_tx, deadline).await;
    apply_send_items_on_tx(
        &mut first_tx,
        StatementLog::Off,
        std::slice::from_ref(&first),
        SendMode::Repeat,
        deadline,
    )
    .await
    .expect("the first send writes the key row");
    let mut second_conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut second_tx = second_conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the second");

    let (answer, ()) = tokio::join!(
        apply_send_items_on_tx(
            &mut second_tx,
            StatementLog::Off,
            std::slice::from_ref(&second),
            SendMode::Repeat,
            deadline,
        ),
        async {
            let _second_waits = wait_until_blocked_by(&observer, first_pid, LockWait::Row).await;
            let _rolled = first_tx.rollback(deadline).await;
        }
    );

    let applied = answer.expect("the second send after the first rolled back");
    assert!(
        matches!(
            applied.answer.items.as_slice(),
            [SendItemOutcome::Sent { task_run_id, .. }] if *task_run_id == second.task_run_id
        ),
        "got {:?}",
        applied.answer
    );
    second_tx.commit(deadline).await.expect("commit the second");
    let holder: Uuid = observer
        .query_one(
            "SELECT subject_id FROM perennial.perennial_idempotency_keys WHERE key_digest = $1",
            &[&second.once.as_ref().expect("a key").key_digest],
        )
        .await
        .expect("the key row")
        .get(0);
    assert_eq!(holder, second.task_run_id);
}

/// A keyed send in a `REPEATABLE READ` transaction that waits for a first
/// send of its key, which then commits, is refused by the server with the
/// serialization failure (`40001`): its snapshot cannot see the key row that
/// blocks it. Nothing of the second send commits.
#[tokio::test]
async fn a_repeatable_read_keyed_send_that_waits_for_a_committed_first_send_is_a_serialization_failure(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let config = PrepareSendConfig::default();
    let first = prepare_task_send(&keyed(plain_item(&fx, "one request")), &config).expect("a send");
    let second =
        prepare_task_send(&keyed(plain_item(&fx, "one request")), &config).expect("a send");
    let deadline = fx.core.caller_work_deadline();
    let mut first_conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut first_tx = first_conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the first");
    let first_pid = pid_in(&mut first_tx, deadline).await;
    apply_send_items_on_tx(
        &mut first_tx,
        StatementLog::Off,
        std::slice::from_ref(&first),
        SendMode::Repeat,
        deadline,
    )
    .await
    .expect("the first send writes the key row");
    let mut second_conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut second_tx = second_conn
        .begin_owing_permit_returns(IsolationLevel::RepeatableRead, deadline)
        .await
        .expect("begin the second");

    let (answer, ()) = tokio::join!(
        apply_send_items_on_tx(
            &mut second_tx,
            StatementLog::Off,
            std::slice::from_ref(&second),
            SendMode::Repeat,
            deadline,
        ),
        async {
            let _second_waits = wait_until_blocked_by(&observer, first_pid, LockWait::Row).await;
            first_tx.commit(deadline).await.expect("commit the first");
        }
    );

    let refused = answer.expect_err("the second send is refused");
    let perennial_core_store::broker::enqueue_task::SendTaskError::Broker(BrokerError::Statement(
        StatementFailure::StatementRefused { cause, .. },
    )) = &refused
    else {
        panic!("expected a refused statement, got {refused:?}");
    };
    assert_eq!(
        cause.server_error().code(),
        &tokio_postgres::error::SqlState::T_R_SERIALIZATION_FAILURE
    );
    let _rolled = second_tx.rollback(deadline).await;
    let runs: i64 = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_task_runs WHERE id = $1",
        &[&second.task_run_id],
    )
    .await;
    assert_eq!(runs, 0);
}
