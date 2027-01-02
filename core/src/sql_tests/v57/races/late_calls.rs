//! Races of a call that an attempt makes against the end of the attempt. The
//! call holds the attempt's entry `FOR KEY SHARE` as its last statement before
//! `COMMIT`, with a tried lock:
//!
//! - an end in flight holds the entry, so the call rolls back, and then waits
//!   with no lock held. After an end that commits the claim is gone. After an
//!   end that rolls back the claim still holds: the call answers a transaction
//!   conflict, wrote nothing, and passes when it is made again;
//! - a stop request changes no key column of the entry, so it does not refuse
//!   the calls of the body that it asks to stop;
//! - a retry gives the entry another attempt, and a release at a drain ends the
//!   claim: the calls of the attempt before are refused.
//!
//! A send of an attempt has two ways, and each race runs on both: the transaction, and one
//! call of the function of the schema, which holds the claim as its last step.
//!
//! The walk over every order of the statements is `explore::pairs::late_call`.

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

use super::harness::{count, finishes_without_waiting, wait_until_blocked_by, Holder, LockWait};
use super::support::{caller_signal, checkout_statement, pid_in, signals_fixture, DURABLE, GO};
use super::task_support::{entry_state, plain_item, sent, take_entry};
use perennial_core_db::db::claim_of_call::{
    is_claim_of_call_lost, with_claim_of_call, ClaimOfCall,
};
use perennial_core_db::db::{
    classify_transient_or_deploy, IsolationLevel, SqlStateClassification, StatementFailure,
};
use perennial_core_model::catalog::{SeatEndCode, TransientCode};
use perennial_core_model::core::defaults::LOCK_NS_CALL;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::{
    send_task_with_lineage, NoticeDrain, SendMode, SendTaskError, SendTaskLineage,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::send_in_one_statement::{
    send_in_one_statement, OneStatementRequest, OneStatementSend, StatementForm,
};
use perennial_core_store::broker::task_run_cancel::test_cancels::cancel_of;
use perennial_core_store::broker::task_run_cancel::{
    cancel_task_run, CancelScope, CancelTaskRunCause, CancelTaskRunOutcome,
};
use perennial_core_store::broker::terminalization::{
    end_task_run, end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome,
    EndTaskRunRetry,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, PrepareSendConfig, PreparedTaskSend,
};
use perennial_core_store::test_support::sent_rows::{left_for_the_run, owed_doorbells};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::workflow_engine::signals::{send_signal, SignalDedup, SignalSendAnswer};

/// A begun first attempt of a new plain task run.
async fn begun_attempt(fx: &TaskSendFixture, observer: &Client) -> AttemptFence {
    let mut item = plain_item(fx, "late-call");
    item.max_attempts = 2;
    let (task_run, _limit) = sent(fx, &item).await;
    take_entry(fx, observer, task_run, 3).await
}

/// How the send of an attempt ended.
#[derive(Debug, PartialEq, Eq)]
enum SendEnd {
    Sent,
    /// The attempt no longer holds its claim.
    ClaimLost,
    /// Another transaction held the claim, and the claim still holds.
    Conflict,
    Failed(String),
}

/// A send that is not made yet.
fn new_send(fx: &TaskSendFixture) -> PreparedTaskSend {
    prepare_task_send(&plain_item(fx, "sent-late"), &PrepareSendConfig::default())
        .expect("a valid send")
}

/// The ways of a send of an attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Way {
    Transaction,
    /// One call of the function of the schema.
    OneCall,
}

const WAYS: [Way; 2] = [Way::Transaction, Way::OneCall];

/// Sends `item` on `way` as a call of the attempt of `fence`.
async fn send_as(
    fx: &TaskSendFixture,
    way: Way,
    fence: AttemptFence,
    item: &PreparedTaskSend,
) -> SendEnd {
    let (log, drain) = (StatementLog::Off, NoticeDrain::LeaveInOutbox);
    let lineage = Some(SendTaskLineage::SentByTaskRun {
        task_run_id: fence.task_run_id,
    });
    let call = async {
        match way {
            Way::Transaction => {
                send_task_with_lineage(&fx.core, log, drain, item, lineage, SendMode::Fresh)
                    .await
                    .map(|_answer| SendEnd::Sent)
            }
            Way::OneCall => {
                let request = OneStatementRequest {
                    items: std::slice::from_ref(item),
                    made_with: &fx.plain_task,
                    lineage,
                    mode: SendMode::Fresh,
                    form: StatementForm::ByCount,
                };
                send_in_one_statement(&fx.core, log, drain, request)
                    .await
                    .map(|answer| match answer {
                        OneStatementSend::Sent(_answer) => SendEnd::Sent,
                        OneStatementSend::NotWritten(why) => SendEnd::Failed(format!("{why:?}")),
                    })
            }
        }
    };
    match with_claim_of_call(ClaimOfCall::Attempt(fence), call).await {
        Ok(end) => end,
        Err(SendTaskError::Broker(BrokerError::Statement(failure))) => refused(&failure),
        Err(error) => SendEnd::Failed(error.to_string()),
    }
}

/// How a call ended whose commit the statement `failure` refused.
fn refused(failure: &StatementFailure) -> SendEnd {
    let StatementFailure::StatementRefused { cause, .. } = failure else {
        return SendEnd::Failed(failure.to_string());
    };
    let code = cause.server_error().code().code();
    match (
        is_claim_of_call_lost(failure),
        classify_transient_or_deploy(Some(code), false),
    ) {
        (true, _) => SendEnd::ClaimLost,
        (false, SqlStateClassification::Transient(TransientCode::DatabaseTransactionConflict)) => {
            SendEnd::Conflict
        }
        (false, _) => SendEnd::Failed(failure.to_string()),
    }
}

/// Whether the run of `item` is stored.
async fn is_stored(observer: &Client, item: &PreparedTaskSend) -> bool {
    let sql = "SELECT count(*) FROM perennial.perennial_task_runs WHERE id = $1";
    count(observer, sql, &[&item.task_run_id]).await == 1
}

/// What the end in flight does once the call waits for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndInFlight {
    Commits,
    RollsBack,
}

/// Sends `item` as the attempt of `fence` while the end of that attempt is
/// written and not committed. The end commits or rolls back once the call waits
/// for it.
async fn send_beside_an_end(
    fx: &TaskSendFixture,
    observer: &Client,
    (way, fence): (Way, AttemptFence),
    item: &PreparedTaskSend,
    end: EndInFlight,
) -> SendEnd {
    let completed =
        EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(b"{}".to_vec()));
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let ender = pid_in(&mut tx, deadline).await;
    let _written = end_task_run_batch_in_tx(
        &mut tx,
        StatementLog::Off,
        None,
        std::slice::from_ref(&completed),
        EndBatchOptions::default(),
        deadline,
    )
    .await
    .expect("the end");
    let (sent, ()) = tokio::join!(send_as(fx, way, fence, item), async {
        let _call_waits = wait_until_blocked_by(observer, ender, LockWait::Row).await;
        match end {
            EndInFlight::Commits => tx.commit(deadline).await.expect("commit the end"),
            EndInFlight::RollsBack => {
                let _rolled_back = tx.rollback(deadline).await;
            }
        }
    });
    sent
}

#[tokio::test]
async fn a_call_that_waits_for_the_end_of_its_attempt_writes_nothing_after_it() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    for way in WAYS {
        let call = (way, begun_attempt(&fx, &observer).await);
        let item = new_send(&fx);

        let late = send_beside_an_end(&fx, &observer, call, &item, EndInFlight::Commits).await;

        assert_eq!(late, SendEnd::ClaimLost, "{way:?}");
        assert!(!is_stored(&observer, &item).await, "{way:?}");
    }
}

#[tokio::test]
async fn a_call_beside_an_end_that_rolls_back_writes_nothing_and_passes_when_it_is_made_again() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    for way in WAYS {
        let fence = begun_attempt(&fx, &observer).await;
        let item = new_send(&fx);

        let call = (way, fence);
        let first = send_beside_an_end(&fx, &observer, call, &item, EndInFlight::RollsBack).await;
        let stored_by_first = is_stored(&observer, &item).await;
        let again = send_as(&fx, way, fence, &item).await;

        assert_eq!(first, SendEnd::Conflict, "{way:?}");
        assert!(!stored_by_first, "{way:?}: the first call wrote nothing");
        assert_eq!(again, SendEnd::Sent, "{way:?}");
        assert!(is_stored(&observer, &item).await, "{way:?}");
    }
}

/// A repeat of a lost send holds the call lock of its run while it looks for the first copy.
/// The one call of the function asks for that lock, so it writes nothing beside such a repeat:
/// a repeat that found no run and said so stays right.
#[tokio::test]
async fn one_call_writes_nothing_while_a_repeat_holds_its_call_lock() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let fence = begun_attempt(&fx, &observer).await;
    let item = new_send(&fx);
    let repeat = Holder::connect(fx.pool.url()).await;
    repeat.begin().await;
    let _held = repeat
        .query(
            "SELECT pg_advisory_xact_lock($1, hashtext($2::uuid::text))",
            &[&LOCK_NS_CALL, &item.task_run_id],
        )
        .await;

    let beside = send_as(&fx, Way::OneCall, fence, &item).await;
    let stored = is_stored(&observer, &item).await;
    repeat.rollback().await;
    let after = send_as(&fx, Way::OneCall, fence, &item).await;

    assert_eq!(beside, SendEnd::Failed("AtTheServer".to_owned()));
    assert!(!stored);
    assert_eq!(after, SendEnd::Sent);
}

/// The send of an attempt leaves the same rows, the same feed event and one owed doorbell on
/// each way.
#[tokio::test]
async fn a_send_of_an_attempt_leaves_the_same_on_each_way() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let fence = begun_attempt(&fx, &observer).await;
    let mut left = Vec::new();
    for way in WAYS {
        let item = new_send(&fx);
        let owed_before = owed_doorbells(&observer).await;

        assert_eq!(send_as(&fx, way, fence, &item).await, SendEnd::Sent);

        let owed = owed_doorbells(&observer).await - owed_before;
        left.push((left_for_the_run(&observer, item.task_run_id).await, owed));
    }
    assert_eq!(left[0], left[1]);
    assert_eq!(left[0].1, 1, "one doorbell is owed");
    assert!(left[0].0.contains("\"events\": 1"), "{}", left[0].0);
    assert!(left[0].0.contains("\"origin\": 8"), "{}", left[0].0);
}

#[tokio::test]
async fn a_body_that_a_stop_request_reached_still_makes_its_calls() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let fence = begun_attempt(&fx, &observer).await;
    let stop = cancel_of(
        fence.task_run_id,
        Some(fx.period_14d_class),
        CancelTaskRunCause::Operator,
        CancelScope::StopIfRunning,
    );
    let stopped = cancel_task_run(&fx.core, StatementLog::Off, &stop, None).await;
    assert!(
        matches!(stopped, Ok(CancelTaskRunOutcome::CancelRequested { .. })),
        "got {stopped:?}"
    );
    assert_eq!(entry_state(&observer, fence.task_run_id).await, Some(5));

    for way in WAYS {
        let item = new_send(&fx);
        assert_eq!(send_as(&fx, way, fence, &item).await, SendEnd::Sent);
        assert!(is_stored(&observer, &item).await, "{way:?}");
    }
}

/// The end of the first attempt that a retry follows.
fn failed_with_a_retry(fx: &TaskSendFixture, fence: AttemptFence) -> EndTaskRunItem {
    EndTaskRunItem::worker_failed(
        fence,
        fx.period_14d_class,
        SeatEndCode::BodyEnded,
        None,
        "DECLARED_FAILURE",
        None,
        None,
        Some(EndTaskRunRetry {
            delay: std::time::Duration::ZERO,
            retry_route_id: None,
            next_suspect_count: None,
        }),
    )
}

#[tokio::test]
async fn a_call_of_an_attempt_that_a_retry_replaced_writes_nothing() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let fence = begun_attempt(&fx, &observer).await;
    let ended = end_task_run(
        &fx.core,
        StatementLog::Off,
        None,
        &failed_with_a_retry(&fx, fence),
        EndBatchOptions::default(),
        None,
    )
    .await;
    assert!(
        matches!(ended, Ok(EndTaskRunItemOutcome::Applied { .. })),
        "got {ended:?}"
    );
    assert_eq!(
        entry_state(&observer, fence.task_run_id).await,
        Some(1),
        "the next attempt waits"
    );

    for way in WAYS {
        let item = new_send(&fx);
        assert_eq!(send_as(&fx, way, fence, &item).await, SendEnd::ClaimLost);
        assert!(!is_stored(&observer, &item).await, "{way:?}");
    }
}

#[tokio::test]
async fn a_call_of_an_attempt_that_a_drain_gave_back_writes_nothing() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let fence = begun_attempt(&fx, &observer).await;
    let released: String = observer
        .query_one(
            "SELECT perennial.perennial_release_begun_attempt($1, $2, $3)",
            &[
                &fence.task_run_id,
                &fence.worker_id,
                &fence.claim_generation,
            ],
        )
        .await
        .expect("release the attempt")
        .get(0);
    assert_eq!(released, "RELEASED");

    for way in WAYS {
        let item = new_send(&fx);
        assert_eq!(send_as(&fx, way, fence, &item).await, SendEnd::ClaimLost);
        assert!(!is_stored(&observer, &item).await, "{way:?}");
    }
}

/// The call of an inline step holds the claimed wake-up entry of its run
/// `FOR KEY SHARE`. A signal to that run arms the entry and ends no claim, so
/// neither waits for the other.
#[tokio::test]
async fn a_signal_to_a_run_does_not_wait_for_the_call_of_an_inline_step_of_that_run() {
    let h = signals_fixture().await;
    let run: Uuid = h.start_graph(DURABLE, 1, b"{}").await;
    let _begun = h.begin_next_wake_up_of(DURABLE).await;
    let call = Holder::connect(h.db.url()).await;
    call.begin().await;
    let held = call
        .query(
            "SELECT state FROM perennial.perennial_wake_up_queue \
             WHERE workflow_run_id = $1 AND state = 2 FOR KEY SHARE",
            &[&run],
        )
        .await;
    assert_eq!(held.len(), 1, "the wake-up holds its claim");

    let signal = caller_signal(&h, run, DURABLE, GO, SignalDedup::ByRequestId);
    let signalled = finishes_without_waiting(
        "the signal",
        send_signal(&h.pool, StatementLog::Off, None, None, &signal),
    )
    .await;

    assert!(
        matches!(signalled, Ok(SignalSendAnswer::Accepted { .. })),
        "got {signalled:?}"
    );
    call.rollback().await;
    h.teardown().await;
}
