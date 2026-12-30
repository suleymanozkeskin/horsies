//! Races of a signal's request identity: two copies of one request, a dedup
//! key whose first request does not commit, and two senders of one dedup
//! key.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::harness::{count, wait_until_blocked_by, LockWait};
use super::support::{caller_signal, checkout_statement, pid_in, signals_fixture, DURABLE, GO};
use perennial_core_db::db::IsolationLevel;
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::workflow_engine::signals::{
    apply_signal_locked_in_tx, commit_signal_tx, lock_run_exclusive_in, send_signal,
    PreparedSignal, SignalApplyOutcome, SignalDedup, SignalDelivery, SignalSendAnswer,
    SignalSendError,
};

/// How the first request's transaction ends after the second one waits.
#[derive(Debug, Clone, Copy)]
enum FirstEnds {
    Commits,
    RollsBack,
}

/// Writes `first` in a transaction that holds lock X of `run`, sends
/// `second` through the app path while it waits, then ends the first
/// transaction as `ends` says. Returns the first's signal number and the
/// second's answer.
async fn second_request_beside_a_held_first(
    h: &GraphTestHarness,
    run: Uuid,
    first: &PreparedSignal,
    second: &PreparedSignal,
    ends: FirstEnds,
) -> (i64, Result<SignalSendAnswer, SignalSendError>) {
    let observer = h.db.connect().await;
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let holder = pid_in(&mut tx, deadline).await;
    lock_run_exclusive_in(&mut tx, StatementLog::Off, run, deadline)
        .await
        .expect("lock X");
    let first_seq =
        match apply_signal_locked_in_tx(&mut tx, StatementLog::Off, None, first, deadline)
            .await
            .expect("the first request")
        {
            SignalApplyOutcome::Written(written) => written.signal_seq,
            other @ (SignalApplyOutcome::DedupRowFound { .. }
            | SignalApplyOutcome::Refused(_)
            | SignalApplyOutcome::Absent(_)) => {
                panic!("the first request wrote nothing: {other:?}")
            }
        };
    let (answer, ()) = tokio::join!(
        send_signal(&h.pool, StatementLog::Off, None, None, second),
        async {
            let _waits = wait_until_blocked_by(&observer, holder, LockWait::Advisory).await;
            match ends {
                FirstEnds::Commits => commit_signal_tx(tx, deadline).await.expect("commit"),
                FirstEnds::RollsBack => tx.rollback(deadline).await.expect_rolled_back(),
            }
        }
    );
    (first_seq, answer)
}

async fn signal_rows(h: &GraphTestHarness, run: Uuid) -> i64 {
    let observer = h.db.connect().await;
    count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1",
        &[&run],
    )
    .await
}

#[tokio::test]
async fn a_copy_of_a_request_that_waits_for_the_first_finds_its_own_row_and_answers_the_first_answer(
) {
    let h = signals_fixture().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let request = caller_signal(&h, run, DURABLE, GO, SignalDedup::ByRequestId);
    let (first_seq, copy) =
        second_request_beside_a_held_first(&h, run, &request, &request, FirstEnds::Commits).await;
    assert!(
        matches!(
            copy,
            Ok(SignalSendAnswer::AlreadyApplied { signal_seq, delivery: SignalDelivery::Buffered, .. })
                if signal_seq == first_seq
        ),
        "got {copy:?}"
    );
    assert_eq!(signal_rows(&h, run).await, 1);
    h.teardown().await;
}

#[tokio::test]
async fn a_dedup_key_whose_first_request_rolls_back_is_taken_by_the_second_and_the_firsts_repeat_is_a_duplicate(
) {
    let h = signals_fixture().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let key = || SignalDedup::ByKey("order-7".to_owned());
    let request_a = caller_signal(&h, run, DURABLE, GO, key());
    let request_b = caller_signal(&h, run, DURABLE, GO, key());
    let (_lost, answer_b) =
        second_request_beside_a_held_first(&h, run, &request_a, &request_b, FirstEnds::RollsBack)
            .await;
    let seq_b = match answer_b {
        Ok(SignalSendAnswer::Accepted { signal_seq, .. }) => signal_seq,
        Ok(
            other @ (SignalSendAnswer::AlreadyApplied { .. } | SignalSendAnswer::Duplicate { .. }),
        ) => {
            panic!("request B: expected acceptance, got {other:?}")
        }
        Err(error) => panic!("request B: {error}"),
    };
    let repeat_a = send_signal(&h.pool, StatementLog::Off, None, None, &request_a).await;
    assert!(
        matches!(repeat_a, Ok(SignalSendAnswer::Duplicate { signal_seq, .. }) if signal_seq == seq_b),
        "a request that did not apply is never answered as applied: {repeat_a:?}"
    );
    assert_eq!(signal_rows(&h, run).await, 1);
    h.teardown().await;
}

#[tokio::test]
async fn a_second_sender_of_one_dedup_key_waits_and_answers_a_duplicate_of_the_first_signal() {
    let h = signals_fixture().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let key = || SignalDedup::ByKey("ask-once".to_owned());
    let sender_1 = caller_signal(&h, run, DURABLE, GO, key());
    let sender_2 = caller_signal(&h, run, DURABLE, GO, key());
    assert_eq!(
        sender_1.dedup_digest(),
        sender_2.dedup_digest(),
        "both wait for the reply of one signal"
    );
    let (first_seq, second) =
        second_request_beside_a_held_first(&h, run, &sender_1, &sender_2, FirstEnds::Commits).await;
    assert!(
        matches!(second, Ok(SignalSendAnswer::Duplicate { signal_seq, .. }) if signal_seq == first_seq),
        "got {second:?}"
    );
    assert_eq!(signal_rows(&h, run).await, 1);
    h.teardown().await;
}

/// The rollback outcome of a race test's transaction: it must roll back.
trait ExpectRolledBack {
    fn expect_rolled_back(self);
}

impl ExpectRolledBack for perennial_core_db::db::RollbackOutcome {
    fn expect_rolled_back(self) {
        match self {
            Self::RolledBack => {}
            Self::ConnectionDiscarded(reason) => {
                panic!("the held transaction did not roll back: {reason:?}")
            }
        }
    }
}
