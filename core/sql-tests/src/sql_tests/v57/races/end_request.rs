//! Races of the end request: against a signal sender that holds lock X of
//! the run (a graph run and a durable function run), against a second end
//! request, and against the run's end.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};

use tokio_postgres::types::ToSql;
use uuid::Uuid;

use super::harness::{count, finishes_without_waiting, wait_until_blocked_by, Holder, LockWait};
use super::support::{
    accept_answers, caller_signal, checkout_statement, declared, durable_run_waiting_on,
    end_command, pid_in, signals_fixture, until_hour, APPROVAL, DURABLE, GO, GRAPH,
};
use perennial_core_db::db::IsolationLevel;
use perennial_core_durable::durable::waits::{SignalArrival, WaitFirstAnswer, WaitMember};
use perennial_core_durable::durable::{DurableBodyResult, DurableTurnOutcome};
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::workflow_engine::signals::{
    apply_signal_locked_in_tx, commit_signal_tx, lock_run_exclusive_in, request_end,
    request_end_locked_in_tx, send_signal, EndRequestAnswer, EndRequestError, EndRequestOutcome,
    EndRequestRefusal, SignalApplyOutcome, SignalDedup, SignalDelivery, SignalSendAnswer,
};

fn end_request_member() -> WaitMember {
    WaitMember::Signal(SignalArrival::EndRequest)
}

/// Runs `request_end` on `run` while a sender holds lock X of `run` with its
/// signal `name` written and not committed; `request_waits` says whether
/// the request must wait for the sender. Returns the request's answer.
async fn request_end_beside_a_held_signal(
    h: &GraphTestHarness,
    run: Uuid,
    workflow: &str,
    name: &str,
    request_waits: bool,
) -> Result<EndRequestAnswer, EndRequestError> {
    let observer = h.db.connect().await;
    let signal = caller_signal(h, run, workflow, name, SignalDedup::ByRequestId);
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let sender = pid_in(&mut tx, deadline).await;
    lock_run_exclusive_in(&mut tx, StatementLog::Off, run, deadline)
        .await
        .expect("lock X");
    let written = apply_signal_locked_in_tx(&mut tx, StatementLog::Off, None, &signal, deadline)
        .await
        .expect("the signal");
    assert!(
        matches!(written, SignalApplyOutcome::Written(_)),
        "the sender wrote nothing"
    );
    let command = end_command(h, run);
    let requested = request_end(&h.pool, StatementLog::Off, None, None, &command);
    if !request_waits {
        let answer = finishes_without_waiting("an end request of a graph run", requested).await;
        commit_signal_tx(tx, deadline)
            .await
            .expect("commit the signal");
        return answer;
    }
    let (answer, ()) = tokio::join!(requested, async {
        let _waits = wait_until_blocked_by(&observer, sender, LockWait::AnyLock).await;
        commit_signal_tx(tx, deadline)
            .await
            .expect("commit the signal");
    });
    answer
}

#[tokio::test]
async fn an_end_request_of_a_graph_run_is_refused_without_waiting_for_a_held_signal_and_writes_nothing(
) {
    let h = signals_fixture().await;
    let graph = h.start_graph(GRAPH, 1, b"{}").await;
    let answer = request_end_beside_a_held_signal(&h, graph, GRAPH, APPROVAL, false).await;
    let Err(EndRequestError::Refused(EndRequestRefusal::RunOfAnotherDefinition { found })) = answer
    else {
        panic!("a graph run takes no end request: {answer:?}");
    };
    assert_eq!(found.as_str(), GRAPH);
    let observer = h.db.connect().await;
    assert_eq!(
        accept_answers(&observer, graph).await.len(),
        1,
        "the signal only"
    );
    let windows = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1 AND end_window_ends_at IS NOT NULL",
        &[&graph],
    )
    .await;
    assert_eq!(windows, 0);
    let commands = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_operator_commands WHERE subject_id = $1",
        &[&graph],
    )
    .await;
    assert_eq!(commands, 0);
    h.teardown().await;
}

/// The member that the next wake-up's wait for first takes.
type Taken = Arc<Mutex<Option<WaitFirstAnswer>>>;

async fn next_wait_takes(h: &GraphTestHarness, members: Vec<WaitMember>) -> WaitFirstAnswer {
    let taken: Taken = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&taken);
    let report = h
        .durable_turn_of(DURABLE, move |ctx| {
            Box::pin(async move {
                let answer = ctx.wait_first(&members, until_hour()).await?;
                *seen.lock().expect("seen") = Some(answer);
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        })
        .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "got {:?}",
        report.outcome
    );
    let answer = taken.lock().expect("taken").take();
    answer.expect("the wait answered")
}

async fn delivered_signals_left_unconsumed(h: &GraphTestHarness, run: Uuid) -> i64 {
    let observer = h.db.connect().await;
    count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals \
         WHERE workflow_run_id = $1 AND accept_answer = 1 AND consumed_by_step_seq IS NULL",
        &[&run],
    )
    .await
}

#[tokio::test]
async fn an_end_request_waits_for_a_held_signal_that_takes_the_wait_and_is_buffered_behind_it() {
    let h = signals_fixture().await;
    let members = vec![end_request_member(), declared(GO)];
    let run = durable_run_waiting_on(&h, members.clone()).await;
    let answer = request_end_beside_a_held_signal(&h, run, DURABLE, GO, true).await;
    assert!(
        matches!(answer, Ok(EndRequestAnswer::Recorded { .. })),
        "got {answer:?}"
    );
    let observer = h.db.connect().await;
    assert_eq!(
        accept_answers(&observer, run).await,
        [
            SignalDelivery::Delivered.to_db_code(),
            SignalDelivery::Buffered.to_db_code()
        ],
        "the signal took the wait; the end request waits in the buffer"
    );
    let taken = next_wait_takes(&h, members).await;
    assert!(
        matches!(taken, WaitFirstAnswer::SignalReceived { member: 1, .. }),
        "got {taken:?}"
    );
    assert_eq!(delivered_signals_left_unconsumed(&h, run).await, 0);
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_that_waits_for_a_held_end_request_is_buffered_and_the_wait_takes_the_request() {
    let h = signals_fixture().await;
    let members = vec![end_request_member(), declared(GO)];
    let run = durable_run_waiting_on(&h, members.clone()).await;
    let observer = h.db.connect().await;
    let command = end_command(&h, run);
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let requester = pid_in(&mut tx, deadline).await;
    let recorded = request_end_locked_in_tx(&mut tx, StatementLog::Off, None, &command, deadline)
        .await
        .expect("the request");
    assert!(matches!(recorded, EndRequestOutcome::Recorded { .. }));
    let signal = caller_signal(&h, run, DURABLE, GO, SignalDedup::ByRequestId);
    let (sent, ()) = tokio::join!(
        send_signal(&h.pool, StatementLog::Off, None, None, &signal),
        async {
            let _waits = wait_until_blocked_by(&observer, requester, LockWait::Advisory).await;
            tx.commit(deadline).await.expect("commit the request");
        }
    );
    assert!(
        matches!(
            sent,
            Ok(SignalSendAnswer::Accepted {
                delivery: SignalDelivery::Buffered,
                ..
            })
        ),
        "got {sent:?}"
    );
    let taken = next_wait_takes(&h, members).await;
    assert!(
        matches!(taken, WaitFirstAnswer::EndRequested { member: 0, .. }),
        "got {taken:?}"
    );
    assert_eq!(delivered_signals_left_unconsumed(&h, run).await, 0);
    h.teardown().await;
}

#[tokio::test]
async fn a_second_end_request_waits_for_the_first_and_answers_already_requested_with_its_window() {
    let h = signals_fixture().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let observer = h.db.connect().await;
    let first = end_command(&h, run);
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let requester = pid_in(&mut tx, deadline).await;
    let window = match request_end_locked_in_tx(&mut tx, StatementLog::Off, None, &first, deadline)
        .await
        .expect("the first request")
    {
        EndRequestOutcome::Recorded { window_ends_at } => window_ends_at,
        EndRequestOutcome::NothingWritten(answer) => panic!("expected a record, got {answer:?}"),
    };
    let second = end_command(&h, run);
    let (answer, ()) = tokio::join!(
        request_end(&h.pool, StatementLog::Off, None, None, &second),
        async {
            let _waits = wait_until_blocked_by(&observer, requester, LockWait::AnyLock).await;
            tx.commit(deadline).await.expect("commit the first request");
        }
    );
    assert!(
        matches!(answer, Ok(EndRequestAnswer::AlreadyRequested { window_ends_at }) if window_ends_at == window),
        "got {answer:?}"
    );
    assert_eq!(
        accept_answers(&observer, run).await.len(),
        1,
        "one end request"
    );
    h.teardown().await;
}

#[tokio::test]
async fn an_end_request_that_waits_for_the_run_end_is_refused_as_ended() {
    let h = signals_fixture().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let observer = h.db.connect().await;
    let ender = Holder::connect(h.db.url()).await;
    ender.begin().await;
    let ended: String = ender
        .query(
            "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
            &[&run, &h.workflow_class_id],
        )
        .await
        .first()
        .map(|row| row.get(0))
        .expect("a status");
    assert_eq!(ended, "ENDED");
    let command = end_command(&h, run);
    let (answer, ()) = tokio::join!(
        request_end(&h.pool, StatementLog::Off, None, None, &command),
        async {
            let _waits = wait_until_blocked_by(&observer, ender.pid(), LockWait::AnyLock).await;
            ender.commit().await;
        }
    );
    assert!(
        matches!(
            answer,
            Err(EndRequestError::Refused(
                EndRequestRefusal::RunAlreadyEnded { .. }
            ))
        ),
        "got {answer:?}"
    );
    assert!(accept_answers(&observer, run).await.is_empty());
    h.teardown().await;
}

#[tokio::test]
async fn a_run_end_that_waits_for_a_held_end_request_records_the_request_as_not_consumed() {
    let h = signals_fixture().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let observer = h.db.connect().await;
    let command = end_command(&h, run);
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let requester = pid_in(&mut tx, deadline).await;
    let recorded = request_end_locked_in_tx(&mut tx, StatementLog::Off, None, &command, deadline)
        .await
        .expect("the request");
    assert!(matches!(recorded, EndRequestOutcome::Recorded { .. }));
    let ender = Holder::connect(h.db.url()).await;
    ender.begin().await;
    let class = h.workflow_class_id;
    let params: [&(dyn ToSql + Sync); 2] = [&run, &class];
    let ending = ender.query(
        "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
        &params,
    );
    let (rows, ()) = tokio::join!(ending, async {
        let _waits = wait_until_blocked_by(&observer, requester, LockWait::AnyLock).await;
        tx.commit(deadline).await.expect("commit the request");
    });
    let ended: String = rows.first().map(|row| row.get(0)).expect("a status");
    assert_eq!(ended, "ENDED");
    ender.commit().await;
    let not_consumed = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_events WHERE workflow_run_id = $1 AND kind = 4",
        &[&run],
    )
    .await;
    assert_eq!(not_consumed, 1, "the end request signal, not consumed");
    h.teardown().await;
}
