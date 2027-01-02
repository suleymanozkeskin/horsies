//! Live PostgreSQL tests of waits for many replies of one receiver: the statements of a
//! wake-up do not grow with the replies, and each member gets the reply to its signal.
//! The tests write the signals and the replies of the receiver themselves.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::answers::{
    load_answer_sizes_in_tx, AnswerInserts, AnswerSizes, AnsweredWait, MemberPosition,
};
use super::many_runs_tests::{
    all_of, completes, first_of, harness, suspends, SeenAll, SeenFirst, MANY, WAITER,
};
use super::*;
use crate::durable::journal_state::StoredChangeAnswer;
use crate::durable_test_support::graph_harness::{plain_stored, GraphTestHarness};
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_db::db_test_support::errors::test_deadline;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::test_support::partitions::covered_workflow_range;

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("many_replies_tests_checkout", "SELECT 1", &[]);

/// The workflow of the receiver. No test runs a wake-up of it.
const RECEIVER: &str = "wf.main";

/// Starts a receiver that holds the signals 1 to `signals`. The number of a signal is
/// its identity too.
async fn receiver_of(h: &GraphTestHarness, signals: i32) -> WorkflowRunLocation {
    let receiver = WorkflowRunLocation {
        workflow_run_id: h.start_graph(RECEIVER, 1, b"{}").await,
        retention_class_id: h.workflow_class_id,
    };
    let _covered = covered_workflow_range(&h.pool, h.workflow_class_id, chrono::Utc::now()).await;
    let _written =
        h.db.client()
            .execute(
                "INSERT INTO perennial.perennial_workflow_run_signals \
                     (workflow_run_id, dedup_digest, request_id, payload_digest, signal_seq, \
                      arrived_at, signal_name_id, retention_class_id, accept_answer, payload) \
                 SELECT $1, lpad(to_hex(n), 32, '0')::uuid, gen_random_uuid(), \
                        md5('1')::uuid, n, now(), 1, $2, 1, '\\x0031'::bytea \
                 FROM generate_series(1, $3::integer) AS n",
                &[
                    &receiver.workflow_run_id,
                    &receiver.retention_class_id,
                    &signals,
                ],
            )
            .await
            .expect("write the signals");
    receiver
}

/// Writes the replies of `receiver` to `signals`, in this order. The value of a reply is
/// the number of its signal, and the step that replied has the place of the reply.
async fn reply_to(h: &GraphTestHarness, receiver: WorkflowRunLocation, signals: &[i32]) {
    let _covered = covered_workflow_range(&h.pool, h.workflow_class_id, chrono::Utc::now()).await;
    let _written =
        h.db.client()
            .execute(
                "WITH reply AS ( \
                     SELECT n, place::integer FROM unnest($3::integer[]) \
                         WITH ORDINALITY AS u(n, place) \
                 ), replied AS ( \
                     INSERT INTO perennial.perennial_workflow_run_signal_replies \
                         (workflow_run_id, dedup_digest, signal_seq, replied_at, step_seq, \
                          retention_class_id) \
                     SELECT $1, lpad(to_hex(n), 32, '0')::uuid, n, now(), place, $2 FROM reply \
                 ) \
                 INSERT INTO perennial.perennial_workflow_run_steps \
                     (workflow_run_id, step_seq, retention_class_id, span_id, kind, state, segment, \
                      input_digest, started_at, ended_at, recorded_at, ended_rank, static_input, \
                      wake_up_span_id, envelope) \
                 SELECT $1, place, $2, perennial.perennial_step_span_id($1, place), \
                        10::smallint, 4::smallint, 1, \
                        lpad(to_hex(n), 32, '0')::uuid, now(), now(), now(), place, \
                        '\\x00'::bytea, 1, '\\x00'::bytea || convert_to(n::text, 'UTF8') \
                 FROM reply",
                &[
                    &receiver.workflow_run_id,
                    &receiver.retention_class_id,
                    &signals,
                ],
            )
            .await
            .expect("write the replies");
}

/// The members that wait for the replies to the signals 1 to `signals`.
fn replies_of(receiver: WorkflowRunLocation, signals: i32) -> Vec<WaitMemberRequest> {
    (1..=signals)
        .map(|signal| {
            WaitMemberRequest::Change(ChangeOfMemberRequest::Reply {
                receiver: WorkflowRunTarget::Known(receiver),
                dedup_digest: Uuid::from_u128(u128::from(signal.unsigned_abs())),
            })
        })
        .collect()
}

/// The answer of the member that waits for the reply to `signal`.
fn reply(receiver: WorkflowRunLocation, signal: i32) -> ChangeAnswer {
    ChangeAnswer::Replied {
        stored_value: plain_stored(signal.to_string().as_bytes()),
        codec_root: receiver.workflow_run_id,
    }
}

/// The count of members of a wait whose members the call does not read.
fn many() -> i32 {
    i32::try_from(MANY).expect("a small count")
}

/// The statements of the first wake-up after the call of a wait for first on `signals`
/// replies that did not come.
async fn statements_with_no_reply(h: &GraphTestHarness, signals: i32) -> u64 {
    let members = replies_of(receiver_of(h, signals).await, signals);
    let _run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenFirst::default();
    suspends(h, first_of(&members, &seen)).await;
    let before = h.pool.statements_sent();
    suspends(h, first_of(&members, &seen)).await;
    h.pool.statements_sent() - before
}

#[tokio::test]
async fn the_statements_of_a_wake_up_do_not_grow_with_the_replies_that_did_not_come() {
    let h = harness().await;
    // The first wait fills the caches of the pool.
    let _with_cold_caches = statements_with_no_reply(&h, many()).await;
    let few = statements_with_no_reply(&h, many()).await;
    let more = statements_with_no_reply(&h, 10 * many()).await;
    assert_eq!(few, more, "{} and {} signals", many(), 10 * many());
}

/// The statements of the wake-up that ends a wait for all on `signals` replies, which
/// all came. The receiver does not hold the signal of the last member.
async fn statements_with_each_reply(h: &GraphTestHarness, signals: i32) -> u64 {
    let receiver = receiver_of(h, signals).await;
    let members = replies_of(receiver, signals + 1);
    let _run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenAll::default();
    suspends(h, all_of(&members, &seen)).await;
    let every: Vec<i32> = (1..=signals).collect();
    reply_to(h, receiver, &every).await;
    let before = h.pool.statements_sent();
    completes(h, all_of(&members, &seen)).await;
    let statements = h.pool.statements_sent() - before;

    let answer = seen.lock().expect("seen").take();
    let Some(WaitAllAnswer::AllEnded { members: answers }) = answer else {
        panic!("expected the answer of each member, got {answer:?}");
    };
    let expected: Vec<WaitAllMemberAnswer> = every
        .into_iter()
        .map(|signal| reply(receiver, signal))
        .chain([ChangeAnswer::ReplySignalNotFound])
        .map(WaitAllMemberAnswer::Change)
        .collect();
    assert_eq!(answers, expected);
    statements
}

#[tokio::test]
async fn each_member_of_a_wait_for_all_gets_its_reply_with_the_same_statements_for_any_number() {
    let h = harness().await;
    let _with_cold_caches = statements_with_each_reply(&h, many()).await;
    let few = statements_with_each_reply(&h, many()).await;
    let more = statements_with_each_reply(&h, 3 * many()).await;
    assert_eq!(few, more, "{} and {} replies", many(), 3 * many());
}

/// The receiver replied to signal 3 before signal 2. The rule is the order of the
/// members on one run, not the order of the replies.
#[tokio::test]
async fn the_first_member_with_a_reply_answers_a_wait_for_first() {
    let h = harness().await;
    let receiver = receiver_of(&h, many()).await;
    let members = replies_of(receiver, many());
    let _run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenFirst::default();
    suspends(&h, first_of(&members, &seen)).await;
    reply_to(&h, receiver, &[3, 2]).await;
    completes(&h, first_of(&members, &seen)).await;
    assert_eq!(
        seen.lock().expect("seen").take(),
        Some(WaitFirstAnswer::Changed {
            member: 1,
            answer: reply(receiver, 2),
        })
    );
}

/// More than half of the bytes of one insert, so each insert takes one of them.
const LARGE_ANSWER_BYTES: usize = 5_000_000;

/// The worker does not hold every large answer at once, and no answer is lost.
#[tokio::test]
async fn large_answers_go_to_the_database_in_more_than_one_insert() {
    let h = harness().await;
    let wait = AnsweredWait {
        workflow_run_id: h.start_graph(WAITER, 1, b"{}").await,
        step_seq: 1,
        answered_at: Utc::now(),
    };
    let large = StoredChangeAnswer::Replied {
        stored_value: vec![7; LARGE_ANSWER_BYTES],
        codec_root: wait.workflow_run_id,
    };
    let (log, deadline) = (StatementLog::Off, test_deadline());
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a pool connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("a transaction");

    let mut inserts = AnswerInserts::of(wait);
    let mut added = AnswerSizes::default();
    let before = h.pool.statements_sent();
    for index in 0..3 {
        let member = MemberPosition::of_index(index).expect("a member position");
        let bytes = inserts.add_in(&mut tx, log, member, &large, deadline).await;
        added.insert(index, bytes.expect("add the answer"));
    }
    inserts
        .finish_in(&mut tx, log, deadline)
        .await
        .expect("store the last answer");
    assert_eq!(h.pool.statements_sent() - before, 3);
    let run = wait.workflow_run_id;
    let stored = load_answer_sizes_in_tx(&mut tx, log, run, wait.step_seq, deadline).await;
    assert_eq!(stored.expect("read the sizes"), added);
    let _ended = tx.rollback(deadline).await;
}
