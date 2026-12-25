//! Races of a send with its own refused repeat. The client lost the connection of the first
//! copy, so the first copy can still run, or start later, when the repeat is refused. The
//! refusal must not say that nothing is written while that is so.
//!
//! The call lock (`LOCK_NS_CALL`) decides it: each copy holds it to the end of its commit.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::pin::pin;
use std::time::Duration;

use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{count, wait_until_blocked_by, Holder, LockWait};
use super::task_support::{plain_item, PLAIN_TASK};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{
    send_task_batch_with_lineage, NoticeDrain, SendMode, SendTaskBatchAnswer, SendTaskError,
};
use crate::broker::repeat::{
    repeat_task_send_batch, RepeatOutcome, RepeatSendError, UnsettledFirstCopy,
};
use crate::broker::send_in_one_statement::{
    send_in_one_statement, NotWritten, OneStatementRequest, OneStatementSend, StatementForm,
};
use crate::core::defaults::{LOCK_NS_CALL, MAX_CLIENT_CLOCK_SKEW_SECS};
use crate::core::history::enqueue::{
    prepare_task_send_batch, PrepareSendConfig, PreparedTaskSendBatch, TaskSendBatch,
};
use crate::test_support::task_send_fixture::TaskSendFixture;

const LOG: StatementLog = StatementLog::Off;
const DRAIN: NoticeDrain<'static> = NoticeDrain::LeaveInOutbox;

/// The two forms of the statement, each with a priority that no other send of the test uses. Two
/// fixtures of one test share a database, so the rounds of a test share one fixture.
const ROUNDS: [(StatementForm, i16); 2] = [(StatementForm::ByCount, 37), (StatementForm::List, 38)];

/// The pair of a route and `priority` that the first send of a call writes. A session that holds
/// it uncommitted keeps the send behind its call lock and before its commit.
fn hold_the_route_pair(priority: i16) -> String {
    format!(
        "INSERT INTO horsies.horsies_route_priorities (route_id, priority) \
         SELECT r.route_id, {priority} \
         FROM horsies.horsies_task_names t \
         JOIN horsies.horsies_claim_routes r \
           ON r.kind = 1 AND r.queue_id = t.queue_id AND r.execution_mode = t.execution_mode \
         WHERE t.name = 'plain_task'"
    )
}

/// The task `from` is called `to` in the registry. A task with another name is not registered, so
/// a repeat of its send is refused.
fn renamed(from: &str, to: &str) -> String {
    format!(
        "SET session_replication_role = replica; \
         UPDATE horsies.horsies_task_names SET name = '{to}' WHERE name = '{from}'; \
         RESET session_replication_role"
    )
}

/// A fixture whose pool knows the retention class, from a send of the transaction: the one
/// statement is not asked before that.
async fn warm_fixture() -> TaskSendFixture {
    let fx = TaskSendFixture::new().await;
    let batch = TaskSendBatch::new(vec![plain_item(&fx, "warm")]);
    let prepared =
        prepare_task_send_batch(&batch, &PrepareSendConfig::default()).expect("a valid send");
    let _sent =
        send_task_batch_with_lineage(&fx.core, LOG, DRAIN, &prepared, None, SendMode::Fresh)
            .await
            .expect("the first send of the pool");
    fx
}

/// A call of one item with an id of the present test clock.
async fn call_of_one(fx: &TaskSendFixture, priority: i16) -> (Uuid, PreparedTaskSendBatch) {
    let id = fx.mint_id_at_db_now().await;
    let mut item = plain_item(fx, "late-send");
    item.task_run_id = Some(id);
    item.priority = priority;
    let batch = prepare_task_send_batch(
        &TaskSendBatch::new(vec![item]),
        &PrepareSendConfig::default(),
    )
    .expect("a valid send");
    (id, batch)
}

async fn first_copy(
    fx: &TaskSendFixture,
    batch: &PreparedTaskSendBatch,
    form: StatementForm,
) -> OneStatementSend {
    let request = OneStatementRequest {
        items: &batch.items,
        made_with: None,
        lineage: None,
        mode: SendMode::Fresh,
        form,
    };
    send_in_one_statement(&fx.core, LOG, DRAIN, request)
        .await
        .expect("the statement answers")
}

async fn repeated(
    fx: &TaskSendFixture,
    batch: &PreparedTaskSendBatch,
) -> Result<RepeatOutcome<SendTaskBatchAnswer>, RepeatSendError> {
    repeat_task_send_batch(&fx.core, LOG, DRAIN, batch).await
}

/// What a repeat whose task is not registered says about the first copy.
async fn refused_repeat(fx: &TaskSendFixture, batch: &PreparedTaskSendBatch) -> UnsettledFirstCopy {
    match repeated(fx, batch).await {
        Err(RepeatSendError::RefusedWhileFirstCanCommit { first, .. }) => first,
        other => panic!("the first copy can still commit: {other:?}"),
    }
}

async fn is_written(observer: &Client, run: Uuid) -> bool {
    let runs = "SELECT count(*) FROM horsies.horsies_task_runs WHERE id = $1";
    count(observer, runs, &[&run]).await == 1
}

/// How many sessions of this database hold a call lock.
async fn call_locks(observer: &Client) -> i64 {
    let class = i64::from(LOCK_NS_CALL);
    let locks = "SELECT count(*) FROM pg_locks l JOIN pg_database d ON d.oid = l.database \
                 WHERE d.datname = current_database() AND l.locktype = 'advisory' \
                   AND l.classid::bigint = $1 AND l.objsubid = 2 AND l.granted";
    count(observer, locks, &[&class]).await
}

/// The first copy waits behind a row while its repeat is refused, and commits after that.
#[tokio::test]
async fn a_repeat_that_is_refused_while_the_first_copy_runs_does_not_say_that_nothing_is_written() {
    let fx = warm_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    for (form, priority) in ROUNDS {
        let holder = Holder::connect(fx.pool.url()).await;
        let (run, batch) = call_of_one(&fx, priority).await;
        holder.begin().await;
        holder.batch(&hold_the_route_pair(priority)).await;
        let mut first = pin!(first_copy(&fx, &batch, form));
        tokio::select! {
            biased;
            answer = &mut first => panic!("the first copy waits for the row: {answer:?}"),
            _blocked = wait_until_blocked_by(&observer, holder.pid(), LockWait::AnyLock) => {}
        }
        observer
            .batch_execute(&renamed(PLAIN_TASK, "gone"))
            .await
            .expect("the task leaves the registry");

        assert_eq!(
            refused_repeat(&fx, &batch).await,
            UnsettledFirstCopy::StillRuns
        );

        holder.rollback().await;
        let answer = first.await;
        assert!(matches!(answer, OneStatementSend::Sent(_)), "{answer:?}");
        assert!(is_written(&observer, run).await, "the late commit");
        let found = repeated(&fx, &batch).await.expect("the run answers");
        assert!(
            matches!(
                found,
                RepeatOutcome::Repaired {
                    first_call_committed: true,
                    ..
                }
            ),
            "{found:?}"
        );
        observer
            .batch_execute(&renamed("gone", PLAIN_TASK))
            .await
            .expect("the task comes back for the next round");
    }
}

/// The first copy did not start yet. It can until its id is too old; after that it writes
/// nothing, and the refusal of a repeat is final.
#[tokio::test]
async fn a_refusal_is_final_only_when_the_first_copy_is_too_old_to_start() {
    let fx = warm_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    for (form, priority) in ROUNDS {
        let (run, batch) = call_of_one(&fx, priority).await;
        let sent_at = fx.db_now().await;
        observer
            .batch_execute(&renamed(PLAIN_TASK, "gone"))
            .await
            .expect("the task leaves the registry");
        let UnsettledFirstCopy::MayArrive { final_from } = refused_repeat(&fx, &batch).await else {
            panic!("no copy runs");
        };
        let window = chrono::Duration::seconds(MAX_CLIENT_CLOCK_SKEW_SECS);
        assert!(
            (final_from - (sent_at + window)).abs() < chrono::Duration::seconds(5),
            "{final_from}"
        );

        let _now = fx.advance_clock(Duration::from_secs(301)).await;
        fx.ensure_coverage_now().await;
        let end = repeated(&fx, &batch).await;
        assert!(
            matches!(
                end,
                Err(RepeatSendError::Send(
                    SendTaskError::TaskNotRegistered { .. }
                ))
            ),
            "{end:?}"
        );
        observer
            .batch_execute(&renamed("gone", PLAIN_TASK))
            .await
            .expect("the task comes back");
        let late = first_copy(&fx, &batch, form).await;
        assert!(
            matches!(late, OneStatementSend::NotWritten(NotWritten::AtTheServer)),
            "the statement ran, and the age of the id stopped it: {late:?}"
        );
        let (_young, fresh) = call_of_one(&fx, priority).await;
        let control = first_copy(&fx, &fresh, form).await;
        assert!(
            matches!(control, OneStatementSend::Sent(_)),
            "the same send with a young id: {control:?}"
        );
        assert!(!is_written(&observer, run).await);
    }
}

/// A send by a transaction holds the call lock from its first statement, so a repeat sees a
/// commit that hangs. A repeat holds it too when it commits, for the repeat after it.
#[tokio::test]
async fn a_send_by_a_transaction_holds_the_call_lock_until_it_ends() {
    let fx = warm_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    for (mode, priority) in [(SendMode::Fresh, 37), (SendMode::Repeat, 38)] {
        let holder = Holder::connect(fx.pool.url()).await;
        let (run, batch) = call_of_one(&fx, priority).await;
        holder.begin().await;
        holder.batch(&hold_the_route_pair(priority)).await;
        let send = send_task_batch_with_lineage(&fx.core, LOG, DRAIN, &batch, None, mode);
        let mut send = pin!(send);
        tokio::select! {
            biased;
            answer = &mut send => panic!("the send waits for the row: {answer:?}"),
            _blocked = wait_until_blocked_by(&observer, holder.pid(), LockWait::AnyLock) => {}
        }
        assert_eq!(call_locks(&observer).await, 1, "{mode:?}");
        holder.rollback().await;
        let _answer = send.await.expect("the send commits");
        assert_eq!(call_locks(&observer).await, 0, "{mode:?}");
        assert!(is_written(&observer, run).await);
    }
}

/// Another copy holds the lock, so the repeat only tried it. It waits before its commit: a
/// copy that commits without the lock would be hidden from the next repeat.
#[tokio::test]
async fn a_repeat_beside_another_copy_waits_for_the_call_lock_before_it_commits() {
    let fx = warm_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let holder = Holder::connect(fx.pool.url()).await;
    let (run, batch) = call_of_one(&fx, 37).await;
    holder.begin().await;
    let _locked = holder
        .query(
            "SELECT pg_advisory_xact_lock($1, hashtext($2::uuid::text))",
            &[&LOCK_NS_CALL, &run],
        )
        .await;
    let mut repeat = pin!(repeated(&fx, &batch));
    tokio::select! {
        biased;
        answer = &mut repeat => panic!("the repeat waits for the lock: {answer:?}"),
        _blocked = wait_until_blocked_by(&observer, holder.pid(), LockWait::Advisory) => {}
    }
    assert!(!is_written(&observer, run).await, "nothing is committed");
    holder.rollback().await;
    let answer = repeat.await.expect("the repeat sends");
    assert!(
        matches!(
            answer,
            RepeatOutcome::Repaired {
                first_call_committed: false,
                ..
            }
        ),
        "{answer:?}"
    );
    assert!(is_written(&observer, run).await);
}
