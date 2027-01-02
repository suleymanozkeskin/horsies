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
use perennial_core_model::core::defaults::{
    LOCK_NS_CALL, LOCK_NS_ID_RANGE, MAX_CLIENT_CLOCK_SKEW_SECS,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task_batch_with_lineage, NoticeDrain, SendMode, SendTaskBatchAnswer, SendTaskError,
};
use perennial_core_store::broker::repeat::{
    repeat_task_send_batch, NotCommittedCause, RepeatOutcome, RepeatSendError, RepeatWrite,
    UnsettledFirstCopy,
};
use perennial_core_store::broker::send_in_one_statement::{
    send_in_one_statement, NotWritten, OneStatementRequest, OneStatementSend, StatementForm,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send_batch, PrepareSendConfig, PreparedTaskSendBatch, TaskSendBatch,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

const LOG: StatementLog = StatementLog::Off;
const DRAIN: NoticeDrain<'static> = NoticeDrain::LeaveInOutbox;

/// The two forms of the statement. Two fixtures of one test share a database, so the rounds of a
/// test share one fixture.
const FORMS: [StatementForm; 2] = [StatementForm::ByCount, StatementForm::List];

/// Holds the id range of `run` in the transaction of `holder`, as the close of the range does. The
/// admission of a send of `run` waits for it: behind the call lock of the send, and before its
/// first write.
async fn hold_the_id_range(fx: &TaskSendFixture, holder: &Holder, run: Uuid) {
    let held = holder
        .query(
            "SELECT pg_advisory_xact_lock($1, p.range_id) \
             FROM perennial.perennial_partition_ranges p \
             WHERE p.retention_class_id = $2 AND p.lower_id <= $3 AND p.upper_id > $3",
            &[&LOCK_NS_ID_RANGE, &fx.period_14d_class, &run],
        )
        .await;
    assert_eq!(held.len(), 1, "the range of {run}");
}

/// The pair of a route and `priority` that the first send of a transaction with it writes. A
/// session that holds it uncommitted keeps the send behind its call lock and before its commit.
fn hold_the_route_pair(priority: i16) -> String {
    format!(
        "INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
         SELECT r.route_id, {priority} \
         FROM perennial.perennial_task_names t \
         JOIN perennial.perennial_claim_routes r \
           ON r.kind = 1 AND r.queue_id = t.queue_id AND r.execution_mode = t.execution_mode \
         WHERE t.name = 'plain_task'"
    )
}

/// The task `from` is called `to` in the registry. A task with another name is not registered, so
/// a repeat of its send is refused.
fn renamed(from: &str, to: &str) -> String {
    format!(
        "SET session_replication_role = replica; \
         UPDATE perennial.perennial_task_names SET name = '{to}' WHERE name = '{from}'; \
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

/// A call of one item with an id of the present test clock. Its route has the priority of the
/// item, because the first send of the fixture had it.
async fn call_of_one(fx: &TaskSendFixture) -> (Uuid, PreparedTaskSendBatch) {
    let priority = plain_item(fx, "late-send").priority;
    call_with_priority(fx, priority).await
}

/// As [`call_of_one`], with the priority `priority`.
async fn call_with_priority(fx: &TaskSendFixture, priority: i16) -> (Uuid, PreparedTaskSendBatch) {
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
        made_with: &fx.plain_task,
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
    repeat_task_send_batch(&fx.core, LOG, DRAIN, batch, RepeatWrite::Allowed).await
}

/// The repeat of a call with remembered options that the registry does not have now.
async fn repeated_with_other_options(
    fx: &TaskSendFixture,
    batch: &PreparedTaskSendBatch,
) -> Result<RepeatOutcome<SendTaskBatchAnswer>, RepeatSendError> {
    let write = RepeatWrite::OptionsOfDefinitionDiffer;
    repeat_task_send_batch(&fx.core, LOG, DRAIN, batch, write).await
}

/// What a repeat whose task is not registered says about the first copy.
async fn refused_repeat(fx: &TaskSendFixture, batch: &PreparedTaskSendBatch) -> UnsettledFirstCopy {
    match repeated(fx, batch).await {
        Err(RepeatSendError::RefusedWhileFirstCanCommit { first, .. }) => first,
        other => panic!("the first copy can still commit: {other:?}"),
    }
}

async fn is_written(observer: &Client, run: Uuid) -> bool {
    let runs = "SELECT count(*) FROM perennial.perennial_task_runs WHERE id = $1";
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

/// Waits until `waiting` sessions wait for a call lock.
async fn until_call_locks_are_waited_for(observer: &Client, waiting: i64) {
    let class = i64::from(LOCK_NS_CALL);
    let locks = "SELECT count(*) FROM pg_locks l JOIN pg_database d ON d.oid = l.database \
                 WHERE d.datname = current_database() AND l.locktype = 'advisory' \
                   AND l.classid::bigint = $1 AND l.objsubid = 2 AND NOT l.granted";
    tokio::time::timeout(Duration::from_secs(20), async {
        while count(observer, locks, &[&class]).await != waiting {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the sessions wait for the call lock");
}

/// Whether the repeat of `batch` found a first copy that committed.
fn first_copy_had_committed(
    answer: Result<RepeatOutcome<SendTaskBatchAnswer>, RepeatSendError>,
) -> bool {
    match answer.expect("the repeat answers") {
        RepeatOutcome::Repaired {
            first_call_committed,
            ..
        } => first_call_committed,
        other @ (RepeatOutcome::RefusedFirstCallNotCommitted { .. }
        | RepeatOutcome::OutcomeUnknowable { .. }) => {
            panic!("the repeat gives the runs of the call: {other:?}")
        }
    }
}

/// The first copy waits for its id range, and the registry changes so that a repeat would be refused.
/// The repeat waits for the end of the first copy and gives its run: a refusal would be false.
#[tokio::test]
async fn a_repeat_beside_a_first_copy_that_runs_waits_for_it_and_gives_its_run() {
    let fx = warm_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    for form in FORMS {
        let holder = Holder::connect(fx.pool.url()).await;
        let (run, batch) = call_of_one(&fx).await;
        holder.begin().await;
        hold_the_id_range(&fx, &holder, run).await;
        let mut first = pin!(first_copy(&fx, &batch, form));
        tokio::select! {
            biased;
            answer = &mut first => panic!("the first copy waits for its range: {answer:?}"),
            _blocked = wait_until_blocked_by(&observer, holder.pid(), LockWait::AnyLock) => {}
        }
        observer
            .batch_execute(&renamed(PLAIN_TASK, "gone"))
            .await
            .expect("the task leaves the registry");
        let mut repeat = pin!(repeated(&fx, &batch));
        tokio::select! {
            biased;
            answer = &mut repeat => panic!("the repeat waits for the first copy: {answer:?}"),
            () = until_call_locks_are_waited_for(&observer, 1) => {}
        }

        holder.rollback().await;
        let (sent, found) = tokio::join!(first, repeat);
        assert!(matches!(sent, OneStatementSend::Sent(_)), "{sent:?}");
        assert!(is_written(&observer, run).await, "the first copy committed");
        assert!(first_copy_had_committed(found));
        observer
            .batch_execute(&renamed("gone", PLAIN_TASK))
            .await
            .expect("the task comes back for the next round");
    }
}

/// Another copy holds the call lock and ends without a commit, while two repeats of the call come.
/// The first repeat writes the run. The second one meets a registry without the task, and the id is
/// too old for a late first copy, so its own refusal would be final: it must wait for the first
/// repeat and give its run.
#[tokio::test]
async fn two_repeats_of_one_call_give_one_run_and_no_false_refusal() {
    let fx = warm_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let first = Holder::connect(fx.pool.url()).await;
    let row = Holder::connect(fx.pool.url()).await;
    let (run, batch) = call_with_priority(&fx, 37).await;
    let _now = fx.advance_clock(Duration::from_secs(301)).await;
    fx.ensure_coverage_now().await;
    first.begin().await;
    let _locked = first
        .query(
            "SELECT pg_advisory_xact_lock($1, hashtext($2::uuid::text))",
            &[&LOCK_NS_CALL, &run],
        )
        .await;
    row.begin().await;
    row.batch(&hold_the_route_pair(37)).await;

    let mut writes = pin!(repeated(&fx, &batch));
    tokio::select! {
        biased;
        answer = &mut writes => panic!("the repeat waits for the first copy: {answer:?}"),
        () = until_call_locks_are_waited_for(&observer, 1) => {}
    }
    first.rollback().await;
    tokio::select! {
        biased;
        answer = &mut writes => panic!("the repeat waits for the row: {answer:?}"),
        _blocked = wait_until_blocked_by(&observer, row.pid(), LockWait::AnyLock) => {}
    }
    observer
        .batch_execute(&renamed(PLAIN_TASK, "gone"))
        .await
        .expect("the task leaves the registry");
    let mut refused = pin!(repeated(&fx, &batch));
    tokio::select! {
        biased;
        answer = &mut refused => panic!("a refusal beside a repeat that writes: {answer:?}"),
        () = until_call_locks_are_waited_for(&observer, 1) => {}
    }

    row.rollback().await;
    let (written, found) = tokio::join!(writes, refused);
    assert!(
        !first_copy_had_committed(written),
        "the first copy wrote nothing"
    );
    assert!(
        first_copy_had_committed(found),
        "the run of the other repeat"
    );
    assert!(is_written(&observer, run).await);
}

/// The first copy did not start yet. It can until its id is too old; after that it writes
/// nothing, and the refusal of a repeat is final.
#[tokio::test]
async fn a_refusal_is_final_only_when_the_first_copy_is_too_old_to_start() {
    let fx = warm_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    for form in FORMS {
        let (run, batch) = call_of_one(&fx).await;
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
        let (_young, fresh) = call_of_one(&fx).await;
        let control = first_copy(&fx, &fresh, form).await;
        assert!(
            matches!(control, OneStatementSend::Sent(_)),
            "the same send with a young id: {control:?}"
        );
        assert!(!is_written(&observer, run).await);
    }
}

/// The id is young, so the first copy can still arrive and write the options of the call.
#[tokio::test]
async fn a_repeat_whose_options_differ_says_that_a_first_copy_with_a_young_id_may_arrive() {
    let fx = warm_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let (run, batch) = call_of_one(&fx).await;

    let answer = repeated_with_other_options(&fx, &batch).await;
    assert!(
        matches!(
            &answer,
            Err(RepeatSendError::RefusedWhileFirstCanCommit {
                refusal: SendTaskError::OptionsOfDefinitionDiffer { task_name },
                first: UnsettledFirstCopy::MayArrive { .. },
            }) if task_name == PLAIN_TASK
        ),
        "{answer:?}"
    );
    assert!(!is_written(&observer, run).await, "the repeat wrote a run");
}

/// No copy can start after the window of the id. The last repeat is the control: the same call
/// is written when its options may be written.
#[tokio::test]
async fn a_repeat_whose_options_differ_says_not_committed_after_the_window_of_the_id() {
    let fx = warm_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let (run, batch) = call_of_one(&fx).await;
    let _now = fx.advance_clock(Duration::from_secs(301)).await;
    fx.ensure_coverage_now().await;

    let answer = repeated_with_other_options(&fx, &batch).await;
    assert!(
        matches!(
            answer,
            Ok(RepeatOutcome::RefusedFirstCallNotCommitted {
                cause: NotCommittedCause::OptionsOfDefinitionDiffer,
            })
        ),
        "{answer:?}"
    );
    assert!(!is_written(&observer, run).await, "the repeat wrote a run");

    let control = repeated(&fx, &batch).await;
    assert!(
        matches!(
            control,
            Ok(RepeatOutcome::Repaired {
                first_call_committed: false,
                ..
            })
        ),
        "{control:?}"
    );
    assert!(is_written(&observer, run).await, "the control wrote no run");
}

/// The run of the first copy answers the call. The options of the registry do not matter then.
#[tokio::test]
async fn a_repeat_whose_options_differ_answers_with_the_run_of_a_committed_first_copy() {
    let fx = warm_fixture().await;
    let (_run, batch) = call_of_one(&fx).await;
    let first = first_copy(&fx, &batch, StatementForm::ByCount).await;
    assert!(matches!(first, OneStatementSend::Sent(_)), "{first:?}");

    let answer = repeated_with_other_options(&fx, &batch).await;
    assert!(
        matches!(
            answer,
            Ok(RepeatOutcome::Repaired {
                first_call_committed: true,
                ..
            })
        ),
        "{answer:?}"
    );
}

/// A send by a transaction holds the call lock from its first statement, so a repeat sees a
/// commit that hangs. A repeat holds it too when it commits, for the repeat after it.
#[tokio::test]
async fn a_send_by_a_transaction_holds_the_call_lock_until_it_ends() {
    let fx = warm_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    for (mode, priority) in [(SendMode::Fresh, 37), (SendMode::Repeat, 38)] {
        let holder = Holder::connect(fx.pool.url()).await;
        let (run, batch) = call_with_priority(&fx, priority).await;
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

/// Another copy holds the lock, so the repeat waits for it before it locks or writes a row: then no
/// two copies of a call can wait for each other.
#[tokio::test]
async fn a_repeat_waits_for_the_call_lock_before_it_touches_a_row() {
    let fx = warm_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let holder = Holder::connect(fx.pool.url()).await;
    let (run, batch) = call_of_one(&fx).await;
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
    let class = i64::from(LOCK_NS_CALL);
    let locks_of_rows = "SELECT count(*) FROM pg_locks l \
         JOIN pg_locks w ON w.pid = l.pid AND w.locktype = 'advisory' AND NOT w.granted \
         JOIN pg_database d ON d.oid = w.database \
         WHERE d.datname = current_database() AND w.classid::bigint = $1 AND w.objsubid = 2 \
           AND l.locktype = 'relation' AND l.mode IN ('RowShareLock', 'RowExclusiveLock')";
    assert_eq!(count(&observer, locks_of_rows, &[&class]).await, 0);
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
