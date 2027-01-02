//! Races of a read of another run against its retention: the purge of the run
//! and the drop of its id range.
//!
//! - A purge deletes every row of a run in one transaction. A read that takes
//!   more than one statement can have it between two of them: the answer is
//!   the refusal of a run that retention dropped, for a wait, for a recorded
//!   read of a state and for one of a published value.
//! - A drop takes every leaf of an id range in one transaction. A wait and a
//!   signal that meet an open drop wait for it and give the same refusal, and
//!   their transactions go on. A drop waits for a transaction that holds the
//!   run leaf. A read that meets a drop between its task leaves and its workflow
//!   leaves does not hold a leaf that the drop takes later.
//!
//! The purge stands in as the deletes of a task run's rows. It holds a table
//! that the read reaches after its first rows, so it commits between two
//! statements of the read. The drop runs its own statements on detached leaves.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::sync::{Arc, Mutex};

use tokio_postgres::types::ToSql;
use uuid::Uuid;

use super::change_waits::{
    begun_attempt_with_a_retry_left, end_in, register, waiters_and_notices, watched,
};
use super::harness::{wait_until_blocked_by, Holder, LockWait};
use super::support::{
    caller_signal, checkout_statement, hand_off, pid_in, signals_fixture, DURABLE, GO,
};
use perennial_core_db::db::IsolationLevel;
use perennial_core_durable::durable::recorded_calls::{
    RecordedRead, RecordedReadRefusal, RecordedReadTarget, RecordedReadWhat,
};
use perennial_core_durable::durable::DurableBodyResult;
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, TaskHandlerOutcome,
};
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::workflow_reads::{
    hold_leaf_in, read_workflow_steps, LeafPresence, WorkflowAbsenceReason,
    WorkflowStepsReadOutcome,
};
use perennial_core_store::history::names::{fact_tables_for_family, TASK_FACT_TABLES};
use perennial_core_store::workflow_engine::change_waiters::{
    read_change_fact_in_tx, ChangeMemberRefusal, MemberFactRead, SeenToken, TaskEndOutcome,
    TaskRunFact, TaskRunLocation, WatchedFact, WorkflowRunFact,
};
use perennial_core_store::workflow_engine::signals::{send_signal, SignalDedup, SignalSendError};
use perennial_core_store::workflow_engine::stored_run::StoredObservedFact;

/// The task of [`begun_attempt_with_a_retry_left`].
const TASK: &str = "t.echo";

/// A task run whose one attempt ended with `outcome`.
async fn ended_task(h: &GraphTestHarness, outcome: TaskHandlerOutcome) -> TaskRunLocation {
    let running = begun_attempt_with_a_retry_left(h).await;
    h.finish_running_attempt(&running, outcome, None).await;
    TaskRunLocation {
        task_run_id: running.claimed.task_run_id,
        retention_class_id: running.claimed.retention_class_id,
    }
}

const fn fact_of(run: TaskRunLocation, fact: TaskRunFact) -> WatchedFact {
    WatchedFact::TaskRun { run, fact }
}

/// Asserts that a wait got the refusal of a run that retention dropped.
fn assert_dropped(read: &MemberFactRead) {
    assert!(
        matches!(
            read,
            MemberFactRead::Refused(ChangeMemberRefusal::RunDroppedByRetention)
        ),
        "got {read:?}"
    );
}

/// Deletes every row of the task run `run` and marks its id range purged, as
/// the purge of a pinned range does.
async fn delete_run(purge: &Holder, run: TaskRunLocation) {
    let key: [&(dyn ToSql + Sync); 2] = [&run.task_run_id, &run.retention_class_id];
    for table in TASK_FACT_TABLES {
        let sql = format!(
            "DELETE FROM perennial.{} WHERE {} = $1 AND retention_class_id = $2",
            table.table_name, table.id_column
        );
        let _rows = purge.execute(&sql, &key).await;
    }
    let marked = purge
        .execute(
            "UPDATE perennial.perennial_partition_ranges \
             SET state = 5, purged_at = perennial.perennial_now() \
             WHERE retention_class_id = $2 AND lower_id <= $1 AND upper_id > $1",
            &key,
        )
        .await;
    assert_eq!(marked, 1, "one id range covers the run");
}

/// Runs `reader` beside a purge of `run` that holds the table `held`: the purge
/// deletes the run when `reader` waits for that table, and commits. Returns the
/// output of `reader`.
async fn beside_a_purge<T>(
    h: &GraphTestHarness,
    run: TaskRunLocation,
    held: &str,
    reader: impl Future<Output = T>,
) -> T {
    let observer = h.db.connect().await;
    let purge = Holder::connect(h.db.url()).await;
    purge.begin().await;
    purge
        .batch(&format!(
            "LOCK TABLE perennial.{held} IN ACCESS EXCLUSIVE MODE"
        ))
        .await;
    let (output, ()) = tokio::join!(reader, async {
        let _reader_waits = wait_until_blocked_by(&observer, purge.pid(), LockWait::Relation).await;
        delete_run(&purge, run).await;
        purge.commit().await;
    });
    output
}

/// An id range whose leaves are detached, as the drop finds them.
struct DetachedRange {
    /// The leaves in the order in which the drop takes them.
    leaves: Vec<String>,
    run: Uuid,
    class: i16,
}

/// Detaches the leaves of the id range of `run`, whose row is in the family
/// table `run_table` in the class `class`.
async fn detach_range_of(
    h: &GraphTestHarness,
    family: RetentionFamily,
    run_table: &str,
    (run, class): (Uuid, i16),
) -> DetachedRange {
    let session = h.db.connect().await;
    let leaf: String = session
        .query_one(
            &format!(
                "SELECT c.relname::text FROM perennial.{run_table} r \
                 JOIN pg_class c ON c.oid = r.tableoid WHERE r.id = $1"
            ),
            &[&run],
        )
        .await
        .expect("the leaf of the run")
        .get(0);
    let suffix = leaf
        .strip_prefix(run_table)
        .expect("a leaf name starts with its table");
    let mut leaves = Vec::new();
    for table in fact_tables_for_family(family) {
        let name = table.table_name;
        session
            .batch_execute(&format!(
                "ALTER TABLE perennial.{name}_c{class} DETACH PARTITION perennial.{name}{suffix}"
            ))
            .await
            .expect("detach a leaf");
        leaves.push(format!("{name}{suffix}"));
    }
    DetachedRange { leaves, run, class }
}

/// Drops the leaves of `range` and marks it dropped, in the open transaction of
/// `dropper`.
async fn drop_leaves_in(dropper: &Holder, range: &DetachedRange) {
    for leaf in &range.leaves {
        dropper
            .batch(&format!("DROP TABLE IF EXISTS perennial.{leaf}"))
            .await;
    }
    let key: [&(dyn ToSql + Sync); 2] = [&range.run, &range.class];
    let marked = dropper
        .execute(
            "UPDATE perennial.perennial_partition_ranges \
             SET state = 4, closed_at = perennial.perennial_now(), dropped_at = perennial.perennial_now() \
             WHERE retention_class_id = $2 AND lower_id <= $1 AND upper_id > $1",
            &key,
        )
        .await;
    assert_eq!(marked, 1, "one id range covers the run");
}

/// Runs `reader` beside the open drop of `range`: the drop commits when
/// `reader` waits for it. Returns the output of `reader`.
async fn beside_an_open_drop<T>(
    h: &GraphTestHarness,
    range: &DetachedRange,
    reader: impl Future<Output = T>,
) -> T {
    let observer = h.db.connect().await;
    let dropper = Holder::connect(h.db.url()).await;
    dropper.begin().await;
    drop_leaves_in(&dropper, range).await;
    let (output, ()) = tokio::join!(reader, async {
        let _reader_waits =
            wait_until_blocked_by(&observer, dropper.pid(), LockWait::Relation).await;
        dropper.commit().await;
    });
    output
}

/// Runs `reader` beside the drop of `range`, a range of workflow runs, that has taken
/// the task leaves and not yet the workflow leaves: it takes those when `reader` waits
/// for it, and commits. Returns the output of `reader`.
async fn beside_a_drop_at_its_workflow_leaves<T>(
    h: &GraphTestHarness,
    range: &DetachedRange,
    reader: impl Future<Output = T>,
) -> T {
    let observer = h.db.connect().await;
    let dropper = Holder::connect(h.db.url()).await;
    dropper.begin().await;
    for leaf in &range.leaves[..TASK_FACT_TABLES.len()] {
        dropper
            .batch(&format!("DROP TABLE IF EXISTS perennial.{leaf}"))
            .await;
    }
    let (output, ()) = tokio::join!(reader, async {
        let _reader_waits =
            wait_until_blocked_by(&observer, dropper.pid(), LockWait::Relation).await;
        drop_leaves_in(&dropper, range).await;
        dropper.commit().await;
    });
    output
}

/// The purge deletes an ended task run after a wait on its end read the row of
/// the run and before it read the end.
#[tokio::test]
async fn an_end_wait_whose_task_run_is_purged_between_its_reads_is_refused_as_dropped() {
    let h = signals_fixture().await;
    let run = ended_task(&h, TaskHandlerOutcome::Completed(b"1".to_vec())).await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let end = fact_of(run, TaskRunFact::End);

    let registration = register(&h, end, SeenToken::NotSeenYet, waiter);
    let read = beside_a_purge(&h, run, "perennial_task_run_ends", registration).await;

    assert_dropped(&read);
    h.teardown().await;
}

/// The purge deletes an ended task run after a wait on one of its published
/// values read the row of the run and before it read the value. No publish and
/// no end can come, so a waiter row would stay until the time bound of the wait.
#[tokio::test]
async fn a_value_wait_whose_task_run_is_purged_between_its_reads_is_refused_as_dropped() {
    let h = signals_fixture().await;
    let run = ended_task(&h, TaskHandlerOutcome::Completed(b"1".to_vec())).await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let value = fact_of(run, TaskRunFact::PublishedValue { value_name_id: 1 });

    let registration = register(&h, value, SeenToken::NotSeenYet, waiter);
    let read = beside_a_purge(&h, run, "perennial_task_run_published_values", registration).await;

    assert_dropped(&read);
    assert_eq!(waiters_and_notices(&h, run.task_run_id, 3).await, (0, 0));
    h.teardown().await;
}

/// The purge deletes a failed task run after a wait read its end and before it
/// read the failure from the stored state.
#[tokio::test]
async fn an_end_wait_whose_failed_task_run_is_purged_before_its_failure_is_read_is_refused() {
    let h = signals_fixture().await;
    let run = ended_task(&h, TaskHandlerOutcome::fail("USER_ERR", "it broke")).await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let end = fact_of(run, TaskRunFact::End);

    let registration = register(&h, end, SeenToken::NotSeenYet, waiter);
    // The stored state joins the task names, and the end fact does not.
    let read = beside_a_purge(&h, run, "perennial_task_names", registration).await;

    assert_dropped(&read);
    h.teardown().await;
}

/// The answer of a recorded read of `what` of the task run `run` in a durable
/// function, whose run is purged when the read waits for the table `held`.
async fn recorded_read_beside_a_purge(
    h: &GraphTestHarness,
    run: TaskRunLocation,
    what: RecordedReadWhat,
    held: &str,
) -> RecordedRead {
    let _reader = h.start_graph(DURABLE, 1, b"{}").await;
    let (hand_off, ready, go) = hand_off();
    let answer = Arc::new(Mutex::new(None::<RecordedRead>));
    let answer_of_code = Arc::clone(&answer);
    let turn = h.durable_turn_of(DURABLE, move |ctx| {
        Box::pin(async move {
            hand_off.meet().await;
            let target = RecordedReadTarget::TaskRun {
                run,
                task_name: TASK.to_owned(),
            };
            let read = ctx.read_other_run(target, what).await?;
            *answer_of_code.lock().expect("the lock") = Some(read);
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    });
    let (_report, ()) = tokio::join!(turn, async {
        ready.await.expect("the code is at its read");
        let let_the_read_go = async { go.send(()).expect("the code waits") };
        beside_a_purge(h, run, held, let_the_read_go).await;
    });
    let read = answer.lock().expect("the lock").take();
    read.expect("the code read the run")
}

/// The purge deletes an ended task run after a recorded read of a published
/// value read the definition of the run and before it read the value.
#[tokio::test]
async fn a_recorded_value_read_whose_task_run_is_purged_between_its_reads_is_refused_as_dropped() {
    let h = signals_fixture().await;
    let run = ended_task(&h, TaskHandlerOutcome::Completed(b"1".to_vec())).await;
    let _registered = h
        .db
        .client()
        .execute(
            "INSERT INTO perennial.perennial_value_names (value_name_id, task_name_id, owner_kind, name) \
             SELECT 1, task_name_id, 1, 'progress' FROM perennial.perennial_task_runs WHERE id = $1",
            &[&run.task_run_id],
        )
        .await
        .expect("register the value of the task of the run");

    let read = recorded_read_beside_a_purge(
        &h,
        run,
        RecordedReadWhat::PublishedValue {
            value_name: "progress".to_owned(),
        },
        "perennial_task_run_published_values",
    )
    .await;

    assert_eq!(
        read,
        RecordedRead::Refused(RecordedReadRefusal::RunDroppedByRetention)
    );
    h.teardown().await;
}

/// The purge deletes an ended task run after a recorded read of its state read
/// the row of the run and before it read the end.
#[tokio::test]
async fn a_recorded_state_read_whose_task_run_is_purged_between_its_reads_is_refused_as_dropped() {
    let h = signals_fixture().await;
    let run = ended_task(&h, TaskHandlerOutcome::Completed(b"1".to_vec())).await;

    let read =
        recorded_read_beside_a_purge(&h, run, RecordedReadWhat::State, "perennial_task_run_ends")
            .await;

    assert_eq!(
        read,
        RecordedRead::Refused(RecordedReadRefusal::RunDroppedByRetention)
    );
    h.teardown().await;
}

/// A wait on the end of a task run meets the open drop of its id range.
#[tokio::test]
async fn an_end_wait_that_meets_the_open_drop_of_its_task_run_is_refused_as_dropped() {
    let h = signals_fixture().await;
    let run = ended_task(&h, TaskHandlerOutcome::Completed(b"1".to_vec())).await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let id = (run.task_run_id, run.retention_class_id);
    let range = detach_range_of(&h, RetentionFamily::Task, "perennial_task_runs", id).await;
    let end = fact_of(run, TaskRunFact::End);

    let registration = register(&h, end, SeenToken::NotSeenYet, waiter);
    let read = beside_an_open_drop(&h, &range, registration).await;

    assert_dropped(&read);
    h.teardown().await;
}

/// A workflow run that ended, and its id range with every leaf detached.
async fn ended_workflow_run_to_drop(h: &GraphTestHarness) -> (Uuid, DetachedRange) {
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let ender = Holder::connect(h.db.url()).await;
    ender.begin().await;
    end_in(h, &ender, run).await;
    ender.commit().await;
    let id = (run, h.workflow_class_id);
    let range = detach_range_of(h, RetentionFamily::Workflow, "perennial_workflow_runs", id).await;
    (run, range)
}

/// A wait on the end of a workflow run meets the open drop of its id range. It
/// holds the lock of the run, which the drop does not take.
#[tokio::test]
async fn an_end_wait_that_meets_the_open_drop_of_its_workflow_run_is_refused_as_dropped() {
    let h = signals_fixture().await;
    let (run, range) = ended_workflow_run_to_drop(&h).await;
    let end = watched(&h, run, WorkflowRunFact::End);

    let registration = register(&h, end, SeenToken::NotSeenYet, run);
    let read = beside_an_open_drop(&h, &range, registration).await;

    assert_dropped(&read);
    h.teardown().await;
}

/// A wait on the end of a workflow run reads the leaf of the task ends after it holds
/// the run. It meets the drop of its id range between the two: neither ends the other.
#[tokio::test]
async fn an_end_wait_that_meets_the_drop_at_the_workflow_leaves_does_not_deadlock_with_it() {
    let h = signals_fixture().await;
    let (run, range) = ended_workflow_run_to_drop(&h).await;
    let end = watched(&h, run, WorkflowRunFact::End);

    let registration = register(&h, end, SeenToken::NotSeenYet, run);
    let read = beside_a_drop_at_its_workflow_leaves(&h, &range, registration).await;

    assert_dropped(&read);
    h.teardown().await;
}

/// A read of the steps of a workflow run reads the run, and then the steps with the leaf
/// of the task ends. It meets the drop of its id range between the two: neither ends the
/// other.
#[tokio::test]
async fn a_read_of_steps_that_meets_the_drop_at_the_workflow_leaves_does_not_deadlock_with_it() {
    let h = signals_fixture().await;
    let (run, range) = ended_workflow_run_to_drop(&h).await;

    let class = Some(h.workflow_class_id);
    let steps = read_workflow_steps(&h.pool, StatementLog::Off, run, class, None);
    let read = beside_a_drop_at_its_workflow_leaves(&h, &range, steps).await;

    assert!(
        matches!(
            read,
            Ok(WorkflowStepsReadOutcome::Absent(
                WorkflowAbsenceReason::RunDroppedByRetention
            ))
        ),
        "got {read:?}"
    );
    h.teardown().await;
}

/// A signal of the app meets the open drop of the id range of its run.
#[tokio::test]
async fn a_signal_that_meets_the_open_drop_of_its_run_is_refused_as_dropped() {
    let h = signals_fixture().await;
    let (run, range) = ended_workflow_run_to_drop(&h).await;
    let signal = caller_signal(&h, run, DURABLE, GO, SignalDedup::ByRequestId);

    let sent = send_signal(&h.pool, StatementLog::Off, None, None, &signal);
    let answer = beside_an_open_drop(&h, &range, sent).await;

    assert!(
        matches!(
            answer,
            Err(SignalSendError::Absent(
                WorkflowAbsenceReason::RunDroppedByRetention
            ))
        ),
        "got {answer:?}"
    );
    h.teardown().await;
}

/// A transaction holds the run leaf of an id range. The drop of the range waits
/// for the end of that transaction, whose later statements find every leaf.
#[tokio::test]
async fn the_drop_of_an_id_range_waits_for_a_transaction_that_holds_its_run_leaf() {
    let h = signals_fixture().await;
    let run = ended_task(&h, TaskHandlerOutcome::Completed(b"1".to_vec())).await;
    let id = (run.task_run_id, run.retention_class_id);
    let range = detach_range_of(&h, RetentionFamily::Task, "perennial_task_runs", id).await;
    let run_leaf = range.leaves.first().expect("the run leaf is the first one");
    let observer = h.db.connect().await;
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let reader = pid_in(&mut tx, deadline).await;
    let held = hold_leaf_in(&mut tx, StatementLog::Off, run_leaf, deadline)
        .await
        .expect("hold the run leaf");
    assert_eq!(held, LeafPresence::Present);
    let dropper = Holder::connect(h.db.url()).await;
    dropper.begin().await;

    let (read, ()) = tokio::join!(
        async {
            let _drop_waits = wait_until_blocked_by(&observer, reader, LockWait::Relation).await;
            let end = fact_of(run, TaskRunFact::End);
            let seen = SeenToken::NotSeenYet;
            let read = read_change_fact_in_tx(&mut tx, StatementLog::Off, end, seen, deadline)
                .await
                .expect("every leaf of the range is there");
            tx.commit(deadline).await.expect("commit the reader");
            read
        },
        drop_leaves_in(&dropper, &range)
    );
    dropper.commit().await;

    assert!(
        matches!(
            read,
            MemberFactRead::Changed(StoredObservedFact::TaskEnded {
                outcome: TaskEndOutcome::Completed,
                ..
            })
        ),
        "got {read:?}"
    );
    h.teardown().await;
}
