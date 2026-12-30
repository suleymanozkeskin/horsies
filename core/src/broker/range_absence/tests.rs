//! A partition that something other than retention dropped, on PostgreSQL 18.2: the
//! answer of a read before and after the partition pass made it again, the two answers
//! inside a transaction with an older snapshot, and the repeat of a send.

use std::collections::BTreeMap;

use tokio_postgres::Client;
use uuid::Uuid;

use super::*;
use crate::broker::enqueue_task::{send_task, send_task_batch, NoticeDrain, SendMode};
use crate::broker::history_reads::{
    locate_task_run_in, read_task_run_detail, TaskLocateOutcome, PROBE_ATTEMPT_QUEUE_BY_ID,
};
use crate::broker::outbox::{
    call_answer_perennial, send_batch_in_caller_tx, send_in_caller_tx, CallAnswerOutcome,
    CallerBatchOutcome, CallerSendOutcome, OutcomeUnknowableReason,
};
use crate::broker::repeat::{
    repeat_task_send, repeat_task_send_batch, RemovedRecord, RepeatOutcome, RepeatWrite,
};
use crate::history::ddl::runtime_names::period_leaf_name;
use crate::history::enqueue::{
    prepare_task_send, prepare_task_send_batch, PrepareSendConfig, PreparedTaskSend,
    PreparedTaskSendBatch, TaskSendBatch, TaskSendItem,
};
use crate::history::identity::uuid7::mint_task_id_at;
use crate::history::periods::first_day_of_range;
use crate::history::reads::TaskReadOutcome;
use crate::history::rerun::{read_rerun_source_on_pool, RerunSourceSnapshot, TaskRerunRequest};
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::test_support::{connect, LogCapture};
use perennial_core_db::db::{CheckoutClass, IsolationLevel};
use perennial_core_db::db_test_support::errors::test_deadline;
use perennial_core_db::db_test_support::overtaken::overtaken_before;
use perennial_core_model::core::config::app_databases::AppDatabaseName;

static TAKE_A_SNAPSHOT: TypedStatement = TypedStatement::new(
    "test_take_a_snapshot",
    "SELECT count(*) AS classes FROM perennial.perennial_retention_classes",
    &[],
);

/// The range and the leaf of the run rows that hold a run of the class of 14 days.
struct RunLeaf {
    range_id: i32,
    name: String,
}

/// A send of the class of 14 days whose id was born `age_ms` before now.
async fn prepared(fx: &TaskSendFixture, age_ms: i64) -> PreparedTaskSend {
    let born = fx.db_now().await.timestamp_millis() - age_ms;
    let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    item.task_run_id = Some(mint_task_id_at(born).expect("an id"));
    prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare the send")
}

async fn leaf_of(fx: &TaskSendFixture, client: &Client, run_id: Uuid) -> RunLeaf {
    let row = client
        .query_one(
            "SELECT range_id, lower_id FROM perennial.perennial_partition_ranges \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
            &[&fx.period_14d_class, &run_id],
        )
        .await
        .expect("the range of the run");
    let first_day = first_day_of_range("the range of the test", row.get("lower_id")).expect("day");
    let name =
        period_leaf_name("perennial_task_runs", fx.period_14d_class, first_day).expect("name");
    RunLeaf {
        range_id: row.get("range_id"),
        name: name.as_str().to_owned(),
    }
}

async fn drop_by_hand(client: &Client, leaf: &RunLeaf) {
    client
        .batch_execute(&format!("DROP TABLE perennial.{}", leaf.name))
        .await
        .expect("drop the leaf");
}

async fn set_state(client: &Client, leaf: &RunLeaf, assignments: &str) {
    let changed = client
        .execute(
            &format!(
                "UPDATE perennial.perennial_partition_ranges SET {assignments} WHERE range_id = $1"
            ),
            &[&leaf.range_id],
        )
        .await
        .expect("change the range");
    assert_eq!(changed, 1);
}

async fn absence_on_the_pool(fx: &TaskSendFixture, run_id: Uuid) -> TaskAbsenceReason {
    match read_task_run_detail(&fx.core, StatementLog::Off, run_id, None, None, None)
        .await
        .expect("read the run")
    {
        TaskReadOutcome::Absent { reason, .. } => reason,
        TaskReadOutcome::Found(run) => panic!("the run is gone, not {run:?}"),
    }
}

async fn repeat(fx: &TaskSendFixture, send: &PreparedTaskSend) -> &'static str {
    let answer = repeat_task_send(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        send,
        RepeatWrite::Allowed,
    )
    .await
    .expect("repeat the send");
    match answer {
        RepeatOutcome::Repaired {
            first_call_committed: true,
            ..
        } => "committed before",
        RepeatOutcome::Repaired {
            first_call_committed: false,
            ..
        } => "committed now",
        RepeatOutcome::RefusedFirstCallNotCommitted { .. } => "not committed",
        RepeatOutcome::OutcomeUnknowable {
            removed: RemovedRecord::IdRange { .. },
        } => "unknown",
        RepeatOutcome::OutcomeUnknowable {
            removed: RemovedRecord::KeyOfItem { .. },
        } => "unknown by its key",
    }
}

/// The answer names the loss while the partition is missing, and it stays after the pass
/// made an empty one. The pass writes one error line for the operator. A send of later has
/// its row in the new partition.
#[tokio::test]
async fn a_partition_dropped_by_hand_has_its_own_answer_before_and_after_the_next_pass() {
    let fx = TaskSendFixture::new().await;
    let client = connect(fx.pool.url()).await;
    // Older than the allowed clock difference, so the loss reaches this id for certain.
    let send = prepared(&fx, 1_000).await;
    let _sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &send,
        SendMode::Fresh,
    )
    .await
    .expect("send the run");
    let run_id = send.task_run_id;
    let leaf = leaf_of(&fx, &client, run_id).await;
    assert_eq!(repeat(&fx, &send).await, "committed before");

    drop_by_hand(&client, &leaf).await;
    let lost = TaskAbsenceReason::RunDroppedOutsideRetention;
    assert_eq!(absence_on_the_pool(&fx, run_id).await, lost, "before");
    assert_eq!(repeat(&fx, &send).await, "unknown", "before");

    let logs = LogCapture::new();
    let capture = logs.set_default();
    fx.ensure_coverage_now().await;
    drop(capture);
    let line = format!(
        "the partition {} of perennial_task_runs was missing",
        leaf.name
    );
    let errors = logs.lines_starting(tracing::Level::ERROR, &line);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(absence_on_the_pool(&fx, run_id).await, lost, "after");
    assert_eq!(repeat(&fx, &send).await, "unknown", "after");

    // Retention reaches the range later: the answer stays.
    set_state(
        &client,
        &leaf,
        "state = 4, closed_at = now(), dropped_at = now()",
    )
    .await;
    assert_eq!(absence_on_the_pool(&fx, run_id).await, lost, "at last");
}

/// The loss does not reach a send of the same window that is newer than it by more than
/// the allowed clock difference: its repeat commits.
#[tokio::test]
async fn a_send_after_the_loss_repeats_as_before() {
    let fx = TaskSendFixture::new().await;
    let client = connect(fx.pool.url()).await;
    let old = prepared(&fx, 1_000).await;
    let leaf = leaf_of(&fx, &client, old.task_run_id).await;
    drop_by_hand(&client, &leaf).await;
    fx.ensure_coverage_now().await;
    set_state(
        &client,
        &leaf,
        "run_rows_lost_at = run_rows_lost_at - interval '10 minutes'",
    )
    .await;
    let new = prepared(&fx, 0).await;
    assert_eq!(repeat(&fx, &new).await, "committed now");
    assert_eq!(repeat(&fx, &new).await, "committed before");
}

/// "Not committed" is right for a closed range with its rows, and false for a closed
/// range whose partition is lost.
#[tokio::test]
async fn a_repeat_into_a_closed_range_knows_the_answer_only_with_its_partition() {
    let fx = TaskSendFixture::new().await;
    let client = connect(fx.pool.url()).await;
    let send = prepared(&fx, 1_000).await;
    let leaf = leaf_of(&fx, &client, send.task_run_id).await;
    set_state(&client, &leaf, "state = 2, closed_at = now()").await;
    assert_eq!(repeat(&fx, &send).await, "not committed");
    drop_by_hand(&client, &leaf).await;
    assert_eq!(repeat(&fx, &send).await, "unknown");
}

/// Looks for the run in a transaction whose snapshot is older than `change`, which another
/// session makes.
async fn locate_after<F: std::future::Future<Output = ()>>(
    fx: &TaskSendFixture,
    isolation: IsolationLevel,
    run_id: Uuid,
    change: F,
) -> Result<TaskLocateOutcome, BrokerError> {
    let deadline = test_deadline();
    let mut connection = fx
        .core
        .checkout(CheckoutClass::Batch)
        .await
        .expect("a checkout");
    let mut tx = connection.begin(isolation, deadline).await.expect("begin");
    let _snapshot = tx
        .query(&TAKE_A_SNAPSHOT.bind().finish(), deadline)
        .await
        .expect("take the snapshot");
    change.await;
    let found = locate_task_run_in(&mut tx, StatementLog::Off, run_id, deadline).await;
    let _ended = tx.rollback(deadline).await;
    found
}

/// The range did not change since the older snapshot, so the lock on it succeeds and the
/// missing partition is a loss.
#[tokio::test]
async fn an_older_snapshot_names_a_loss_when_the_range_did_not_change() {
    let fx = TaskSendFixture::new().await;
    let client = connect(fx.pool.url()).await;
    for isolation in [
        IsolationLevel::ReadCommitted,
        IsolationLevel::RepeatableRead,
        IsolationLevel::Serializable,
    ] {
        let run_id = prepared(&fx, 1_000).await.task_run_id;
        let leaf = leaf_of(&fx, &client, run_id).await;
        let found = locate_after(&fx, isolation, run_id, drop_by_hand(&client, &leaf))
            .await
            .expect("locate the run");
        assert_eq!(
            found,
            TaskLocateOutcome::Absent(TaskAbsenceReason::RunDroppedOutsideRetention),
            "{isolation:?}"
        );
        fx.ensure_coverage_now().await;
        set_state(&client, &leaf, "run_rows_lost_at = NULL").await;
    }
}

/// Retention took the partition after the older snapshot: the transaction gets `40001`
/// and never the claim of a loss. At `READ COMMITTED` the state shows.
#[tokio::test]
async fn an_older_snapshot_gets_a_serialization_failure_when_retention_took_the_partition() {
    let fx = TaskSendFixture::new().await;
    let client = connect(fx.pool.url()).await;
    let run_id = prepared(&fx, 1_000).await.task_run_id;
    let leaf = leaf_of(&fx, &client, run_id).await;
    set_state(&client, &leaf, "state = 2, closed_at = now()").await;
    let by_retention = async {
        set_state(&client, &leaf, "state = 3").await;
        drop_by_hand(&client, &leaf).await;
    };
    let refused = locate_after(&fx, IsolationLevel::RepeatableRead, run_id, by_retention)
        .await
        .expect_err("the snapshot is older than the state of retention");
    assert!(format!("{refused:?}").contains("40001"), "{refused:?}");

    let nothing = std::future::ready(());
    for isolation in [
        IsolationLevel::ReadCommitted,
        IsolationLevel::RepeatableRead,
    ] {
        let found = locate_after(&fx, isolation, run_id, nothing.clone())
            .await
            .expect("a new transaction sees the state");
        assert_eq!(
            found,
            TaskLocateOutcome::Absent(TaskAbsenceReason::RunDroppedByRetention),
            "{isolation:?}"
        );
    }
}

/// A send that was written in the transaction of its caller has its record in the
/// partition of the run: with the partition lost, "not committed yet" would be a claim
/// that nothing supports.
#[tokio::test]
async fn a_call_written_in_its_caller_has_no_answer_when_its_partition_is_lost() {
    let fx = TaskSendFixture::new().await;
    let client = connect(fx.pool.url()).await;
    let send = prepared(&fx, 1_000).await;
    let leaf = leaf_of(&fx, &client, send.task_run_id).await;
    let main = AppDatabaseName::parse("main").expect("a database name");
    let deadline = test_deadline();
    let mut connection = fx
        .core
        .checkout(CheckoutClass::Batch)
        .await
        .expect("a checkout");
    let mut tx = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let sent = send_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        main.clone(),
        &send,
        SendMode::Fresh,
        deadline,
    )
    .await
    .expect("send in the transaction");
    let CallerSendOutcome::Written { call, .. } = sent else {
        panic!("a send with no key is written in the transaction");
    };
    tx.commit(deadline).await.expect("commit the caller");
    drop(connection);

    drop_by_hand(&client, &leaf).await;
    for moment in ["before the pass", "after the pass"] {
        let answer = call_answer_perennial(&fx.core, StatementLog::Off, &main, &call)
            .await
            .expect("the answer of the call");
        assert!(
            matches!(
                answer,
                CallAnswerOutcome::OutcomeUnknowable(
                    OutcomeUnknowableReason::PartitionRangeLost { range_id, state: 1, .. }
                ) if range_id == leaf.range_id
            ),
            "{moment}: {answer:?}"
        );
        fx.ensure_coverage_now().await;
    }
}

/// The source of a rerun ends after the read of its row and before the look at the queue:
/// the read finds the end, and never a run with neither an attempt nor an end.
#[tokio::test]
async fn a_rerun_source_that_ends_between_two_reads_shows_its_end() {
    let fx = TaskSendFixture::new().await;
    let send = prepared(&fx, 1_000).await;
    let _sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &send,
        SendMode::Fresh,
    )
    .await
    .expect("send the run");
    let run_id = send.task_run_id;
    let request = TaskRerunRequest::new(run_id, fx.period_14d_class, "test");
    let config = PrepareSendConfig::default();

    let live = read_rerun_source_on_pool(&fx.core, StatementLog::Off, &request, &config)
        .await
        .expect("read the live source");
    assert!(matches!(live, RerunSourceSnapshot::Live { .. }), "{live:?}");

    let read = read_rerun_source_on_pool(&fx.core, StatementLog::Off, &request, &config);
    let source = overtaken_before(PROBE_ATTEMPT_QUEUE_BY_ID.name(), read, async {
        let _ended = fx.end_task_run_completed(run_id, fx.period_14d_class).await;
    })
    .await
    .expect("read the source that ends");
    assert!(
        matches!(source, RerunSourceSnapshot::Completed { source_task_run_id } if source_task_run_id == run_id),
        "{source:?}"
    );
}

/// A batch of two sends, one in the class of 14 days and one in the class of 30 days.
async fn batch_over_two_classes(fx: &TaskSendFixture) -> PreparedTaskSendBatch {
    let born = fx.db_now().await.timestamp_millis() - 1_000;
    let items = [fx.period_14d_class, fx.period_30d_class]
        .map(|class| {
            let mut item = TaskSendItem::new("plain_task", class, b"{}".to_vec());
            item.task_run_id = Some(mint_task_id_at(born).expect("an id"));
            item
        })
        .to_vec();
    prepare_task_send_batch(&TaskSendBatch::new(items), &PrepareSendConfig::default())
        .expect("prepare the batch")
}

/// A committed batch has its runs in two partitions, and one of them is lost, in a range
/// that is closed or open. Its repeat cannot give the first answer, and says so before the
/// next pass too.
async fn repeat_of_a_batch_that_lost_a_partition(range_is_closed: bool) {
    let fx = TaskSendFixture::new().await;
    let client = connect(fx.pool.url()).await;
    let batch = batch_over_two_classes(&fx).await;
    let _sent = send_task_batch(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &batch,
        SendMode::Fresh,
    )
    .await
    .expect("send the batch");
    let leaf = leaf_of(&fx, &client, batch.items[0].task_run_id).await;
    if range_is_closed {
        set_state(&client, &leaf, "state = 2, closed_at = now()").await;
    }
    drop_by_hand(&client, &leaf).await;

    let repeated = repeat_task_send_batch(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &batch,
        RepeatWrite::Allowed,
    )
    .await
    .expect("the repeat has an answer");
    assert!(
        matches!(
            repeated,
            RepeatOutcome::OutcomeUnknowable {
                removed: RemovedRecord::IdRange { range_id, .. }
            } if range_id == leaf.range_id
        ),
        "closed: {range_is_closed}: {repeated:?}"
    );
}

#[tokio::test]
async fn a_repeat_of_a_batch_that_lost_a_partition_of_an_open_range_has_no_answer() {
    repeat_of_a_batch_that_lost_a_partition(false).await;
}

#[tokio::test]
async fn a_repeat_of_a_batch_that_lost_a_partition_of_a_closed_range_has_no_answer() {
    repeat_of_a_batch_that_lost_a_partition(true).await;
}

/// The answer of a batch that its caller rolled back: one statement reads the ranges of
/// all items, and one looks for their partitions, whatever the number of the items.
#[tokio::test]
async fn the_answer_of_a_batch_written_in_its_caller_takes_two_statements() {
    let fx = TaskSendFixture::new().await;
    let born = fx.db_now().await.timestamp_millis() - 1_000;
    let items: Vec<TaskSendItem> = [
        fx.period_14d_class,
        fx.period_14d_class,
        fx.period_14d_class,
        fx.period_30d_class,
    ]
    .into_iter()
    .map(|class| {
        let mut item = TaskSendItem::new("plain_task", class, b"{}".to_vec());
        item.task_run_id = Some(mint_task_id_at(born).expect("an id"));
        item
    })
    .collect();
    let batch = prepare_task_send_batch(&TaskSendBatch::new(items), &PrepareSendConfig::default())
        .expect("prepare the batch");
    let main = AppDatabaseName::parse("main").expect("a database name");
    let deadline = test_deadline();
    let mut connection = fx
        .core
        .checkout(CheckoutClass::Batch)
        .await
        .expect("a checkout");
    let mut tx = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let sent = send_batch_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        main.clone(),
        &batch,
        None,
        SendMode::Fresh,
        deadline,
    )
    .await
    .expect("send the batch in the transaction");
    let CallerBatchOutcome::Written { call, .. } = sent else {
        panic!("a batch with no key is written in the transaction");
    };
    let _rolled_back = tx.rollback(deadline).await;
    drop(connection);

    let before = fx.core.sent_by_name().so_far();
    let answer = call_answer_perennial(&fx.core, StatementLog::Off, &main, &call)
        .await
        .expect("the answer of the call");
    assert_eq!(answer, CallAnswerOutcome::NotCommittedYet);
    assert_eq!(
        fx.core.sent_by_name().since(&before),
        BTreeMap::from([
            ("outbox_first_missing_run_leaf", 1),
            ("outbox_probe_perennial_inline_call", 1),
        ])
    );
}
