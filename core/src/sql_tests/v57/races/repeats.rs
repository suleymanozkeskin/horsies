//! Races of a repeat with its first copy. The first copy of the call lost its
//! reply, but its transaction is still open: the server commits it late, for
//! example after a synchronous standby answered. The repeat waits for it, and
//! then answers what the first copy did. One more race drops the source leaf
//! of a rerun while the rerun reads it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::pin::pin;
use std::time::Duration;

use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{wait_until_blocked_by, wait_until_lock_waiters, Holder, LockWait};
use super::support::{at, checkout_statement, durable, pid_in};
use perennial_core_db::db::IsolationLevel;
use perennial_core_durable::durable::{DurableBodyResult, DurableTurnOutcome};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig,
};
use perennial_core_model::core::declarations::{
    RetentionClassDeclaration, RetentionFamily, RetentionKind, RunLimitBinding,
    RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::core::SendOnce;
use perennial_core_store::broker::core_rows::{checkout_batch, execute_unnamed_in, StatementLog};
use perennial_core_store::broker::enqueue_task::{
    apply_send_items_on_tx, NoticeDrain, SendItemOutcome, SendMode, SendTaskBatchAnswer,
};
use perennial_core_store::broker::repeat::{
    repeat_task_send_batch, repeat_workflow_start_batch, RepeatOutcome, RepeatSendError,
    RepeatStartError, RepeatWrite,
};
use perennial_core_store::broker::workflow_reads::{WorkflowAbsenceReason, WorkflowRunLocation};
use perennial_core_store::history::ddl::classes::class_partition_name;
use perennial_core_store::history::enqueue::{
    prepare_task_send_batch, DeclaredRunLimitBinding, PrepareSendConfig, PreparedTaskSendBatch,
    TaskSendBatch, TaskSendItem,
};
use perennial_core_store::history::identity::uuid7::{
    mint_task_id, mint_task_id_at, mint_workflow_id,
};
use perennial_core_store::history::reads::TaskAbsenceReason;
use perennial_core_store::history::rerun::{
    rerun_task, rerun_workflow_run, RerunKey, TaskRerunAnswer, TaskRerunRefusal, TaskRerunRequest,
    WorkflowRerunAnswer, WorkflowRerunError, WorkflowRerunRefusal, WorkflowRerunRequest,
};
use perennial_core_store::test_support::failed_run::failed_run_of;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start_batch, PrepareWorkflowStartConfig, PreparedWorkflowStartBatch,
    WorkflowStartBatch, WorkflowStartDeadline, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    apply_start_items_on_tx, start_workflow_batch, StartMode, StartWorkflowBatchAnswer,
    StartWorkflowItemOutcome,
};

/// The answer of `call`, which runs beside the open transaction of the session
/// `holder` (the first copy of the call, or retention). `commit` ends that
/// transaction when the call waits for one of its locks, or when the call has
/// answered.
async fn beside_open_transaction<T>(
    observer: &Client,
    holder: i32,
    commit: impl Future<Output = ()>,
    call: impl Future<Output = T>,
) -> T {
    let mut call = pin!(call);
    let early = tokio::select! {
        biased;
        answer = &mut call => Some(answer),
        _blocked = wait_until_blocked_by(observer, holder, LockWait::AnyLock) => None,
    };
    commit.await;
    match early {
        Some(answer) => answer,
        None => call.await,
    }
}

// ---- Sends ----

type RepeatedSends = Result<RepeatOutcome<SendTaskBatchAnswer>, RepeatSendError>;

/// Writes the first copy of `batch`, runs the statement `locks` in its open
/// transaction, and gives the answer of the repeat that runs beside it.
async fn repeated_sends(
    fx: &TaskSendFixture,
    batch: &PreparedTaskSendBatch,
    locks: &str,
) -> RepeatedSends {
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let log = StatementLog::Off;
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let first_copy = pid_in(&mut tx, deadline).await;
    let _applied = apply_send_items_on_tx(&mut tx, log, &batch.items, SendMode::Fresh, deadline)
        .await
        .expect("the first copy writes its runs");
    execute_unnamed_in(&mut tx, log, "repeats_locks", locks, &[], &[], deadline)
        .await
        .expect("the locks of the first copy");
    let commit = async { tx.commit(deadline).await.expect("the first copy commits") };
    let drain = NoticeDrain::LeaveInOutbox;
    let repeat = repeat_task_send_batch(&fx.core, log, drain, batch, RepeatWrite::Allowed);
    beside_open_transaction(&observer, first_copy, commit, repeat).await
}

fn batch_of(items: Vec<TaskSendItem>) -> PreparedTaskSendBatch {
    prepare_task_send_batch(&TaskSendBatch::new(items), &PrepareSendConfig::default())
        .expect("a valid batch")
}

/// Whether `repeated` answers the first answer of each item of `batch`, whose
/// first copy had committed.
fn answers_first_copy_of_sends(repeated: &RepeatedSends, batch: &PreparedTaskSendBatch) -> bool {
    let Ok(RepeatOutcome::Repaired {
        first_call_committed: true,
        answer,
    }) = repeated
    else {
        return false;
    };
    answer.items.len() == batch.items.len()
        && answer.items.iter().zip(&batch.items).all(|(answer, item)| {
            matches!(
                answer,
                SendItemOutcome::Sent { task_run_id, .. } if *task_run_id == item.task_run_id
            )
        })
}

#[tokio::test]
async fn a_repeated_send_that_meets_the_late_commit_of_its_first_copy_at_a_run_limit_answers_it() {
    let fx = TaskSendFixture::new().await;
    for (task, limit) in [
        ("refuse_whole_task", "refuse_whole"),
        ("wait_whole_task", "wait_whole"),
    ] {
        let mut item = TaskSendItem::new(task, fx.period_14d_class, b"{}".to_vec());
        item.declared_run_limit = Some(DeclaredRunLimitBinding::whole(limit));
        let batch = batch_of(vec![item]);
        let repeated = repeated_sends(&fx, &batch, "SELECT 1").await;
        assert!(
            answers_first_copy_of_sends(&repeated, &batch),
            "the first copy of the send took a place of {limit}: {repeated:?}"
        );
    }
}

/// The statement that locks every leaf of `table` in the retention class
/// `class`.
fn lock_leaves_of(table: &str, class: i16) -> String {
    let class_part = class_partition_name(table, class).expect("the name of a class");
    format!(
        "LOCK TABLE perennial.{} IN ACCESS EXCLUSIVE MODE",
        class_part.as_str()
    )
}

/// The first copy locks the leaves of the later retention class, so the
/// repeat reads the leaf of the earlier class before the commit, and the leaf
/// of the later class after it.
#[tokio::test]
async fn a_repeated_batch_that_reads_one_leaf_before_the_commit_of_its_first_copy_answers_every_item(
) {
    let fx = TaskSendFixture::new().await;
    let earlier = fx.period_14d_class.min(fx.period_30d_class);
    let later = fx.period_14d_class.max(fx.period_30d_class);
    let batch = batch_of(
        [earlier, later]
            .map(|class| TaskSendItem::new("plain_task", class, b"{}".to_vec()))
            .to_vec(),
    );
    let locks = lock_leaves_of("perennial_task_runs", later);
    let repeated = repeated_sends(&fx, &batch, &locks).await;
    assert!(
        answers_first_copy_of_sends(&repeated, &batch),
        "the first copy sent both items: {repeated:?}"
    );
}

// ---- Starts ----

/// A durable function of [`REFUSING`], whose one place refuses a second run.
const REFUSED: &str = "dur.refused";
const REFUSING: &str = "repeats.refuse";
/// A durable function of [`WAITING`], whose second place is free.
const WAITS: &str = "dur.waits";
const WAITING: &str = "repeats.wait";

fn limit(name: &str, when_full: RunLimitWhenFull, places: i32) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: name.to_owned(),
        initial_max_open: places,
        place_reuse: None,
        when_full,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    }
}

/// The retention class below the class of the harness.
const CLASS_BELOW: RetentionKind = RetentionKind::Period { days: 3 };

async fn workflows() -> GraphTestHarness {
    let limited = |workflow: &str, limit_name: &str| {
        durable(workflow).with_run_limit(RunLimitBinding {
            limit_name: limit_name.to_owned(),
            scope: RunLimitScope::WholeLimit,
        })
    };
    let config = HarnessConfig::default()
        .with_run_limit(limit(REFUSING, RunLimitWhenFull::Refuse, 1))
        .with_run_limit(limit(WAITING, RunLimitWhenFull::Wait, 2))
        .with_workflow(limited(REFUSED, REFUSING))
        .with_workflow(limited(WAITS, WAITING))
        .with_workflow_class_below(CLASS_BELOW);
    let h = GraphTestHarness::new(config).await;
    h.install_test_clock().await;
    h
}

fn limited_start(h: &GraphTestHarness, workflow: &str, limit_name: &str) -> WorkflowStartItem {
    let mut item = WorkflowStartItem::new(workflow, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.declared_run_limit = Some(DeclaredRunLimitBinding::whole(limit_name));
    item
}

fn starts_of(items: Vec<WorkflowStartItem>) -> PreparedWorkflowStartBatch {
    prepare_workflow_start_batch(
        &WorkflowStartBatch::new(items),
        &PrepareWorkflowStartConfig::default(),
    )
    .expect("a valid start batch")
}

type RepeatedStarts = Result<RepeatOutcome<StartWorkflowBatchAnswer>, RepeatStartError>;

/// Writes the first copy of `batch`, runs the statement `locks` in its open
/// transaction, moves the clock on by `seconds`, and gives the answer of the
/// repeat that runs beside it.
async fn repeated_starts(
    h: &GraphTestHarness,
    batch: &PreparedWorkflowStartBatch,
    locks: &str,
    seconds: i64,
) -> RepeatedStarts {
    let observer = perennial_core_store::test_support::connect(h.db.url()).await;
    let log = StatementLog::Off;
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let first_copy = pid_in(&mut tx, deadline).await;
    let _applied = apply_start_items_on_tx(&mut tx, log, &batch.items, StartMode::Fresh, deadline)
        .await
        .expect("the first copy writes its runs");
    execute_unnamed_in(&mut tx, log, "repeats_locks", locks, &[], &[], deadline)
        .await
        .expect("the locks of the first copy");
    h.advance_clock(seconds).await;
    let commit = async { tx.commit(deadline).await.expect("the first copy commits") };
    let repeat = repeat_workflow_start_batch(&h.pool, log, NoticeDrain::LeaveInOutbox, batch);
    beside_open_transaction(&observer, first_copy, commit, repeat).await
}

/// As [`answers_first_copy_of_sends`].
fn answers_first_copy_of_starts(
    repeated: &RepeatedStarts,
    batch: &PreparedWorkflowStartBatch,
) -> bool {
    let Ok(RepeatOutcome::Repaired {
        first_call_committed: true,
        answer,
    }) = repeated
    else {
        return false;
    };
    answer.items.len() == batch.items.len()
        && answer.items.iter().zip(&batch.items).all(|(answer, item)| {
            matches!(
                answer,
                StartWorkflowItemOutcome::Started { workflow_run_id, .. }
                    if *workflow_run_id == item.workflow_run_id
            )
        })
}

#[tokio::test]
async fn a_repeated_start_that_meets_the_late_commit_of_its_first_copy_at_a_run_limit_answers_it() {
    let h = workflows().await;
    for (workflow, limit_name) in [(REFUSED, REFUSING), (WAITS, WAITING)] {
        let batch = starts_of(vec![limited_start(&h, workflow, limit_name)]);
        let repeated = repeated_starts(&h, &batch, "SELECT 1", 0).await;
        assert!(
            answers_first_copy_of_starts(&repeated, &batch),
            "the first copy of the start took a place of {limit_name}: {repeated:?}"
        );
    }
    h.teardown().await;
}

/// The deadline refuses the repeat before it takes a lock, so the refusal
/// alone does not say that the first copy wrote nothing.
#[tokio::test]
async fn a_repeated_start_whose_deadline_passes_before_its_first_copy_commits_answers_the_first_copy(
) {
    let h = workflows().await;
    let mut item = limited_start(&h, WAITS, WAITING);
    item.deadline = WorkflowStartDeadline::At(chrono::Utc::now() + Duration::from_secs(60));
    let batch = starts_of(vec![item]);
    let repeated = repeated_starts(&h, &batch, "SELECT 1", 90).await;
    assert!(
        answers_first_copy_of_starts(&repeated, &batch),
        "the first copy started the run before its deadline: {repeated:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_repeated_start_batch_that_reads_one_leaf_before_the_commit_of_its_first_copy_answers_every_item(
) {
    let h = workflows().await;
    let below = h.ids.retention_classes[&RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: CLASS_BELOW,
    }];
    assert!(below < h.workflow_class_id, "the repeat reads it first");
    let batch = starts_of(
        [below, h.workflow_class_id]
            .map(|class| WorkflowStartItem::new("wf.main", Some(1), class, b"{}".to_vec()))
            .to_vec(),
    );
    let locks = lock_leaves_of("perennial_workflow_runs", h.workflow_class_id);
    let repeated = repeated_starts(&h, &batch, &locks, 0).await;
    assert!(
        answers_first_copy_of_starts(&repeated, &batch),
        "the first copy started both items: {repeated:?}"
    );
    h.teardown().await;
}

// ---- Reruns ----

/// Runs `first` and `repeat`, the two copies of one rerun, on the database at
/// `url`. The first copy writes its run and waits at its operator command.
/// `before_repeat` then runs on a connection of its own, the repeat runs and
/// waits for `repeat_wait` on the first copy, and the first copy goes on and
/// commits.
async fn both_copies_with_change<A, B, F, Fut>(
    url: &str,
    repeat_wait: LockWait,
    first: impl Future<Output = A>,
    before_repeat: F,
    repeat: impl Future<Output = B>,
) -> (A, B)
where
    F: FnOnce(Client) -> Fut,
    Fut: Future<Output = ()>,
{
    let observer = perennial_core_store::test_support::connect(url).await;
    let changer = perennial_core_store::test_support::connect(url).await;
    let gate = Holder::connect(url).await;
    gate.begin().await;
    gate.batch("LOCK TABLE perennial.perennial_operator_commands IN SHARE MODE")
        .await;
    let (changed_tx, changed_rx) = tokio::sync::oneshot::channel();
    let (first, repeat, ()) = tokio::join!(
        first,
        async {
            wait_until_lock_waiters(&observer, LockWait::Relation, 1).await;
            before_repeat(changer).await;
            let _ = changed_tx.send(());
            repeat.await
        },
        async {
            changed_rx.await.expect("before_repeat finished");
            let needed = match repeat_wait {
                LockWait::AnyLock => 2,
                LockWait::Advisory | LockWait::Row | LockWait::Relation => 1,
            };
            wait_until_lock_waiters(&observer, repeat_wait, needed).await;
            gate.commit().await;
        }
    );
    (first, repeat)
}

/// Runs `first` and `repeat`, the two copies of one rerun, with no change
/// between them.
async fn both_copies<A, B>(
    url: &str,
    first: impl Future<Output = A>,
    repeat: impl Future<Output = B>,
) -> (A, B) {
    both_copies_with_change(url, LockWait::AnyLock, first, |_| async {}, repeat).await
}

/// The two copies of the rerun `request`, as [`both_copies`] runs them.
async fn assert_repeat_finds_task_rerun(fx: &TaskSendFixture, request: &TaskRerunRequest) {
    let run = request.new_task_run_id.expect("the id of the new run");
    let config = PrepareSendConfig::default();
    let copy = |mode| rerun_task(&fx.core, StatementLog::Off, None, request, &config, mode);
    let (first, repeat) =
        both_copies(fx.pool.url(), copy(SendMode::Fresh), copy(SendMode::Repeat)).await;
    assert!(
        matches!(
            &first,
            Ok(TaskRerunAnswer::Enqueued { new_task_run_id, .. }) if *new_task_run_id == run
        ),
        "the first copy commits: {first:?}"
    );
    assert!(
        matches!(
            &repeat,
            Ok(TaskRerunAnswer::AlreadyApplied { new_task_run_id, .. }) if *new_task_run_id == run
        ),
        "the repeat finds the command of the first copy: {repeat:?}"
    );
}

fn rerun_of(fx: &TaskSendFixture, source: Uuid) -> TaskRerunRequest {
    let id = mint_task_id().expect("an id");
    let mut request = TaskRerunRequest::new(source, fx.period_14d_class, "again");
    request.command_id = Some(id);
    request.new_task_run_id = Some(id);
    request
}

#[tokio::test]
async fn a_repeated_task_rerun_that_meets_the_late_commit_of_its_first_copy_answers_its_command() {
    let fx = TaskSendFixture::new().await;
    let plain = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let source = failed_run_of(&fx, &plain).await;
    assert_repeat_finds_task_rerun(&fx, &rerun_of(&fx, source)).await;

    let mut keyed = rerun_of(&fx, source);
    keyed.once = Some(SendOnce::new("rerun", 3_600).expect("a key"));
    assert_repeat_finds_task_rerun(&fx, &keyed).await;

    let mut item = TaskSendItem::new("refuse_whole_task", fx.period_14d_class, b"{}".to_vec());
    item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("refuse_whole"));
    let limited = rerun_of(&fx, failed_run_of(&fx, &item).await);
    assert_repeat_finds_task_rerun(&fx, &limited).await;
}

/// A run of [`REFUSED`] that failed.
async fn failed_limited_run(h: &GraphTestHarness) -> Uuid {
    let batch = starts_of(vec![limited_start(h, REFUSED, REFUSING)]);
    let _started = start_workflow_batch(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &batch,
        StartMode::Fresh,
    )
    .await
    .expect("the source starts");
    let report = h
        .durable_turn_of(REFUSED, |_ctx| {
            Box::pin(async {
                Ok(DurableBodyResult::Failed {
                    error_code: "USER_ERR".to_owned(),
                    error_message: None,
                    error_data: None,
                })
            })
        })
        .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Failed { .. }),
        "got {:?}",
        report.outcome
    );
    batch.items[0].workflow_run_id
}

fn workflow_rerun_of(h: &GraphTestHarness, source: Uuid) -> WorkflowRerunRequest {
    WorkflowRerunRequest {
        command_id: mint_workflow_id().expect("an id"),
        source: at(h, source),
        operator_reason: "again".to_owned(),
        key: RerunKey::Unkeyed,
        trace: None,
    }
}

#[tokio::test]
async fn a_repeated_workflow_rerun_that_meets_the_late_commit_of_its_first_copy_at_a_full_run_limit_answers_its_command(
) {
    let h = workflows().await;
    let request = workflow_rerun_of(&h, failed_limited_run(&h).await);
    let copy = |mode| rerun_workflow_run(&h.pool, StatementLog::Off, None, None, &request, mode);
    let (first, repeat) =
        both_copies(h.db.url(), copy(StartMode::Fresh), copy(StartMode::Repeat)).await;
    let run = request.command_id;
    assert!(
        matches!(
            &first,
            Ok(WorkflowRerunAnswer::Started { workflow_run_id, .. }) if *workflow_run_id == run
        ),
        "the first copy commits: {first:?}"
    );
    assert!(
        matches!(
            &repeat,
            Ok(WorkflowRerunAnswer::AlreadyApplied { workflow_run_id, .. }) if *workflow_run_id == run
        ),
        "the repeat finds the command of the first copy: {repeat:?}"
    );
    h.teardown().await;
}

/// Who drops the leaf of a run.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DroppedBy {
    /// It commits its state on the id range before it touches a leaf.
    Retention,
    /// It drops the leaf and records nothing.
    Hand,
}

/// The answer of a workflow rerun whose source leaf is dropped while the rerun reads it.
async fn rerun_beside_the_drop_of_its_source(dropped_by: DroppedBy) -> WorkflowAbsenceReason {
    let h = workflows().await;
    let source = failed_limited_run(&h).await;
    let observer = perennial_core_store::test_support::connect(h.db.url()).await;
    let leaf: String = observer
        .query_one(
            "SELECT tableoid::regclass::text FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&source],
        )
        .await
        .expect("the leaf of the source")
        .get(0);
    if dropped_by == DroppedBy::Retention {
        let changed = observer
            .execute(
                "UPDATE perennial.perennial_partition_ranges SET state = 3, closed_at = now() \
                 WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
                &[&h.workflow_class_id, &source],
            )
            .await
            .expect("retention records that it takes the range");
        assert_eq!(changed, 1);
    }
    let dropper = Holder::connect(h.db.url()).await;
    dropper.begin().await;
    dropper.batch(&format!("DROP TABLE {leaf}")).await;
    let request = workflow_rerun_of(&h, source);
    let rerun = rerun_workflow_run(
        &h.pool,
        StatementLog::Off,
        None,
        None,
        &request,
        StartMode::Fresh,
    );
    let answer = beside_open_transaction(&observer, dropper.pid(), dropper.commit(), rerun).await;
    h.teardown().await;
    match answer {
        Err(WorkflowRerunError::Refused(WorkflowRerunRefusal::SourceAbsent(reason))) => reason,
        other => panic!("the source {source} is gone: {other:?}"),
    }
}

#[tokio::test]
async fn a_workflow_rerun_whose_source_leaf_drops_while_it_is_read_answers_that_retention_dropped_the_run(
) {
    assert_eq!(
        rerun_beside_the_drop_of_its_source(DroppedBy::Retention).await,
        WorkflowAbsenceReason::RunDroppedByRetention
    );
}

/// Marks the range of `run_id` in `class` as detaching and drops its leaf in
/// `parent_table`, so a subsequent read reports `RunDroppedByRetention`.
async fn drop_run_leaf_as_retention(client: &Client, parent_table: &str, class: i16, run_id: Uuid) {
    let leaf: String = client
        .query_one(
            &format!("SELECT tableoid::regclass::text FROM perennial.{parent_table} WHERE id = $1"),
            &[&run_id],
        )
        .await
        .expect("the leaf of the source")
        .get(0);
    let changed = client
        .execute(
            "UPDATE perennial.perennial_partition_ranges SET state = 3, closed_at = now() \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
            &[&class, &run_id],
        )
        .await
        .expect("retention records that it takes the range");
    assert_eq!(changed, 1);
    client
        .batch_execute(&format!("DROP TABLE {leaf}"))
        .await
        .expect("drop source leaf");
}

/// Retention drops the source of a task rerun after the first copy read it and
/// while the first copy commits: the repeat waits on the call lock of the
/// first copy and answers `AlreadyApplied` instead of a final `SourceAbsent`.
#[tokio::test]
async fn a_repeated_task_rerun_whose_source_is_dropped_while_its_first_copy_commits_answers_its_command(
) {
    let fx = TaskSendFixture::new().await;
    let plain = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let source = failed_run_of(&fx, &plain).await;
    let id = mint_task_id().expect("an id");
    let mut request = TaskRerunRequest::new(source, fx.period_30d_class, "again");
    request.command_id = Some(id);
    request.new_task_run_id = Some(id);
    let config = PrepareSendConfig::default();
    let copy = |mode| rerun_task(&fx.core, StatementLog::Off, None, &request, &config, mode);
    let source_class = fx.period_14d_class;
    let (first, repeat) = both_copies_with_change(
        fx.pool.url(),
        LockWait::Advisory,
        copy(SendMode::Fresh),
        move |client| async move {
            drop_run_leaf_as_retention(&client, "perennial_task_runs", source_class, source).await;
        },
        copy(SendMode::Repeat),
    )
    .await;
    assert!(
        matches!(
            &first,
            Ok(TaskRerunAnswer::Enqueued { new_task_run_id, .. }) if *new_task_run_id == id
        ),
        "the first copy commits: {first:?}"
    );
    assert!(
        matches!(
            &repeat,
            Ok(TaskRerunAnswer::AlreadyApplied { new_task_run_id, .. }) if *new_task_run_id == id
        ),
        "the repeat finds the command of the first copy: {repeat:?}"
    );
    let fresh = TaskRerunRequest::new(source, fx.period_30d_class, "after drop");
    let after = rerun_task(
        &fx.core,
        StatementLog::Off,
        None,
        &fresh,
        &config,
        SendMode::Fresh,
    )
    .await
    .expect("fresh rerun after drop");
    assert!(
        matches!(
            after,
            TaskRerunAnswer::Refused(TaskRerunRefusal::SourceAbsent {
                reason: TaskAbsenceReason::RunDroppedByRetention,
                ..
            })
        ),
        "the source was dropped by retention: {after:?}"
    );
}

/// A failed run of [`WAITS`] in `class` with `input`.
async fn failed_waiting_run_in(h: &GraphTestHarness, class: i16, input: Vec<u8>) -> Uuid {
    let mut item = WorkflowStartItem::new(WAITS, Some(1), class, input);
    item.declared_run_limit = Some(DeclaredRunLimitBinding::whole(WAITING));
    let batch = starts_of(vec![item]);
    let _started = start_workflow_batch(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &batch,
        StartMode::Fresh,
    )
    .await
    .expect("the source starts");
    let report = h
        .durable_turn_of(WAITS, |_ctx| {
            Box::pin(async {
                Ok(DurableBodyResult::Failed {
                    error_code: "USER_ERR".to_owned(),
                    error_message: None,
                    error_data: None,
                })
            })
        })
        .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Failed { .. }),
        "got {:?}",
        report.outcome
    );
    batch.items[0].workflow_run_id
}

/// Deletes `run_id` from its leaf in `perennial_workflow_runs` and marks its
/// range closed and purged, so a subsequent read reports
/// `RunDroppedByRetention` without taking an `ACCESS EXCLUSIVE` lock on the
/// parent class partition while a concurrent transaction inserts into another
/// leaf of that class.
async fn purge_workflow_run_as_retention(client: &Client, class: i16, run_id: Uuid) {
    let leaf: String = client
        .query_one(
            "SELECT tableoid::regclass::text FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run_id],
        )
        .await
        .expect("the leaf of the source")
        .get(0);
    let changed = client
        .execute(
            "UPDATE perennial.perennial_partition_ranges \
             SET state = 2, closed_at = now(), purged_at = now() \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
            &[&class, &run_id],
        )
        .await
        .expect("retention marks the source range purged");
    assert_eq!(changed, 1);
    let deleted = client
        .execute(&format!("DELETE FROM {leaf} WHERE id = $1"), &[&run_id])
        .await
        .expect("delete purged source row");
    assert_eq!(deleted, 1);
}

async fn assert_workflow_rerun_repeat_after_source_drop(
    h: &GraphTestHarness,
    below: i16,
    db_now: chrono::DateTime<chrono::Utc>,
    source: Uuid,
) {
    let request = WorkflowRerunRequest {
        command_id: mint_task_id_at(db_now.timestamp_millis()).expect("an id at db_now"),
        source: WorkflowRunLocation {
            workflow_run_id: source,
            retention_class_id: below,
        },
        operator_reason: "again".to_owned(),
        key: RerunKey::Unkeyed,
        trace: None,
    };
    let copy = |mode| rerun_workflow_run(&h.pool, StatementLog::Off, None, None, &request, mode);
    let (first, repeat) = both_copies_with_change(
        h.db.url(),
        LockWait::Advisory,
        copy(StartMode::Fresh),
        move |client| async move {
            purge_workflow_run_as_retention(&client, below, source).await;
        },
        copy(StartMode::Repeat),
    )
    .await;
    assert!(
        matches!(
            &first,
            Ok(WorkflowRerunAnswer::Started { workflow_run_id, .. })
                if *workflow_run_id == request.command_id
        ),
        "first copy commits: {first:?}"
    );
    assert_eq!(
        repeat.expect("repeat after drop"),
        WorkflowRerunAnswer::AlreadyApplied {
            workflow_run_id: request.command_id,
            replayed: false,
        }
    );
    let fresh_request = WorkflowRerunRequest {
        command_id: mint_task_id_at(db_now.timestamp_millis()).expect("fresh id"),
        ..request
    };
    let after = rerun_workflow_run(
        &h.pool,
        StatementLog::Off,
        None,
        None,
        &fresh_request,
        StartMode::Fresh,
    )
    .await;
    assert!(
        matches!(
            after,
            Err(WorkflowRerunError::Refused(
                WorkflowRerunRefusal::SourceAbsent(WorkflowAbsenceReason::RunDroppedByRetention)
            ))
        ),
        "the source was dropped by retention: {after:?}"
    );
}

async fn assert_workflow_rerun_repeat_after_limit_drop(
    h: &GraphTestHarness,
    db_now: chrono::DateTime<chrono::Utc>,
    source: Uuid,
) {
    let request = WorkflowRerunRequest {
        command_id: mint_task_id_at(db_now.timestamp_millis()).expect("an id at db_now"),
        source: at(h, source),
        operator_reason: "again".to_owned(),
        key: RerunKey::Unkeyed,
        trace: None,
    };
    let copy = |mode| rerun_workflow_run(&h.pool, StatementLog::Off, None, None, &request, mode);
    let (first, repeat) = both_copies_with_change(
        h.db.url(),
        LockWait::Advisory,
        copy(StartMode::Fresh),
        |client| async move {
            client
                .execute(
                    "UPDATE perennial.perennial_cluster_settings SET stored_value_limit = 1024",
                    &[],
                )
                .await
                .expect("lower stored_value_limit");
        },
        copy(StartMode::Repeat),
    )
    .await;
    assert!(
        matches!(
            &first,
            Ok(WorkflowRerunAnswer::Started { workflow_run_id, .. })
                if *workflow_run_id == request.command_id
        ),
        "first copy commits: {first:?}"
    );
    assert_eq!(
        repeat.expect("repeat after limit change"),
        WorkflowRerunAnswer::AlreadyApplied {
            workflow_run_id: request.command_id,
            replayed: false,
        }
    );
}

/// Retention drops the source leaf (or the registered value limit lowers)
/// while the first copy of a workflow rerun commits: the repeat waits on the
/// root start lock of the first copy and answers `AlreadyApplied`.
#[tokio::test]
async fn a_repeated_workflow_rerun_refused_before_its_lock_while_its_first_copy_commits_answers_its_command(
) {
    let h = workflows().await;
    let below = h.ids.retention_classes[&RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: CLASS_BELOW,
    }];
    let source = failed_waiting_run_in(&h, below, b"{}".to_vec()).await;
    let big_input = format!("\"{}\"", "a".repeat(2_048)).into_bytes();
    let source2 = failed_waiting_run_in(&h, h.workflow_class_id, big_input).await;
    h.advance_clock(86_400).await;
    let observer = perennial_core_store::test_support::connect(h.db.url()).await;
    let db_now: chrono::DateTime<chrono::Utc> = observer
        .query_one("SELECT perennial.perennial_clock_timestamp()", &[])
        .await
        .expect("clock")
        .get(0);
    assert_workflow_rerun_repeat_after_source_drop(&h, below, db_now, source).await;
    assert_workflow_rerun_repeat_after_limit_drop(&h, db_now, source2).await;
    h.teardown().await;
}

/// A drop with no state on the id range is not one of retention.
#[tokio::test]
async fn a_workflow_rerun_whose_source_leaf_is_dropped_by_hand_while_it_is_read_says_so() {
    assert_eq!(
        rerun_beside_the_drop_of_its_source(DroppedBy::Hand).await,
        WorkflowAbsenceReason::RunDroppedOutsideRetention
    );
}
