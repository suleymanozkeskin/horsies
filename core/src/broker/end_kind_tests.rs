//! Tests of each end kind of a task run (`ended_by`), the statements of an
//! end batch, and its lock order.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::terminalization::{
    end_task_run, end_task_run_batch, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome,
};
use crate::durable::{
    ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING, ERROR_CODE_STOPPED_BY_WORKFLOW_CODE,
};
use crate::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendDue, TaskSendItem,
};
use crate::test_support::{CapturedEvent, LogCapture};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::run_end_support::{
    claim_without_begin, pump_graph_of, step_of,
};
use crate::workflow_engine::port_tests::support::{GraphTestHarness, HarnessConfig};
use perennial_core_model::catalog::{AttemptEndedBy, BuiltInCode};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::core::lifecycle::AttemptFence;

const CANCEL_CODE: &str = "TASK_CANCELLED";
const CANCELLED_BY_RUN_CODE: &str = "CANCELLED_BY_RUN";
const REFUSED_CODE: &str = "REFUSED_BY_RUN_LIMIT";
/// The writes of one end batch of any size: the one statement that calls the writer.
const WRITER_STATEMENT: &str = "terminalization_call_end_task_run_batch";
/// The batch size of the statement count test: well above one.
const WIDE_BATCH: usize = 16;

fn refuse_limited_config() -> HarnessConfig {
    HarnessConfig::default()
        .with_run_limit(RunLimitDeclaration {
            name: "lim.end_refuse".to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Refuse,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_task(
            "t.limited",
            Some(RunLimitBinding {
                limit_name: "lim.end_refuse".to_owned(),
                scope: RunLimitScope::WholeLimit,
            }),
        )
}

async fn harness() -> GraphTestHarness {
    let mut h = GraphTestHarness::new(refuse_limited_config()).await;
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h
}

/// Sends one plain task run (queue entry state 1, origin 1).
async fn send_plain(h: &GraphTestHarness, task: &str, due: TaskSendDue) -> Uuid {
    let mut item = TaskSendItem::new(task, h.task_class_id, b"1".to_vec());
    item.due = due;
    if task == "t.limited" {
        item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("lim.end_refuse"));
    }
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send");
    let answer = send_task(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("the send");
    match answer.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other @ SendItemOutcome::Replayed { .. } => panic!("expected a sent run, got {other:?}"),
    }
}

/// The fence of the attempt that the next claim and begin took.
async fn begun_fence(h: &GraphTestHarness) -> AttemptFence {
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("a claimable task run");
    fence_of(h, &running.claimed)
}

fn fence_of(h: &GraphTestHarness, claimed: &crate::broker::claims::ClaimedAttempt) -> AttemptFence {
    AttemptFence {
        task_run_id: claimed.task_run_id,
        claim_generation: claimed.claim_generation,
        worker_id: h.ids.worker_id,
        attempt: claimed.attempt,
    }
}

async fn end_one(h: &GraphTestHarness, item: &EndTaskRunItem) -> EndTaskRunItemOutcome {
    end_task_run(
        &h.pool,
        StatementLog::Off,
        None,
        item,
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("the end batch")
}

/// The end row of a task run: its outcome code, `ended_by` code and error code.
async fn end_row(h: &GraphTestHarness, task_run_id: Uuid) -> (i16, i16, Option<String>) {
    let client = crate::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT e.outcome, e.ended_by, ec.code \
             FROM perennial.perennial_task_run_ends e \
             LEFT JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
             WHERE e.task_run_id = $1",
            &[&task_run_id],
        )
        .await
        .expect("the end row");
    (row.get(0), row.get(1), row.get(2))
}

async fn has_end_row(h: &GraphTestHarness, task_run_id: Uuid) -> bool {
    let client = crate::test_support::connect(h.db.url()).await;
    let count: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
            &[&task_run_id],
        )
        .await
        .expect("count")
        .get(0);
    count > 0
}

fn is_applied(outcome: &EndTaskRunItemOutcome) -> bool {
    matches!(outcome, EndTaskRunItemOutcome::Applied { .. })
}

#[tokio::test]
async fn ended_by_worker_ends_a_begun_attempt_and_refuses_a_stale_claim_generation() {
    let h = harness().await;
    let task = send_plain(&h, "t.a", TaskSendDue::Immediate).await;
    let fence = begun_fence(&h).await;
    assert_eq!(fence.task_run_id, task);
    let stale = AttemptFence {
        claim_generation: fence.claim_generation + 1,
        ..fence
    };
    let stale_item = EndTaskRunItem::worker_completed(stale, h.task_class_id, None);
    assert!(matches!(
        end_one(&h, &stale_item).await,
        EndTaskRunItemOutcome::LostClaim { .. }
    ));
    assert!(!has_end_row(&h, task).await, "a refused end writes nothing");

    let item = EndTaskRunItem::worker_completed(fence, h.task_class_id, Some(b"1".to_vec()));
    assert!(is_applied(&end_one(&h, &item).await));
    assert_eq!(end_row(&h, task).await, (1, 1, None));
    h.teardown().await;
}

#[tokio::test]
async fn ended_by_recovery_ends_a_begun_attempt_and_refuses_an_attempt_that_was_never_begun() {
    let h = harness().await;
    let claimed_only = send_plain(&h, "t.a", TaskSendDue::Immediate).await;
    let claimed = claim_without_begin(&h).await;
    assert_eq!(claimed.task_run_id, claimed_only);
    let item = EndTaskRunItem::recovery_worker_lost(fence_of(&h, &claimed), h.task_class_id, None);
    assert!(matches!(
        end_one(&h, &item).await,
        EndTaskRunItemOutcome::SourceStateConflict { .. }
    ));
    assert!(!has_end_row(&h, claimed_only).await);

    let begun = send_plain(&h, "t.a", TaskSendDue::Immediate).await;
    let fence = begun_fence(&h).await;
    assert_eq!(fence.task_run_id, begun);
    let item = EndTaskRunItem::recovery_worker_lost(fence, h.task_class_id, None);
    assert!(is_applied(&end_one(&h, &item).await));
    let (outcome, ended_by, code) = end_row(&h, begun).await;
    assert_eq!((outcome, ended_by), (2, 2));
    assert_eq!(
        code.as_deref(),
        Some(BuiltInCode::AttemptLostWithWorker.as_str())
    );
    h.teardown().await;
}

fn cancel_item(h: &GraphTestHarness, task: Uuid, by: AttemptEndedBy, code: &str) -> EndTaskRunItem {
    EndTaskRunItem::cancelled(task, h.task_class_id, by, code)
}

#[tokio::test]
async fn ended_by_task_run_cancel_ends_a_waiting_task_run_and_refuses_a_begun_one() {
    let h = harness().await;
    let waiting = send_plain(&h, "t.a", TaskSendDue::Immediate).await;
    let item = cancel_item(&h, waiting, AttemptEndedBy::TaskRunCancel, CANCEL_CODE);
    assert!(is_applied(&end_one(&h, &item).await));
    assert_eq!(
        end_row(&h, waiting).await,
        (3, 3, Some(CANCEL_CODE.to_owned()))
    );

    let begun = send_plain(&h, "t.a", TaskSendDue::Immediate).await;
    let _fence = begun_fence(&h).await;
    let item = cancel_item(&h, begun, AttemptEndedBy::TaskRunCancel, CANCEL_CODE);
    assert!(matches!(
        end_one(&h, &item).await,
        EndTaskRunItemOutcome::SourceStateConflict { .. }
    ));
    assert!(!has_end_row(&h, begun).await);
    h.teardown().await;
}

/// The task run of the only step of a graph run, with its entry waiting (origin 4).
async fn waiting_step_task_run(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _built = pump_graph_of(h, "wf.main")
        .await
        .expect("the build wake-up");
    step_of(h, run, "only")
        .await
        .task_run_id
        .expect("the step task run")
}

#[tokio::test]
async fn ended_by_workflow_run_ending_ends_a_step_task_run_and_refuses_a_plain_one() {
    let h = harness().await;
    let step = waiting_step_task_run(&h).await;
    let item = cancel_item(
        &h,
        step,
        AttemptEndedBy::WorkflowRunEnding,
        ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING,
    );
    assert!(is_applied(&end_one(&h, &item).await));
    let (outcome, ended_by, _code) = end_row(&h, step).await;
    assert_eq!((outcome, ended_by), (3, 4));

    let plain = send_plain(&h, "t.echo", TaskSendDue::Immediate).await;
    let item = cancel_item(
        &h,
        plain,
        AttemptEndedBy::WorkflowRunEnding,
        ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING,
    );
    assert!(matches!(
        end_one(&h, &item).await,
        EndTaskRunItemOutcome::SourceStateConflict { .. }
    ));
    assert!(
        !has_end_row(&h, plain).await,
        "the ending of a run never ends a task run it did not start"
    );
    h.teardown().await;
}

#[tokio::test]
async fn ended_by_deadline_expiry_expires_a_waiting_task_run_and_refuses_a_begun_one() {
    let h = harness().await;
    let waiting = send_plain(&h, "t.a", TaskSendDue::Immediate).await;
    let code = perennial_core_model::catalog::DeadlineCause::DeadlinePassedBeforeAttempt;
    let item = EndTaskRunItem::deadline_passed(waiting, h.task_class_id, None, code);
    assert!(is_applied(&end_one(&h, &item).await));
    assert_eq!(
        end_row(&h, waiting).await,
        (4, 5, Some(code.as_str().to_owned()))
    );

    let begun = send_plain(&h, "t.a", TaskSendDue::Immediate).await;
    let _fence = begun_fence(&h).await;
    let item = EndTaskRunItem::deadline_passed(begun, h.task_class_id, None, code);
    assert!(matches!(
        end_one(&h, &item).await,
        EndTaskRunItemOutcome::SourceStateConflict { .. }
    ));
    assert!(!has_end_row(&h, begun).await);
    h.teardown().await;
}

#[tokio::test]
async fn ended_by_stopped_by_workflow_code_ends_a_step_task_run_and_refuses_a_plain_one() {
    let h = harness().await;
    let step = waiting_step_task_run(&h).await;
    let item = cancel_item(
        &h,
        step,
        AttemptEndedBy::StoppedByWorkflowCode,
        ERROR_CODE_STOPPED_BY_WORKFLOW_CODE,
    );
    assert!(is_applied(&end_one(&h, &item).await));
    let (outcome, ended_by, code) = end_row(&h, step).await;
    assert_eq!((outcome, ended_by), (3, 6));
    assert_eq!(code.as_deref(), Some(ERROR_CODE_STOPPED_BY_WORKFLOW_CODE));

    let plain = send_plain(&h, "t.echo", TaskSendDue::Immediate).await;
    let item = cancel_item(
        &h,
        plain,
        AttemptEndedBy::StoppedByWorkflowCode,
        ERROR_CODE_STOPPED_BY_WORKFLOW_CODE,
    );
    assert!(matches!(
        end_one(&h, &item).await,
        EndTaskRunItemOutcome::SourceStateConflict { .. }
    ));
    h.teardown().await;
}

#[tokio::test]
async fn ended_by_task_run_cancel_by_run_ends_a_waiting_task_run_and_refuses_a_begun_one() {
    let h = harness().await;
    let waiting = send_plain(&h, "t.a", TaskSendDue::Immediate).await;
    let item = cancel_item(
        &h,
        waiting,
        AttemptEndedBy::TaskRunCancelByRun,
        CANCELLED_BY_RUN_CODE,
    );
    assert!(is_applied(&end_one(&h, &item).await));
    assert_eq!(
        end_row(&h, waiting).await,
        (3, 7, Some(CANCELLED_BY_RUN_CODE.to_owned()))
    );

    let begun = send_plain(&h, "t.a", TaskSendDue::Immediate).await;
    let _fence = begun_fence(&h).await;
    let item = cancel_item(
        &h,
        begun,
        AttemptEndedBy::TaskRunCancelByRun,
        CANCELLED_BY_RUN_CODE,
    );
    assert!(matches!(
        end_one(&h, &item).await,
        EndTaskRunItemOutcome::SourceStateConflict { .. }
    ));
    assert!(!has_end_row(&h, begun).await);
    h.teardown().await;
}

#[tokio::test]
async fn ended_by_refused_by_run_limit_ends_an_arriving_task_run_and_refuses_a_waiting_one() {
    let h = harness().await;
    let _holder = send_plain(&h, "t.limited", TaskSendDue::Immediate).await;
    let arriving = send_plain(
        &h,
        "t.limited",
        TaskSendDue::AfterDelay(Duration::from_secs(30)),
    )
    .await;
    let entry = crate::workflow_engine::port_tests::run_end_support::queue_entry_of(&h, arriving)
        .await
        .expect("the entry of the arriving run");
    assert_eq!(entry.state, 7, "a delayed limited run waits to arrive");
    let item = cancel_item(
        &h,
        arriving,
        AttemptEndedBy::RefusedByRunLimit,
        REFUSED_CODE,
    );
    assert!(is_applied(&end_one(&h, &item).await));
    let (outcome, ended_by, code) = end_row(&h, arriving).await;
    assert_eq!((outcome, ended_by), (3, 8));
    assert_eq!(code.as_deref(), Some(REFUSED_CODE));

    let waiting = send_plain(&h, "t.a", TaskSendDue::Immediate).await;
    let item = cancel_item(&h, waiting, AttemptEndedBy::RefusedByRunLimit, REFUSED_CODE);
    assert!(matches!(
        end_one(&h, &item).await,
        EndTaskRunItemOutcome::SourceStateConflict { .. }
    ));
    assert!(!has_end_row(&h, waiting).await);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The statements of an end batch
// ---------------------------------------------------------------------------

/// The names of the core statements that one end batch ran.
async fn statements_of(h: &GraphTestHarness, items: &[EndTaskRunItem]) -> Vec<String> {
    let capture = LogCapture::new();
    {
        let _capturing = capture.set_default();
        let outcome = end_task_run_batch(
            &h.pool,
            StatementLog::Info,
            None,
            items,
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("the end batch");
        assert!(outcome.results.iter().all(|(_, one)| is_applied(one)));
    }
    capture
        .events()
        .iter()
        .filter(|event: &&CapturedEvent| event.target == "perennial.sql")
        .filter_map(|event| event.field("statement").map(str::to_owned))
        .collect()
}

fn writer_calls(statements: &[String]) -> usize {
    statements
        .iter()
        .filter(|name| name.as_str() == WRITER_STATEMENT)
        .count()
}

#[tokio::test]
async fn an_end_batch_writes_with_one_statement_whatever_its_size() {
    let h = harness().await;
    let single = send_plain(&h, "t.a", TaskSendDue::Immediate).await;
    let one = [cancel_item(
        &h,
        single,
        AttemptEndedBy::TaskRunCancel,
        CANCEL_CODE,
    )];
    let one_statements = statements_of(&h, &one).await;
    assert_eq!(writer_calls(&one_statements), 1);

    let mut wide = Vec::with_capacity(WIDE_BATCH);
    for _ in 0..WIDE_BATCH {
        let task = send_plain(&h, "t.a", TaskSendDue::Immediate).await;
        wide.push(cancel_item(
            &h,
            task,
            AttemptEndedBy::TaskRunCancel,
            CANCEL_CODE,
        ));
    }
    let wide_statements = statements_of(&h, &wide).await;
    assert_eq!(writer_calls(&wide_statements), 1, "{wide_statements:?}");
    assert_eq!(
        wide_statements.len(),
        one_statements.len(),
        "the statements of a batch do not grow with its items"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_failed_attempt_with_a_retry_and_a_completed_attempt_write_with_the_same_statements() {
    let h = harness().await;
    let completed = send_plain(&h, "t.a", TaskSendDue::Immediate).await;
    let fence = begun_fence(&h).await;
    assert_eq!(fence.task_run_id, completed);
    let done = [EndTaskRunItem::worker_completed(
        fence,
        h.task_class_id,
        None,
    )];
    let completed_statements = statements_of(&h, &done).await;

    let mut retried_item = TaskSendItem::new("t.a", h.task_class_id, b"1".to_vec());
    retried_item.max_attempts = 3;
    let prepared = prepare_task_send(&retried_item, &PrepareSendConfig::default()).expect("send");
    let retried = send_task(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("the send");
    assert!(matches!(retried.item, SendItemOutcome::Sent { .. }));
    let fence = begun_fence(&h).await;
    let retry = crate::broker::terminalization::EndTaskRunRetry {
        delay: Duration::from_secs(5),
        retry_route_id: None,
        next_suspect_count: None,
    };
    let failed = [EndTaskRunItem::worker_failed(
        fence,
        h.task_class_id,
        perennial_core_model::catalog::SeatEndCode::BodyEnded,
        None,
        "TEMP_ERR",
        None,
        None,
        Some(retry),
    )];
    let outcome = end_task_run(
        &h.pool,
        StatementLog::Off,
        None,
        &failed[0],
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("the retry end");
    assert!(
        outcome.is_retry(),
        "the failed attempt is retried, got {outcome:?}"
    );
    assert_eq!(writer_calls(&completed_statements), 1);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The lock order of an end batch
// ---------------------------------------------------------------------------

/// The advisory lock that a holder takes before the end batch starts.
enum HeldLock {
    /// The exclusive lock of a workflow run: the end batch needs it shared.
    WorkflowRun(Uuid),
    /// The lock of a run limit key.
    LimitKey { limit_id: i32, digest: Uuid },
}

const WORKFLOW_LOCK_CLASS: i32 = 1_213_354_823;
const LIMIT_KEY_LOCK_CLASS: i32 = 1_213_354_828;
const BLOCK_POLLS: u32 = 200;
const BLOCK_POLL_INTERVAL: Duration = Duration::from_millis(25);

async fn take_lock(holder: &tokio_postgres::Client, lock: &HeldLock) {
    let taken = match lock {
        HeldLock::WorkflowRun(run) => holder
            .execute(
                "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
                &[&WORKFLOW_LOCK_CLASS, run],
            )
            .await,
        HeldLock::LimitKey { limit_id, digest } => holder
            .execute(
                "SELECT pg_advisory_xact_lock($1, perennial.perennial_run_limit_lock_key($2, $3))",
                &[&LIMIT_KEY_LOCK_CLASS, limit_id, digest],
            )
            .await,
    };
    taken.expect("the holder takes its advisory lock");
}

async fn a_backend_waits_for_an_advisory_lock(client: &tokio_postgres::Client) -> bool {
    let waiting: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock' \
               AND wait_event = 'advisory'",
            &[],
        )
        .await
        .expect("read the waiting backends")
        .get(0);
    waiting > 0
}

/// Holds `lock`, starts the end of `item`, and shows that the end waits for
/// the advisory lock while the queue entry of `task` is still unlocked.
async fn assert_end_waits_for_the_lock_before_the_entry(
    h: &GraphTestHarness,
    lock: HeldLock,
    task: Uuid,
    item: EndTaskRunItem,
) {
    let holder = crate::test_support::connect(h.db.url()).await;
    holder.batch_execute("BEGIN").await.expect("begin");
    take_lock(&holder, &lock).await;
    let pool = std::sync::Arc::clone(&h.pool);
    let ending = tokio::spawn(async move {
        end_task_run(
            &pool,
            StatementLog::Off,
            None,
            &item,
            EndBatchOptions::default(),
            None,
        )
        .await
    });
    let observer = crate::test_support::connect(h.db.url()).await;
    let mut blocked = false;
    for _ in 0..BLOCK_POLLS {
        if a_backend_waits_for_an_advisory_lock(&observer).await {
            blocked = true;
            break;
        }
        tokio::time::sleep(BLOCK_POLL_INTERVAL).await;
    }
    assert!(blocked, "the end batch waits for the advisory lock");
    let entry = observer
        .query_one(
            "SELECT task_run_id FROM perennial.perennial_attempt_queue \
             WHERE task_run_id = $1 FOR UPDATE NOWAIT",
            &[&task],
        )
        .await;
    assert!(
        entry.is_ok(),
        "no queue entry is locked before the advisory locks"
    );
    holder.batch_execute("ROLLBACK").await.expect("release");
    let outcome = ending.await.expect("the end task").expect("the end batch");
    assert!(is_applied(&outcome));
}

#[tokio::test]
async fn an_end_batch_takes_the_workflow_run_lock_before_it_locks_a_queue_entry() {
    let h = harness().await;
    let step = waiting_step_task_run(&h).await;
    let client = crate::test_support::connect(h.db.url()).await;
    let run: Uuid = client
        .query_one(
            "SELECT workflow_run_id FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&step],
        )
        .await
        .expect("the step entry")
        .get(0);
    let item = cancel_item(
        &h,
        step,
        AttemptEndedBy::WorkflowRunEnding,
        ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING,
    );
    assert_end_waits_for_the_lock_before_the_entry(&h, HeldLock::WorkflowRun(run), step, item)
        .await;
    h.teardown().await;
}

#[tokio::test]
async fn an_end_batch_takes_the_limit_key_lock_before_it_locks_a_queue_entry() {
    let h = harness().await;
    let limited = send_plain(&h, "t.limited", TaskSendDue::Immediate).await;
    let client = crate::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT run_limit_id, limit_key_digest FROM perennial.perennial_attempt_queue \
             WHERE task_run_id = $1",
            &[&limited],
        )
        .await
        .expect("the limited entry");
    let lock = HeldLock::LimitKey {
        limit_id: row.get(0),
        digest: row.get(1),
    };
    let item = cancel_item(&h, limited, AttemptEndedBy::TaskRunCancel, CANCEL_CODE);
    assert_end_waits_for_the_lock_before_the_entry(&h, lock, limited, item).await;
    h.teardown().await;
}
