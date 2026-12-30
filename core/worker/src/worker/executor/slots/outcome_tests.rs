//! PostgreSQL 18.2 integration tests for [`OutcomeWriter`] settling attempt
//! ends through the unified 64-item [`FinalizeBatcher`] (`perennial_end_task_run`)
//! and `perennial_release_attempt`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use uuid::Uuid;

use super::dispatch::{
    AttemptEnd, CancelledEnd, ClaimedTask, NotRunCause, RetryFacts, RetryPlacement, Settlement,
    TerminalState, TimeoutCancel, TimeoutSeen, WrittenEnd,
};
use super::outcome::OutcomeWriter;
use crate::worker::executor::protocol::ReportedResult;
use crate::worker::executor::protocol::RunWorkflow;
use crate::worker::held_ends::test_held_ends_with;
use crate::worker::reconnect_flush::LockRegains;
use perennial_core_model::catalog::{BuiltInCode, RunEndKind};
use perennial_core_model::core::config::payload::PayloadPolicy;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::retry::read_stored_options;
use perennial_core_model::core::trace_carrier::StoredTraceId;
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec};
use perennial_core_model::events::{AttemptStart, RunTrace};
use perennial_core_store::broker::claims::{read_task_run_inputs, TaskRunInputKey};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::history_reads::read_task_run_attempts;
use perennial_core_store::broker::terminalization::RunKey;
use perennial_core_store::feed::event::TaskRunEndCause;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::reads::{TaskAttemptEntryStatus, TaskReadOutcome};
use perennial_core_store::test_support::partitions::covered_task_range;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

pub(super) async fn seed_codes(fx: &TaskSendFixture) {
    let mut codes: Vec<&str> = BuiltInCode::ALL.iter().map(|c| c.as_str()).collect();
    codes.push("TASK_CANCELLED");
    codes.push("CUSTOM_ERR");
    for (i, code) in codes.iter().enumerate() {
        sql::query(
            "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
             VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
        )
        .bind(5200 + i as i32)
        .bind(*code)
        .execute(&fx.pool)
        .await
        .unwrap();
    }
}

pub(super) async fn make_claimed_task(
    fx: &TaskSendFixture,
    state: i16,
    max_attempts: i16,
    options_json: Option<&str>,
) -> ClaimedTask {
    let cfg = PrepareSendConfig::default();
    let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    item.max_attempts = max_attempts;
    let prepared = prepare_task_send(&item, &cfg).unwrap();
    let task_id = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let gen: i64 = if state == 2 {
        sql::query_scalar(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 2, worker_id = $2, \
                 claim_generation = nextval('perennial.perennial_claim_generation'), \
                 claimed_at = perennial.perennial_now(), \
                 lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1 RETURNING claim_generation",
        )
        .bind(task_id)
        .bind(fx.ids.worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap()
    } else {
        sql::query_scalar(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 3, worker_id = $2, \
                 claim_generation = nextval('perennial.perennial_claim_generation'), \
                 claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
                 lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1 RETURNING claim_generation",
        )
        .bind(task_id)
        .bind(fx.ids.worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap()
    };

    let now = Utc::now();
    ClaimedTask {
        task_id,
        tree_root: perennial_core_model::core::value_codec::CodecRoot::task_run(task_id),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        operation_chain_root: task_id,
        lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
        task_name: "plain_task".to_owned(),
        queue_name: "default".to_owned(),
        claimed_at: now,
        claim_generation: gen,
        begun_at: now,
        retention_class_id: fx.period_14d_class,
        origin: 1,
        execution: ExecutionMode::SharedAsync,
        workflow: RunWorkflow::NotInWorkflow,
        retry: RetryFacts {
            retry_count: 0,
            max_retries: i32::from(max_attempts - 1),
        },
        options: read_stored_options(options_json),
        trace: RunTrace::NoCarrier,
        trace_id: StoredTraceId::NoTraceId,
    }
}

/// A codec that raises for each value.
struct RefusingCodec;

impl ValueCodec for RefusingCodec {
    fn encode(&self, _data: &[u8], _context: &CodecContext) -> Vec<u8> {
        panic!("the codec refuses the value")
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(data.to_vec())
    }
}

/// The body returned, and the value codec refuses its result for one half of
/// the self-stop time. The run gets another attempt when its policy names
/// `RESULT_REFUSED_BY_VALUE_CODEC`, and ends failed when it does not (even if
/// the policy names `RESULT_REFUSED_BY_DATABASE`).
#[tokio::test]
async fn a_result_that_the_codec_refuses_is_retried_when_the_policy_names_its_code() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = OutcomeWriter::new(
        Arc::new(
            perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 6),
        ),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
        test_held_ends_with(LockRegains::new(), Duration::from_secs(4)),
    )
    .with_codec_and_routes(Some(Arc::new(RefusingCodec)), HashMap::new());
    let policy_of = |code: &str| {
        format!(
            r#"{{"retry_policy":{{"max_retries":2,"intervals_micros":[1000000,2000000],"backoff_strategy":"fixed","jitter_percent":0,"retry_for":["{code}"]}}}}"#
        )
    };
    let settle = async |named: &str| {
        let task = make_claimed_task(&fx, 3, 3, Some(&policy_of(named))).await;
        let end = AttemptEnd::Result {
            result: ReportedResult::of_envelope_text(
                r#"{"__h_task_result__":true,"ok":{"n":7},"err":null}"#,
            ),
            start: AttemptStart::Reported {
                started_at: task.begun_at,
            },
        };
        writer.settle(&task, end).await
    };

    let retried = settle(BuiltInCode::ResultRefusedByValueCodec.as_str()).await;
    let ended_db_only = settle(BuiltInCode::ResultRefusedByDatabase.as_str()).await;
    let ended = settle("CUSTOM_ERR").await;

    assert!(
        matches!(
            retried,
            Settlement::Written(WrittenEnd::RetryScheduled { retry_count: 1, .. })
        ),
        "{retried:?}"
    );
    assert_eq!(
        ended_db_only,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Failed))
    );
    assert_eq!(
        ended,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Failed))
    );
}

#[tokio::test]
async fn outcome_writer_settles_completed_retry_isolated_release_and_state5_override() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;

    let queue_id = fx.ids.queues["default"];
    let isolated_route_id: i32 = sql::query_scalar(
        "SELECT route_id FROM perennial.perennial_claim_routes \
         WHERE queue_id = $1 AND execution_mode = 1",
    )
    .bind(queue_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    let mut routes = HashMap::new();
    routes.insert("default".to_owned(), isolated_route_id);
    let writer_pool = Arc::new(
        perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 6),
    );
    let writer = OutcomeWriter::new(
        writer_pool,
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::held_ends::test_held_ends(),
    )
    .with_codec_and_routes(None, routes);

    // 1. NotDispatched releases state = 2 back to state = 1.
    let t_rel = make_claimed_task(&fx, 2, 1, None).await;
    let s_rel = writer
        .settle(&t_rel, AttemptEnd::NotDispatched(NotRunCause::PoolStopping))
        .await;
    assert_eq!(s_rel, Settlement::Written(WrittenEnd::ClaimReleased));
    let rel_state: i16 = sql::query_scalar(
        "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(t_rel.task_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(rel_state, 1);

    // 2. Ok envelope settles as Completed via unified batcher.
    let t_ok = make_claimed_task(&fx, 3, 1, None).await;
    let s_ok = writer
        .settle(
            &t_ok,
            AttemptEnd::Result {
                result: ReportedResult::of_envelope_text(
                    r#"{"__h_task_result__":true,"ok":{"n":7},"err":null}"#,
                ),
                start: AttemptStart::Reported {
                    started_at: t_ok.begun_at,
                },
            },
        )
        .await;
    assert_eq!(
        s_ok,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
    );

    // 3. A timeout whose run its child reported stuck retries onto the
    //    ISOLATED route when its policy names TASK_TIMEOUT.
    let retry_opts = r#"{"retry_policy":{"max_retries":2,"intervals_micros":[1000000,2000000],"backoff_strategy":"fixed","jitter_percent":0,"retry_for":["TASK_TIMEOUT"]}}"#;
    let t_loop = make_claimed_task(&fx, 3, 3, Some(retry_opts)).await;
    let s_loop = writer
        .settle(
            &t_loop,
            AttemptEnd::TimedOut {
                timeout: crate::worker::executor::protocol::TaskTimeoutMicros::new(1_000_000)
                    .expect("a timeout of one second"),
                retry: RetryPlacement::Isolated,
                cancel: TimeoutCancel::NoSignal,
                seen: TimeoutSeen::AtKill,
            },
        )
        .await;
    assert!(matches!(
        s_loop,
        Settlement::Written(WrittenEnd::RetryScheduled { retry_count: 1, .. })
    ));
    let (next_state, next_attempt, next_route): (i16, i16, i32) = sql::query_as(
        "SELECT state, attempt, route_id FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(t_loop.task_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(
        (next_state, next_attempt, next_route),
        (1, 2, isolated_route_id)
    );

    // 4. State-5 stop request overrides worker completion to Cancelled in DB.
    let t_cancel = make_claimed_task(&fx, 3, 1, None).await;
    sql::query(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 5, stop_cause = 3, \
             stop_requested_at = greatest(perennial.perennial_clock_timestamp(), begun_at) \
         WHERE task_run_id = $1",
    )
    .bind(t_cancel.task_id)
    .execute(&fx.pool)
    .await
    .unwrap();

    let _ = writer
        .settle(
            &t_cancel,
            AttemptEnd::Result {
                result: ReportedResult::of_envelope_text(
                    r#"{"__h_task_result__":true,"ok":99,"err":null}"#,
                ),
                start: AttemptStart::Reported {
                    started_at: t_cancel.begun_at,
                },
            },
        )
        .await;
    let outcome_code: i16 = sql::query_scalar(
        "SELECT outcome FROM perennial.perennial_task_run_ends \
         WHERE task_run_id = $1 AND retention_class_id = $2",
    )
    .bind(t_cancel.task_id)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(outcome_code, RunEndKind::Cancelled.to_db_code());

    // 5. Stale claim generation reports NotHeld.
    let mut t_stale = make_claimed_task(&fx, 3, 1, None).await;
    t_stale.claim_generation += 999;
    let s_stale = writer
        .settle(
            &t_stale,
            AttemptEnd::Result {
                result: ReportedResult::of_envelope_text(
                    r#"{"__h_task_result__":true,"ok":1,"err":null}"#,
                ),
                start: AttemptStart::Reported {
                    started_at: t_stale.begun_at,
                },
            },
        )
        .await;
    assert_eq!(s_stale, Settlement::NotHeld);

    let _ = writer
        .batcher()
        .close(std::time::Duration::from_secs(5))
        .await;
    let _ = Uuid::nil();
}

/// The end of a timeout whose child was killed and never seen to exit stores
/// that fact (exit kind 5, no value) beside its seat end 9; an exit that was
/// seen stores nothing there.
#[tokio::test]
async fn a_timeout_stores_an_exit_of_its_killed_child_that_was_not_seen() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = OutcomeWriter::new(
        Arc::new(
            perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 2),
        ),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::held_ends::test_held_ends(),
    );
    for (seen, exit_kind) in [
        (TimeoutSeen::AtKillExitNotSeen, Some(5_i16)),
        (TimeoutSeen::AtKill, None),
    ] {
        let task = make_claimed_task(&fx, 3, 1, None).await;
        let end = AttemptEnd::TimedOut {
            timeout: crate::worker::executor::protocol::TaskTimeoutMicros::new(1_000_000)
                .expect("a timeout of one second"),
            retry: RetryPlacement::SameClass,
            cancel: TimeoutCancel::NoSignal,
            seen,
        };

        let settled = writer.settle(&task, end).await;

        assert_eq!(
            settled,
            Settlement::Written(WrittenEnd::Terminal(TerminalState::Failed)),
            "{seen:?}"
        );
        let stored: (Option<i16>, Option<i16>, Option<i32>) = sql::query_as(
            "SELECT ended_how, exit_kind, exit_value FROM perennial.perennial_task_run_ends \
             WHERE task_run_id = $1 AND retention_class_id = $2",
        )
        .bind(task.task_id)
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(stored, (Some(9), exit_kind, None), "{seen:?}");
    }
    let _closed = writer
        .batcher()
        .close(std::time::Duration::from_secs(5))
        .await;
}

/// A run whose stop request reached it while it ran ends cancelled once its
/// body stopped: the writer writes the end of the stopped attempt (seat end
/// `StoppedAtStopRequest`), also when the worker killed the child after the
/// cancel, and the run ends cancelled with the stopper's cause. A writer that
/// wrote nothing left the run stop requested for ever.
#[tokio::test]
async fn a_body_that_stopped_at_a_stop_request_ends_its_run_cancelled() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = OutcomeWriter::new(
        Arc::new(
            perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 2),
        ),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::held_ends::test_held_ends(),
    );
    for stop_cause in [3_i16, 7_i16] {
        let end = AttemptEnd::Cancelled(CancelledEnd::ChildKilled);
        let task = make_claimed_task(&fx, 3, 3, None).await;
        sql::query(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 5, stop_cause = $2, \
                 stop_requested_at = greatest(perennial.perennial_clock_timestamp(), begun_at) \
             WHERE task_run_id = $1",
        )
        .bind(task.task_id)
        .bind(stop_cause)
        .execute(&fx.pool)
        .await
        .unwrap();

        let label = format!("stop cause {stop_cause}, {end:?}");
        assert_eq!(
            writer.settle(&task, end).await,
            Settlement::RecordedByCancel,
            "{label}"
        );
        let (outcome, ended_by, ended_how, code): (i16, i16, Option<i16>, String) = sql::query_as(
            "SELECT e.outcome, e.ended_by, e.ended_how, c.code \
                 FROM perennial.perennial_task_run_ends e \
                 JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
                 WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
        )
        .bind(task.task_id)
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(outcome, RunEndKind::Cancelled.to_db_code(), "{label}");
        assert_eq!(ended_by, stop_cause, "{label}");
        assert_eq!(ended_how, Some(20), "{label}");
        let expected_code = match stop_cause {
            7 => "CANCELLED_BY_RUN",
            _ => "TASK_CANCELLED",
        };
        assert_eq!(code, expected_code, "{label}");
        let left: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(task.task_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(left, 0, "{label}: the stopped entry is gone");
    }
    let _closed = writer
        .batcher()
        .close(std::time::Duration::from_secs(5))
        .await;
}

/// An error class can have no message. The end of such an error holds none:
/// a read tells it from an error whose message is an empty text.
#[tokio::test]
async fn an_error_with_no_message_is_stored_with_no_message() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = OutcomeWriter::new(
        Arc::new(
            perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 2),
        ),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::held_ends::test_held_ends(),
    );
    let task = make_claimed_task(&fx, 3, 1, None).await;
    let end = AttemptEnd::Result {
        result: ReportedResult::of_envelope_text(
            r#"{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":"CUSTOM_ERR","data":null,"message":null}}"#,
        ),
        start: AttemptStart::Reported {
            started_at: task.begun_at,
        },
    };

    let settled = writer.settle(&task, end).await;

    assert_eq!(
        settled,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Failed))
    );
    let message: Option<String> = sql::query_scalar(
        "SELECT error_message FROM perennial.perennial_task_run_ends \
         WHERE task_run_id = $1 AND retention_class_id = $2",
    )
    .bind(task.task_id)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .expect("the end row");
    assert_eq!(message, None);
    let _closed = writer
        .batcher()
        .close(std::time::Duration::from_secs(5))
        .await;
}

/// The columns of a released attempt: state, attempt, worker, generation,
/// begun, claimed and lease.
type ReleasedRow = (
    i16,
    i16,
    Option<i32>,
    Option<i64>,
    Option<chrono::DateTime<Utc>>,
    Option<chrono::DateTime<Utc>>,
    Option<chrono::DateTime<Utc>>,
);

async fn drain_release_count(fx: &TaskSendFixture, task_run_id: Uuid) -> i64 {
    sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_attempt_drain_releases WHERE task_run_id = $1",
    )
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap()
}

/// Begins a waiting attempt again: a new claim generation, the same attempt number.
async fn begin_waiting_attempt(fx: &TaskSendFixture, task_run_id: Uuid) -> i64 {
    sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', \
             claims = claims + 1 \
         WHERE task_run_id = $1 AND state = 1 \
         RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .expect("the waiting attempt begins again")
}

async fn assert_drain_release_history(fx: &TaskSendFixture, task_run_id: Uuid) {
    let TaskReadOutcome::Found(read) =
        read_task_run_attempts(&fx.core, StatementLog::Off, task_run_id, None, None, None)
            .await
            .expect("the attempts read")
    else {
        panic!("the task run has a history");
    };
    assert_eq!(read.attempts.len(), 1, "{:?}", read.attempts);
    let entry = &read.attempts[0];
    assert_eq!(entry.attempt, 1);
    assert_eq!(entry.status, TaskAttemptEntryStatus::ReleasedAtDrain);
    assert_eq!(entry.worker_id, Some(fx.ids.worker_id));
    assert!(entry.began_at.is_some(), "the attempt began");
    assert!(entry.ended_at.is_some(), "the worker released it");
    assert_eq!(entry.cause, TaskRunEndCause::NoCause);
    assert!(entry.ended_by.is_none());
}

/// A body that returned at a worker drain leaves its begun attempt unfinished.
/// The writer releases the attempt to the queue: the same attempt number, no
/// retry used (the run has a retry policy that names every code), no end row,
/// and no worker on the row. The release writes one history row: the attempt
/// began, and this worker released it. A second release of the waiting row
/// writes nothing. A stop request that reached the row first is ended as a
/// cancel and writes no drain-release row. A claim that is no longer this
/// worker's is not held.
#[tokio::test]
async fn a_body_that_returned_at_a_drain_releases_its_begun_attempt_with_no_retry_used() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = OutcomeWriter::new(
        Arc::new(
            perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 2),
        ),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::held_ends::test_held_ends(),
    );
    let retry_opts = r#"{"retry_policy":{"max_retries":2,"intervals_micros":[1000000,2000000],"backoff_strategy":"fixed","jitter_percent":0,"retry_for":["TASK_TIMEOUT","UNHANDLED_EXCEPTION"]}}"#;
    let drained = |task: &ClaimedTask| AttemptEnd::ReleasedAtDrain {
        start: AttemptStart::Reported {
            started_at: task.begun_at,
        },
    };

    // 1. A begun attempt goes back to waiting; its attempt is the same one.
    let task = make_claimed_task(&fx, 3, 3, Some(retry_opts)).await;
    assert_eq!(
        writer.settle(&task, drained(&task)).await,
        Settlement::Written(WrittenEnd::ClaimReleased)
    );
    let row: ReleasedRow = sql::query_as(
        "SELECT state, attempt, worker_id, claim_generation, begun_at, claimed_at, lease_until \
         FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(task.task_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    let (state, attempt, worker, generation, begun, claimed, lease) = row;
    assert_eq!((state, attempt), (1, 1), "waiting again, attempt 1");
    assert_eq!((worker, generation), (None, None));
    assert_eq!((begun, claimed, lease), (None, None, None));
    let ends: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
    )
    .bind(task.task_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    let superseded: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts WHERE task_run_id = $1",
    )
    .bind(task.task_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!((ends, superseded), (0, 0), "a release writes no end");
    let releases: i64 = drain_release_count(&fx, task.task_id).await;
    assert_eq!(releases, 1, "one drain release");
    assert_drain_release_history(&fx, task.task_id).await;

    // 2. The same release again finds the row waiting: not held, and no second row.
    assert_eq!(
        writer.settle(&task, drained(&task)).await,
        Settlement::NotHeld
    );
    assert_eq!(drain_release_count(&fx, task.task_id).await, 1);

    // 3. A stop request reached the row first: the run ends cancelled.
    let stopped = make_claimed_task(&fx, 3, 3, None).await;
    sql::query(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 5, stop_cause = 3, \
             stop_requested_at = greatest(perennial.perennial_clock_timestamp(), begun_at) \
         WHERE task_run_id = $1",
    )
    .bind(stopped.task_id)
    .execute(&fx.pool)
    .await
    .unwrap();
    assert_eq!(
        writer.settle(&stopped, drained(&stopped)).await,
        Settlement::RecordedByCancel
    );
    let outcome: i16 = sql::query_scalar(
        "SELECT outcome FROM perennial.perennial_task_run_ends \
         WHERE task_run_id = $1 AND retention_class_id = $2",
    )
    .bind(stopped.task_id)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(outcome, RunEndKind::Cancelled.to_db_code());
    assert_eq!(drain_release_count(&fx, stopped.task_id).await, 0);

    // 4. Another generation holds the claim: not held, the row stays begun.
    let mut stale = make_claimed_task(&fx, 3, 3, None).await;
    stale.claim_generation += 1_000_000;
    assert_eq!(
        writer.settle(&stale, drained(&stale)).await,
        Settlement::NotHeld
    );
    let still: i16 = sql::query_scalar(
        "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(stale.task_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(still, 3);
    assert_eq!(drain_release_count(&fx, stale.task_id).await, 0);
    let _closed = writer
        .batcher()
        .close(std::time::Duration::from_secs(5))
        .await;
}

/// The same attempt, released at two drains and then ended, reads as two release
/// entries and then the end. Every entry has attempt number 1.
#[tokio::test]
async fn the_same_attempt_released_at_two_drains_then_ended_reads_two_releases_then_the_end() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = OutcomeWriter::new(
        Arc::new(
            perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 2),
        ),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::held_ends::test_held_ends(),
    );
    let mut task = make_claimed_task(&fx, 3, 1, None).await;
    let drained = |task: &ClaimedTask| AttemptEnd::ReleasedAtDrain {
        start: AttemptStart::Reported {
            started_at: task.begun_at,
        },
    };
    assert_eq!(
        writer.settle(&task, drained(&task)).await,
        Settlement::Written(WrittenEnd::ClaimReleased)
    );
    task.claim_generation = begin_waiting_attempt(&fx, task.task_id).await;
    assert_eq!(
        writer.settle(&task, drained(&task)).await,
        Settlement::Written(WrittenEnd::ClaimReleased)
    );
    task.claim_generation = begin_waiting_attempt(&fx, task.task_id).await;
    assert_eq!(
        writer
            .settle(
                &task,
                AttemptEnd::Result {
                    result: ReportedResult::of_envelope_text(
                        r#"{"__h_task_result__":true,"ok":{"n":1},"err":null}"#,
                    ),
                    start: AttemptStart::Reported {
                        started_at: task.begun_at,
                    },
                },
            )
            .await,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
    );
    let TaskReadOutcome::Found(read) =
        read_task_run_attempts(&fx.core, StatementLog::Off, task.task_id, None, None, None)
            .await
            .expect("the attempts read")
    else {
        panic!("the task run has a history");
    };
    assert_eq!(read.attempts.len(), 3, "{:?}", read.attempts);
    assert!(read.attempts.iter().all(|entry| entry.attempt == 1));
    assert_eq!(
        read.attempts[0].status,
        TaskAttemptEntryStatus::ReleasedAtDrain
    );
    assert_eq!(
        read.attempts[1].status,
        TaskAttemptEntryStatus::ReleasedAtDrain
    );
    assert!(matches!(
        read.attempts[2].status,
        TaskAttemptEntryStatus::Final(_)
    ));
    let _closed = writer
        .batcher()
        .close(std::time::Duration::from_secs(5))
        .await;
}

/// A run with exactly the most drain releases reads in full. One release more
/// fails the read closed and names the run.
#[tokio::test]
async fn a_run_with_more_drain_releases_than_the_bound_fails_the_attempts_read_closed() {
    use perennial_core_store::broker::history_reads::{TaskReadError, MAX_DRAIN_RELEASES_PER_RUN};

    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = OutcomeWriter::new(
        Arc::new(
            perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 2),
        ),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::held_ends::test_held_ends(),
    );
    let task = make_claimed_task(&fx, 3, 1, None).await;
    // The copies below go into the leaf of the run's own retention class and day.
    let covered = covered_task_range(&fx.core, fx.period_14d_class, Utc::now()).await;
    assert_eq!(covered.retention_class_id, fx.period_14d_class);
    assert_eq!(
        writer
            .settle(
                &task,
                AttemptEnd::ReleasedAtDrain {
                    start: AttemptStart::Reported {
                        started_at: task.begun_at,
                    },
                },
            )
            .await,
        Settlement::Written(WrittenEnd::ClaimReleased)
    );
    let copy_rows = |count: i64| {
        let pool = &fx.pool;
        let task_id = task.task_id;
        async move {
            sql::query(
                "INSERT INTO perennial.perennial_attempt_drain_releases \
                     (task_run_id, retention_class_id, attempt, claims, worker_id, \
                      claim_generation, claimed_at, began_at, released_at) \
                 SELECT d.task_run_id, d.retention_class_id, d.attempt, d.claims, d.worker_id, \
                        d.claim_generation + g, d.claimed_at, d.began_at, d.released_at \
                 FROM perennial.perennial_attempt_drain_releases d, generate_series(1, $2::bigint) g \
                 WHERE d.task_run_id = $1 \
                 ORDER BY d.claim_generation LIMIT $2",
            )
            .bind(task_id)
            .bind(count)
            .execute(pool)
            .await
            .unwrap();
        }
    };
    // The bound is held exactly: 1 written row + (bound - 1) copies.
    let to_copy = i64::try_from(MAX_DRAIN_RELEASES_PER_RUN).unwrap() - 1;
    copy_rows(to_copy).await;
    assert_eq!(
        drain_release_count(&fx, task.task_id).await,
        i64::try_from(MAX_DRAIN_RELEASES_PER_RUN).unwrap()
    );
    let TaskReadOutcome::Found(read) =
        read_task_run_attempts(&fx.core, StatementLog::Off, task.task_id, None, None, None)
            .await
            .expect("the attempts read at the bound")
    else {
        panic!("the task run has a history");
    };
    assert_eq!(read.attempts.len(), MAX_DRAIN_RELEASES_PER_RUN);

    sql::query(
        "INSERT INTO perennial.perennial_attempt_drain_releases \
             (task_run_id, retention_class_id, attempt, claims, worker_id, \
              claim_generation, claimed_at, began_at, released_at) \
         SELECT task_run_id, retention_class_id, attempt, claims, worker_id, \
                max(claim_generation) OVER () + 1, claimed_at, began_at, released_at \
         FROM perennial.perennial_attempt_drain_releases WHERE task_run_id = $1 LIMIT 1",
    )
    .bind(task.task_id)
    .execute(&fx.pool)
    .await
    .unwrap();
    let past =
        read_task_run_attempts(&fx.core, StatementLog::Off, task.task_id, None, None, None).await;
    match past {
        Err(TaskReadError::Broker(cause)) => {
            let text = cause.to_string();
            assert!(text.contains("drain releases"), "{text}");
            assert!(text.contains(&task.task_id.to_string()), "{text}");
        }
        other => panic!("the read must fail closed past the bound: {other:?}"),
    }
    let _closed = writer
        .batcher()
        .close(std::time::Duration::from_secs(5))
        .await;
}

/// `perennial_release_begun_attempt` gives one answer for each state of the row
/// it meets, and returns the permits of a released attempt.
#[tokio::test]
async fn the_release_of_a_begun_attempt_answers_each_state_of_its_row() {
    use perennial_core_store::broker::claims::{release_begun_attempt, ReleaseBegunAttemptOutcome};

    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let release = |task_id: Uuid, generation: i64| {
        let pool = &fx.core;
        let worker = fx.ids.worker_id;
        async move {
            release_begun_attempt(
                pool,
                StatementLog::Off,
                task_id,
                worker,
                generation,
                NoticeDrain::LeaveInOutbox,
            )
            .await
            .expect("the release statement answers")
        }
    };

    let begun = make_claimed_task(&fx, 3, 1, None).await;
    assert_eq!(
        release(begun.task_id, begun.claim_generation + 1).await,
        ReleaseBegunAttemptOutcome::LostClaim,
        "another generation holds the claim"
    );
    assert_eq!(
        release(begun.task_id, begun.claim_generation).await,
        ReleaseBegunAttemptOutcome::Released
    );
    assert_eq!(drain_release_count(&fx, begun.task_id).await, 1);
    assert_eq!(
        release(begun.task_id, begun.claim_generation).await,
        ReleaseBegunAttemptOutcome::LostClaim,
        "a waiting row holds no claim of this generation"
    );

    let claimed_only = make_claimed_task(&fx, 2, 1, None).await;
    assert_eq!(
        release(claimed_only.task_id, claimed_only.claim_generation).await,
        ReleaseBegunAttemptOutcome::SourceStateConflict,
        "a claimed attempt is released by the claim release"
    );
    assert_eq!(drain_release_count(&fx, claimed_only.task_id).await, 0);

    let stop_requested = make_claimed_task(&fx, 3, 1, None).await;
    sql::query(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 5, stop_cause = 3, \
             stop_requested_at = greatest(perennial.perennial_clock_timestamp(), begun_at) \
         WHERE task_run_id = $1",
    )
    .bind(stop_requested.task_id)
    .execute(&fx.pool)
    .await
    .unwrap();
    assert_eq!(
        release(stop_requested.task_id, stop_requested.claim_generation).await,
        ReleaseBegunAttemptOutcome::StopRequested
    );
    let state: i16 = sql::query_scalar(
        "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(stop_requested.task_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(state, 5, "a stop request stays: its end is owed");
    assert_eq!(drain_release_count(&fx, stop_requested.task_id).await, 0);

    assert_eq!(
        release(Uuid::new_v4(), 1).await,
        ReleaseBegunAttemptOutcome::TaskAbsent
    );
}

#[tokio::test]
async fn an_oversized_result_warns_once_and_writes_completed() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let unique_name = format!("oversized_result_task_{}", Uuid::new_v4().simple());
    let writer_pool = Arc::new(
        perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 2),
    );
    let writer = OutcomeWriter::new(
        writer_pool,
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy {
            warn_bytes: Some(64),
            reject_bytes: None,
        },
        perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::held_ends::test_held_ends(),
    );
    let envelope = format!(
        r#"{{"__h_task_result__":true,"ok":{{"big":"{}"}},"err":null}}"#,
        "x".repeat(256)
    );
    let capture = perennial_core_store::test_support::LogCapture::new();
    let _default = capture.set_default();

    let mut first = make_claimed_task(&fx, 3, 1, None).await;
    first.task_name = unique_name.clone();
    let mut second = make_claimed_task(&fx, 3, 1, None).await;
    second.task_name = unique_name.clone();

    for task in [&first, &second] {
        let settled = writer
            .settle(
                task,
                AttemptEnd::Result {
                    result: ReportedResult::of_envelope_text(&envelope),
                    start: AttemptStart::Reported {
                        started_at: task.begun_at,
                    },
                },
            )
            .await;
        assert_eq!(
            settled,
            Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
        );
        let outcome: i16 = sql::query_scalar(
            "SELECT outcome FROM perennial.perennial_task_run_ends \
             WHERE task_run_id = $1 AND retention_class_id = $2",
        )
        .bind(task.task_id)
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .expect("end row");
        assert_eq!(outcome, RunEndKind::Completed.to_db_code());
    }

    let warnings = capture.lines_starting(tracing::Level::WARN, "payload size guardrail");
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(warnings[0].field("task_name"), Some(unique_name.as_str()));
    assert_eq!(warnings[0].field("kind"), Some("result"));

    let _closed = writer
        .batcher()
        .close(std::time::Duration::from_secs(5))
        .await;
}

#[tokio::test]
async fn a_plain_success_settle_stays_within_the_end_batch_round_trip_ceiling() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer_pool = Arc::new(
        perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 1),
    );
    let writer = OutcomeWriter::new(
        Arc::clone(&writer_pool),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::held_ends::test_held_ends(),
    );
    let ok_end = |started_at| AttemptEnd::Result {
        result: ReportedResult::of_envelope_text(r#"{"__h_task_result__":true,"ok":1,"err":null}"#),
        start: AttemptStart::Reported { started_at },
    };

    // Warm the pool connection and retention-class cache.
    let warm = make_claimed_task(&fx, 3, 1, None).await;
    assert_eq!(
        writer.settle(&warm, ok_end(warm.begun_at)).await,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
    );

    let measured = make_claimed_task(&fx, 3, 1, None).await;
    let before = writer_pool.statements_sent();
    let settled = writer.settle(&measured, ok_end(measured.begun_at)).await;
    let sent = writer_pool.statements_sent() - before;

    assert_eq!(
        settled,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
    );
    // Matches `broker::round_trip_ceilings::END_BATCH_ONE_ITEM` (private module).
    const END_BATCH_ONE_ITEM_CEILING: u64 = 5;
    assert!(
        (1..=END_BATCH_ONE_ITEM_CEILING).contains(&sent),
        "plain success settle sent {sent} statements; ceiling is {END_BATCH_ONE_ITEM_CEILING}"
    );

    let _closed = writer
        .batcher()
        .close(std::time::Duration::from_secs(5))
        .await;
}

/// The key of the task run of `task`, as the read of its input gives it to the worker.
async fn key_of_the_input_read(fx: &TaskSendFixture, task: &ClaimedTask) -> RunKey {
    let read = read_task_run_inputs(
        &fx.core,
        StatementLog::Off,
        &[TaskRunInputKey {
            task_run_id: task.task_id,
            retention_class_id: task.retention_class_id,
            attempt: 1,
            workflow_run_id: None,
        }],
    )
    .await
    .expect("read the input");
    read.found[&task.task_id].key
}

/// The end of a task by the worker takes the key from the read of the input: it reads no
/// row of the task run again, and it ends the key of a run that has one. Another session
/// holds the table of the task runs locked, so an end that reads it does not finish.
#[tokio::test]
async fn the_end_takes_the_key_from_the_input_read_and_reads_no_task_run() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = OutcomeWriter::new(
        Arc::new(
            perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 1),
        ),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::held_ends::test_held_ends(),
    );
    let plain = make_claimed_task(&fx, 3, 1, None).await;
    let keyed = make_claimed_task(&fx, 3, 1, None).await;
    let locker = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let digest = keyed.task_id;
    locker
        .batch_execute(&format!(
            "UPDATE perennial.perennial_task_runs SET key_digest = '{digest}', key_text = 'order'::bytea \
             WHERE id = '{digest}'; \
             INSERT INTO perennial.perennial_idempotency_keys \
                 (key_digest, subject_id, request_digest, keep, subject_kind, state) \
             VALUES ('{digest}', '{digest}', '{digest}', interval '1 day', 1, 1)"
        ))
        .await
        .expect("give one run a key");
    assert_eq!(key_of_the_input_read(&fx, &plain).await, RunKey::NoKey);
    assert_eq!(
        key_of_the_input_read(&fx, &keyed).await,
        RunKey::Digest(digest)
    );

    locker
        .batch_execute("BEGIN; LOCK TABLE perennial.perennial_task_runs IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("lock the task runs");
    for (task, key) in [(plain, RunKey::NoKey), (keyed, RunKey::Digest(digest))] {
        let task = ClaimedTask { key, ..task };
        let end = AttemptEnd::Result {
            result: ReportedResult::of_envelope_text(
                r#"{"__h_task_result__":true,"ok":1,"err":null}"#,
            ),
            start: AttemptStart::Reported {
                started_at: task.begun_at,
            },
        };
        let settled = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            writer.settle(&task, end),
        )
        .await
        .unwrap_or_else(|_| panic!("the end with {key:?} waits for the task runs"));
        assert_eq!(
            settled,
            Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
        );
    }
    locker
        .batch_execute("ROLLBACK")
        .await
        .expect("free the task runs");
    let key_state: i16 = locker
        .query_one(
            "SELECT state FROM perennial.perennial_idempotency_keys WHERE key_digest = $1",
            &[&digest],
        )
        .await
        .expect("the key of the run")
        .get(0);
    assert_eq!(key_state, 2, "the end of the run ended its key");

    let _closed = writer
        .batcher()
        .close(std::time::Duration::from_secs(5))
        .await;
}

async fn seed_plain_begun_tasks(
    h: &perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness,
    count: usize,
) -> Vec<ClaimedTask> {
    let now = Utc::now();
    let mut tasks = Vec::with_capacity(count);
    for _ in 0..count {
        let item = TaskSendItem::new("t.echo", h.task_class_id, b"{}".to_vec());
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
        let task_id = match send_task(
            &h.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .expect("send plain")
        .item
        {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };
        let gen: i64 =
            h.db.client()
                .query_one(
                    "UPDATE perennial.perennial_attempt_queue \
                 SET state = 3, worker_id = $2, \
                     claim_generation = nextval('perennial.perennial_claim_generation'), \
                     claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
                     lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
                 WHERE task_run_id = $1 RETURNING claim_generation",
                    &[&task_id, &h.ids.worker_id],
                )
                .await
                .expect("mark begun")
                .get(0);
        tasks.push(ClaimedTask {
            lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
            task_id,
            tree_root: perennial_core_model::core::value_codec::CodecRoot::task_run(task_id),
            key: perennial_core_store::broker::terminalization::RunKey::NotRead,
            operation_chain_root: task_id,
            task_name: "t.echo".to_owned(),
            queue_name: "default".to_owned(),
            claimed_at: now,
            claim_generation: gen,
            begun_at: now,
            retention_class_id: h.task_class_id,
            origin: 1,
            execution: ExecutionMode::SharedAsync,
            workflow: RunWorkflow::NotInWorkflow,
            retry: RetryFacts {
                retry_count: 0,
                max_retries: 0,
            },
            options: read_stored_options(None),
            trace: RunTrace::NoCarrier,
            trace_id: StoredTraceId::NoTraceId,
        });
    }
    tasks
}

fn step_claimed_tasks(
    wf_run_id: Uuid,
    running_attempts: &[perennial_core_durable::durable_test_support::graph_harness::RunningTestAttempt],
) -> Vec<ClaimedTask> {
    let now = Utc::now();
    running_attempts
        .iter()
        .map(|running| {
            let c = &running.claimed;
            ClaimedTask {
                lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
                task_id: c.task_run_id,
                tree_root: perennial_core_model::core::value_codec::CodecRoot::workflow_run(
                    wf_run_id,
                ),
                key: perennial_core_store::broker::terminalization::RunKey::NotRead,
                operation_chain_root: c.task_run_id,
                task_name: "t.slow".to_owned(),
                queue_name: "default".to_owned(),
                claimed_at: now,
                claim_generation: c.claim_generation,
                begun_at: now,
                retention_class_id: c.retention_class_id,
                origin: 2,
                execution: ExecutionMode::SharedAsync,
                workflow: RunWorkflow::InWorkflow {
                    workflow_id: uuid::Uuid::from_u128(0x57),
                    step_seq: perennial_core_model::events::StepNumber::SMALLEST,
                    root_workflow_id: uuid::Uuid::from_u128(0x58),
                },
                retry: RetryFacts {
                    retry_count: 0,
                    max_retries: 0,
                },
                options: read_stored_options(None),
                trace: RunTrace::NoCarrier,
                trace_id: StoredTraceId::NoTraceId,
            }
        })
        .collect()
}

#[tokio::test]
async fn concurrent_flushers_settle_plain_and_step_task_successes_without_deadlock() {
    use perennial_core_durable::durable_test_support::graph_harness::{
        GraphTestHarness, TaskHandlerOutcome,
    };
    use perennial_core_store::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
    };

    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);
    h.register_builder("wf.main", 1, |_| {
        let nodes = (1..=4)
            .map(|idx| {
                GraphNodeSpec::task(
                    idx,
                    format!("step_{idx}"),
                    GraphTaskNodeSpec::new("t.slow"),
                    vec![],
                )
            })
            .collect();
        let edges = (1..=4).map(GraphEdge::succeeded).collect();
        Ok(GraphBlueprint {
            nodes,
            end: GraphEndRule::all_of(Some(1), edges),
        })
    });
    let wf_run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let report = h.drive_until_quiescent(None, 30).await;
    assert_eq!(report.running_attempts.len(), 4);

    let plain_count = 2 * crate::worker::finalize_batch::END_BATCH_MAX_ROWS;
    let mut all_tasks = seed_plain_begun_tasks(&h, plain_count).await;
    all_tasks.extend(step_claimed_tasks(wf_run_id, &report.running_attempts));

    let writer_pool = Arc::new(
        perennial_core_store::broker::pools::session_core_pool_for_test_url(h.db.url(), 6),
    );
    let cap = std::num::NonZeroUsize::new(256).expect("256");
    let held_ends = crate::worker::held_ends::test_held_ends_bounded(
        cap,
        crate::worker::held_ends::HELD_ENDS_BYTE_BOUND,
        crate::worker::liveness::LivenessState::new(tokio_util::sync::CancellationToken::new())
            .gate(),
    );
    let writer = Arc::new(OutcomeWriter::new(
        writer_pool,
        StatementLog::Off,
        h.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(h.db.url()),
        held_ends,
    ));

    let mut set = tokio::task::JoinSet::new();
    for task in all_tasks.clone() {
        let w = Arc::clone(&writer);
        set.spawn(async move {
            let end = AttemptEnd::Result {
                result: ReportedResult::of_envelope_text(
                    r#"{"__h_task_result__":true,"ok":42,"err":null}"#,
                ),
                start: AttemptStart::Reported {
                    started_at: task.begun_at,
                },
            };
            (task.task_id, w.settle(&task, end).await)
        });
    }

    let mut count = 0usize;
    while let Some(joined) =
        tokio::time::timeout(std::time::Duration::from_secs(30), set.join_next())
            .await
            .expect("every settle ends without deadlock")
    {
        let (id, settlement) = joined.expect("no panic");
        assert_eq!(
            settlement,
            Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed)),
            "task {id}"
        );
        count += 1;
    }
    assert_eq!(count, all_tasks.len());

    let remaining_live: i64 = h
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_attempt_queue WHERE task_run_id = ANY($1)",
            &[&all_tasks.iter().map(|t| t.task_id).collect::<Vec<_>>()],
        )
        .await
        .expect("count live")
        .get(0);
    assert_eq!(remaining_live, 0);

    let step_ends: i64 =
        h.db.client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_task_run_ends \
             WHERE task_run_id = ANY($1) AND outcome = $2",
                &[
                    &report
                        .running_attempts
                        .iter()
                        .map(|r| r.claimed.task_run_id)
                        .collect::<Vec<_>>(),
                    &RunEndKind::Completed.to_db_code(),
                ],
            )
            .await
            .expect("count step ends")
            .get(0);
    assert_eq!(step_ends, 4);

    let _closed = writer
        .batcher()
        .close(std::time::Duration::from_secs(5))
        .await;
    h.teardown().await;
}
