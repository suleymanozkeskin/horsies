//! The writes of [`OutcomeWriter::settle`] for a child that stopped before
//! RUNNING, and for a reported result that is not a result envelope, on a
//! migrated database.
//!
//! An `OWNERSHIP_UNCONFIRMED` stop releases the unstarted attempt of its
//! dispatch generation at once, from CLAIMED or, after a start that
//! committed with its reply lost, from RUNNING with no finalizing marker; a
//! later claim of the row and a row whose body ran are not touched.

use std::sync::Arc;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use uuid::Uuid;

use super::*;
use crate::broker::PostgresBroker;
use crate::core::config::payload::PayloadPolicy;
use crate::core::task::error::{OperationalCode, TaskErrorCode};
use crate::core::task::result::{read_task_result_text, TaskResultText};
use crate::events::AttemptStart;
use crate::test_support::migrated_pool;
use crate::test_support::sql::{self, TestPool};
use crate::test_support::{CapturedEvent, LogCapture};
use crate::worker::executor::protocol::{ResultEnvelopeText, StopReason};
use crate::worker::retry::read_stored_options;

const WORKER: &str = "outcome-stop-worker";

/// A CLAIMED plain row of `WORKER` whose claim lease runs one more minute.
/// Every baseline column is named. Returns the claim generation.
async fn seed_claimed(pool: &TestPool, task_id: Uuid) -> DateTime<Utc> {
    sql::query_scalar(
        "INSERT INTO horsies_tasks (
            id, task_name, queue_name, priority, input, task_options, execution,
            retention_class_key, sent_at, created_at,
            command_fingerprint_version, command_fingerprint, idempotency_key_digest,
            status, enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at,
            started_at, finalizing_at, finalizing_by_worker_id,
            worker_pid, worker_hostname, worker_process_name,
            retry_count, max_retries, next_retry_at, good_until, task_origin,
            updated_at, retain_rerun_input, rerun_of_task_id, rerun_root_task_id
        ) VALUES (
            $1, 'outcome_stop_task', 'default', 100, '{}', NULL, 'SHARED_THREAD',
            'forever', NOW(), NOW(),
            1, decode(repeat('00', 32), 'hex'), NULL,
            'CLAIMED', NOW(), NOW(), $2, NOW() + interval '1 minute',
            NULL, NULL, NULL,
            NULL, NULL, NULL,
            0, 0, NULL, NULL, 'PLAIN',
            NOW(), FALSE, NULL, NULL
        )
        RETURNING claimed_at",
    )
    .bind(task_id)
    .bind(WORKER)
    .fetch_one(pool)
    .await
    .expect("seed a claimed row")
}

/// The claimed task of the dispatch at `generation`.
fn dispatched(task_id: Uuid, generation: DateTime<Utc>) -> ClaimedTask {
    ClaimedTask {
        task_id,
        task_name: "outcome_stop_task".to_owned(),
        queue_name: "default".to_owned(),
        claimed_at: generation,
        execution: ExecutionClass::SharedThread,
        task_origin: TaskOrigin::Plain,
        retry: RetryFacts {
            retry_count: 0,
            max_retries: 0,
        },
        options: read_stored_options(None),
        trace: crate::events::TaskTrace::NoCarrier,
        trace_id: crate::telemetry::trace_carrier::StoredTraceId::NoTraceId,
    }
}

/// The writer of `WORKER`, with the orphan self-heal off: a stop for a node
/// that is not linked then writes nothing (`settle_tests` covers the
/// self-heal).
fn writer(pool: &TestPool) -> OutcomeWriter {
    writer_with_payload(pool, PayloadPolicy::default())
}

/// The writer of [`writer`] with the payload policy `payload`.
fn writer_with_payload(pool: &TestPool, payload: PayloadPolicy) -> OutcomeWriter {
    let broker = Arc::new(PostgresBroker::from_test_url(
        pool.url(),
        crate::ClientFamily::Rust,
    ));
    let successes = super::outcome::test_successes(&broker, WORKER);
    OutcomeWriter::new(
        broker,
        crate::test_support::child_specs::no_child_specs(),
        WORKER.to_owned(),
        payload,
        successes,
        crate::worker::executor::slots::outcome::test_holding(),
        crate::worker::executor::slots::outcome::test_claim_holder(),
    )
}

fn stopped(reason: StopReason) -> AttemptEnd {
    AttemptEnd::StoppedBeforeRunning(reason)
}

/// The end of a run that reported `envelope`. The writer does not read its
/// start.
fn reported_result(envelope: ResultEnvelopeText) -> AttemptEnd {
    AttemptEnd::Result {
        envelope,
        start: AttemptStart::Reported {
            started_at: DateTime::<Utc>::UNIX_EPOCH,
        },
    }
}

async fn snapshot(pool: &TestPool, task_id: Uuid) -> serde_json::Value {
    sql::query_scalar("SELECT to_jsonb(t) FROM horsies_tasks t WHERE id = $1")
        .bind(task_id)
        .fetch_one(pool)
        .await
        .expect("read the row")
}

async fn attempts(pool: &TestPool, task_id: Uuid) -> i64 {
    sql::query_scalar("SELECT count(*) FROM horsies_task_attempts WHERE task_id = $1")
        .bind(task_id)
        .fetch_one(pool)
        .await
        .expect("count the attempts")
}

async fn remove(pool: &TestPool, task_id: Uuid) {
    sql::query("DELETE FROM horsies_tasks WHERE id = $1")
        .bind(task_id)
        .execute(pool)
        .await
        .expect("remove the row");
}

/// The RUNNING write of the attempt of `task_id` at `generation`, as a
/// child of `WORKER` sends it; panics unless it starts the attempt.
async fn start(pool: &TestPool, task_id: Uuid, generation: DateTime<Utc>) {
    let outcome: String = sql::query_scalar(
        "SELECT outcome FROM horsies_start_attempt($1, $2, $3, 4242, 'outcome-host', 'outcome-proc')",
    )
    .bind(task_id)
    .bind(WORKER)
    .bind(generation)
    .fetch_one(pool)
    .await
    .expect("start the attempt");
    assert_eq!(outcome, "STARTED");
}

/// The count of `horsies.finalize.unstarted_released` in `watched`, by
/// answer.
fn unstarted_released(
    watched: &crate::test_support::telemetry::WatchedTelemetry,
) -> Vec<(Vec<String>, crate::telemetry::registry::SampleValue)> {
    watched.series(crate::telemetry::catalog::MetricId::FinalizeUnstartedReleased)
}

/// An unconfirmed start returns the row of its dispatch generation to the
/// queue at once, with its class and every claim and run field cleared, and
/// writes no attempt; the release counts under `from=claimed`.
#[tokio::test]
async fn an_unconfirmed_start_releases_the_claim_at_once() {
    let pool = migrated_pool().await;
    let task_id = Uuid::new_v4();
    let generation = seed_claimed(&pool, task_id).await;
    let watched = crate::test_support::telemetry::WatchedTelemetry::new();

    let settled = writer(&pool)
        .with_telemetry(watched.telemetry.clone())
        .settle(
            &dispatched(task_id, generation),
            stopped(StopReason::OwnershipUnconfirmed),
        )
        .await;

    assert_eq!(settled, Settlement::Written(WrittenEnd::ClaimReleased));
    assert_eq!(
        unstarted_released(&watched),
        vec![(
            vec!["claimed".to_owned()],
            crate::telemetry::registry::SampleValue::Counter(1)
        )]
    );
    let row = snapshot(&pool, task_id).await;
    assert_eq!(row["status"], "PENDING");
    assert_eq!(row["execution"], "SHARED_THREAD");
    for cleared in [
        "claimed_at",
        "claimed_by_worker_id",
        "claim_expires_at",
        "started_at",
        "worker_pid",
        "worker_hostname",
        "worker_process_name",
        "finalizing_at",
        "finalizing_by_worker_id",
    ] {
        assert!(row[cleared].is_null(), "{cleared} is not cleared: {row}");
    }
    assert_eq!(attempts(&pool, task_id).await, 0);
    remove(&pool, task_id).await;
}

/// A lost start reply is not a crash: the start committed (the row is
/// RUNNING at this claim) and the child ran no task code, so the unstarted
/// attempt goes back to the queue with no attempt row and the retry count
/// unchanged; the release counts under `from=running`.
#[tokio::test]
async fn a_lost_start_reply_releases_the_started_row_not_a_crash() {
    let pool = migrated_pool().await;
    let task_id = Uuid::new_v4();
    let generation = seed_claimed(&pool, task_id).await;
    start(&pool, task_id, generation).await;
    assert_eq!(snapshot(&pool, task_id).await["status"], "RUNNING");
    let watched = crate::test_support::telemetry::WatchedTelemetry::new();

    let settled = writer(&pool)
        .with_telemetry(watched.telemetry.clone())
        .settle(
            &dispatched(task_id, generation),
            stopped(StopReason::OwnershipUnconfirmed),
        )
        .await;

    assert_eq!(settled, Settlement::Written(WrittenEnd::ClaimReleased));
    assert_eq!(
        unstarted_released(&watched),
        vec![(
            vec!["running".to_owned()],
            crate::telemetry::registry::SampleValue::Counter(1)
        )]
    );
    let row = snapshot(&pool, task_id).await;
    assert_eq!(row["status"], "PENDING");
    assert_eq!(row["execution"], "SHARED_THREAD");
    assert_eq!(row["retry_count"], 0);
    for cleared in [
        "claimed_at",
        "claimed_by_worker_id",
        "started_at",
        "worker_pid",
        "worker_hostname",
        "worker_process_name",
    ] {
        assert!(row[cleared].is_null(), "{cleared} is not cleared: {row}");
    }
    assert_eq!(attempts(&pool, task_id).await, 0);
    remove(&pool, task_id).await;
}

/// A start whose answer does not decode ends charged, not looping. The
/// start statement commits (the row is RUNNING) and fails with an error
/// that no resend clears, so the child reports `START_REFUSED`; the worker
/// charges the attempt `START_REFUSED` under the retry policy (none here,
/// so the task ends `FAILED`). The row does not go back to PENDING with no
/// attempt charged, so no later claim meets the same answer again.
#[tokio::test]
async fn a_start_whose_answer_does_not_decode_ends_charged_not_released() {
    use crate::broker::claims::{start_attempt, StartAttempt};
    use crate::core::lifecycle::OwnedClaim;
    use crate::test_support::start_stand_ins;
    let pool = migrated_pool().await;
    let task_id = Uuid::new_v4();
    let generation = seed_claimed(&pool, task_id).await;
    start_stand_ins::replace_the_start(&pool, start_stand_ins::UNDECODABLE_START).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let (open, _write) = broker
        .core_pools_for_write()
        .expect("open the core pools of the test broker");
    let command = StartAttempt::of_process(
        task_id,
        OwnedClaim {
            worker_id: WORKER.to_owned(),
            claimed_at: generation,
        },
        4242,
        "outcome-host".to_owned(),
    );
    let started = start_attempt(
        open.main(),
        broker.statement_log(),
        &command,
        crate::db::WorkDeadline::start_attempt(),
    )
    .await;
    let error = match started {
        Err(error) => error,
        Ok(outcome) => panic!("the start answer decodes: {outcome:?}"),
    };
    assert!(!error.is_retryable(), "{error}");
    assert_eq!(snapshot(&pool, task_id).await["status"], "RUNNING");
    let watched = crate::test_support::telemetry::WatchedTelemetry::new();

    let settled = writer(&pool)
        .with_telemetry(watched.telemetry.clone())
        .settle(
            &dispatched(task_id, generation),
            stopped(StopReason::StartRefused),
        )
        .await;

    assert_eq!(
        settled,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Failed))
    );
    let ended: (String, Option<String>) =
        sql::query_as("SELECT status, error_code FROM horsies_task_history WHERE task_id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .expect("read the history row");
    assert_eq!(
        ended,
        ("FAILED".to_owned(), Some("START_REFUSED".to_owned()))
    );
    let live: i64 = sql::query_scalar("SELECT count(*) FROM horsies_tasks WHERE id = $1")
        .bind(task_id)
        .fetch_one(&pool)
        .await
        .expect("count the live row");
    assert_eq!(live, 0, "the row is not back in the queue");
    assert!(unstarted_released(&watched).is_empty());
}

/// The count of `horsies.finalize.retries` in `watched`, by stage.
fn finalize_retries(
    watched: &crate::test_support::telemetry::WatchedTelemetry,
) -> Vec<(Vec<String>, crate::telemetry::registry::SampleValue)> {
    watched.series(crate::telemetry::catalog::MetricId::FinalizeRetries)
}

/// A release of an unstarted attempt that the database refuses for good (a
/// trigger raises `raise_exception`, SQLSTATE `P0001`) is not sent again:
/// the settlement is `WriteFailed`, the row is unchanged, and nothing
/// counts as released or as a retry.
#[tokio::test]
async fn an_unstarted_release_refused_for_good_is_write_failed() {
    let pool = migrated_pool().await;
    let task_id = Uuid::new_v4();
    let generation = seed_claimed(&pool, task_id).await;
    let suffix = Uuid::new_v4().simple().to_string();
    let function = format!("outcome_refuse_release_{suffix}");
    for statement in [
        format!(
            "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $body$
             BEGIN
                 RAISE EXCEPTION 'a release refused for good in the test';
             END
             $body$"
        ),
        format!(
            "CREATE TRIGGER {function} BEFORE UPDATE ON horsies_tasks
             FOR EACH ROW WHEN (OLD.id = '{task_id}'::uuid)
             EXECUTE FUNCTION {function}()"
        ),
    ] {
        let _created = sql::raw_sql(&statement)
            .execute(&pool)
            .await
            .expect("create the refusal of the release");
    }
    let before = snapshot(&pool, task_id).await;
    let watched = crate::test_support::telemetry::WatchedTelemetry::new();

    let settled = writer(&pool)
        .with_telemetry(watched.telemetry.clone())
        .settle(
            &dispatched(task_id, generation),
            stopped(StopReason::OwnershipUnconfirmed),
        )
        .await;

    assert_eq!(settled, Settlement::WriteFailed);
    assert_eq!(snapshot(&pool, task_id).await, before);
    assert!(unstarted_released(&watched).is_empty());
    assert!(finalize_retries(&watched).is_empty());
    let _dropped = sql::raw_sql(&format!(
        "DROP TRIGGER {function} ON horsies_tasks; DROP FUNCTION {function}()"
    ))
    .execute(&pool)
    .await
    .expect("drop the refusal of the release");
    remove(&pool, task_id).await;
}

/// A release whose first send committed and lost its reply
/// (`CommitUnknown`) is sent again, counted in `horsies.finalize.retries`
/// under `unstarted_release`; the second send answers `NOT_HELD`, because
/// the first one released the row. The settlement is `NotHeld`, the row is
/// PENDING, and the release does not count in
/// `horsies.finalize.unstarted_released`: the writer cannot tell that the
/// first send applied.
#[tokio::test]
async fn an_unstarted_release_sent_again_after_a_lost_reply_is_not_held() {
    use crate::broker::claims::{release_unstarted_attempt, UnstartedRelease, UnstartedReleased};
    use crate::core::lifecycle::OwnedClaim;
    use crate::worker::end_write_span::EndSend;
    use crate::worker::execution::{FinalizeError, FinalizeStage, WriteFailure};
    let pool = migrated_pool().await;
    let task_id = Uuid::new_v4();
    let generation = seed_claimed(&pool, task_id).await;
    let watched = crate::test_support::telemetry::WatchedTelemetry::new();
    let writer = writer(&pool).with_telemetry(watched.telemetry.clone());
    let task = dispatched(task_id, generation);
    let super::outcome::ReadEnd::StartNotConfirmed { hold } =
        writer.read_end(&task, stopped(StopReason::OwnershipUnconfirmed))
    else {
        panic!("an unconfirmed start reads as the release of its unstarted attempt");
    };
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let claim = OwnedClaim {
        worker_id: WORKER.to_owned(),
        claimed_at: generation,
    };
    let release = || async {
        let (open, _write) = broker
            .core_pools_for_write()
            .expect("open the core pools of the test broker");
        release_unstarted_attempt(
            open.main(),
            broker.statement_log(),
            task_id,
            &claim,
            crate::worker::retry::RECLAIM_FLOOR,
            crate::test_support::test_deadline(),
        )
        .await
    };
    let send = |send: EndSend| {
        let release = &release;
        Box::pin(async move {
            let released = release().await.expect("send the release");
            match send.number {
                0 => {
                    assert_eq!(
                        released,
                        UnstartedRelease::Released(UnstartedReleased::FromClaimed)
                    );
                    Err(FinalizeError {
                        stage: FinalizeStage::Phase1Persist,
                        task_id,
                        message: "the reply of the release was lost in the test".to_owned(),
                        failure: WriteFailure::CommitUnknown,
                        leaf_refusal: crate::core::history::errors::HistoryLeafRefusal::OtherCause,
                    })
                }
                _ => Ok(released),
            }
        })
    };

    let settled = writer
        .release_unstarted_with(&task, hold, crate::worker::retry::RECLAIM_FLOOR, send)
        .await;

    assert_eq!(settled, Settlement::NotHeld);
    assert_eq!(snapshot(&pool, task_id).await["status"], "PENDING");
    assert!(unstarted_released(&watched).is_empty());
    assert_eq!(
        finalize_retries(&watched),
        vec![(
            vec!["unstarted_release".to_owned()],
            crate::telemetry::registry::SampleValue::Counter(1)
        )]
    );
    assert_eq!(attempts(&pool, task_id).await, 0);
    remove(&pool, task_id).await;
}

/// A RUNNING row of this claim with the finalizing marker ran its body: an
/// unconfirmed start for it is not held, and the row is not touched.
#[tokio::test]
async fn an_unconfirmed_start_does_not_release_a_row_whose_body_ran() {
    let pool = migrated_pool().await;
    let task_id = Uuid::new_v4();
    let generation = seed_claimed(&pool, task_id).await;
    start(&pool, task_id, generation).await;
    let marked: String =
        sql::query_scalar("SELECT outcome FROM horsies_mark_finalizing($1, $2, $3)")
            .bind(task_id)
            .bind(WORKER)
            .bind(generation)
            .fetch_one(&pool)
            .await
            .expect("mark the row finalizing");
    assert_eq!(marked, "MARKED");
    let before = snapshot(&pool, task_id).await;

    let settled = writer(&pool)
        .settle(
            &dispatched(task_id, generation),
            stopped(StopReason::OwnershipUnconfirmed),
        )
        .await;

    assert_eq!(settled, Settlement::NotHeld);
    assert_eq!(snapshot(&pool, task_id).await, before);
    remove(&pool, task_id).await;
}

/// The release is fenced on the dispatch generation: a row that the same
/// worker claimed again is not touched.
#[tokio::test]
async fn an_unconfirmed_start_does_not_touch_a_later_claim() {
    let pool = migrated_pool().await;
    let task_id = Uuid::new_v4();
    let later = seed_claimed(&pool, task_id).await;
    let before = snapshot(&pool, task_id).await;

    let settled = writer(&pool)
        .settle(
            &dispatched(task_id, later - ChronoDuration::seconds(1)),
            stopped(StopReason::OwnershipUnconfirmed),
        )
        .await;

    assert_eq!(settled, Settlement::NotHeld);
    assert_eq!(snapshot(&pool, task_id).await, before);
    remove(&pool, task_id).await;
}

/// Every other stop of a plain task owes nothing: the child's start wrote
/// what its case needs, and the parent leaves the row alone. With the
/// orphan self-heal off, `NODE_NOT_LINKED` writes nothing either, and an
/// orphan that the child's stop function cancelled owes nothing.
#[tokio::test]
async fn other_stops_of_a_plain_task_write_nothing() {
    let pool = migrated_pool().await;
    for reason in [
        StopReason::ClaimLost,
        StopReason::WorkflowStopped,
        StopReason::TaskExpired,
        StopReason::NodeNotLinked,
        StopReason::OrphanCancelled,
    ] {
        let task_id = Uuid::new_v4();
        let generation = seed_claimed(&pool, task_id).await;
        let before = snapshot(&pool, task_id).await;

        let settled = writer(&pool)
            .settle(&dispatched(task_id, generation), stopped(reason))
            .await;

        assert_eq!(settled, Settlement::NothingOwed, "{reason:?}");
        assert_eq!(snapshot(&pool, task_id).await, before, "{reason:?}");
        remove(&pool, task_id).await;
    }
}

/// A RUNNING plain row of `WORKER`, as the child's start leaves it. Every
/// baseline column is named. Returns the claim generation.
async fn seed_running(pool: &TestPool, task_id: Uuid) -> DateTime<Utc> {
    sql::query_scalar(
        "INSERT INTO horsies_tasks (
            id, task_name, queue_name, priority, input, task_options, execution,
            retention_class_key, sent_at, created_at,
            command_fingerprint_version, command_fingerprint, idempotency_key_digest,
            status, enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at,
            started_at, finalizing_at, finalizing_by_worker_id,
            worker_pid, worker_hostname, worker_process_name,
            retry_count, max_retries, next_retry_at, good_until, task_origin,
            updated_at, retain_rerun_input, rerun_of_task_id, rerun_root_task_id
        ) VALUES (
            $1, 'outcome_stop_task', 'default', 100, '{}', NULL, 'SHARED_THREAD',
            'forever', NOW(), NOW(),
            1, decode(repeat('00', 32), 'hex'), NULL,
            'RUNNING', NOW(), NOW(), $2, NULL,
            NOW(), NULL, NULL,
            4242, 'outcome-host', 'outcome-process',
            0, 0, NULL, NULL, 'PLAIN',
            NOW(), FALSE, NULL, NULL
        )
        RETURNING claimed_at",
    )
    .bind(task_id)
    .bind(WORKER)
    .fetch_one(pool)
    .await
    .expect("seed a running row")
}

/// The terminal facts of a history row: status, error code, retry count and
/// the stored result as text.
type HistoryResult = (String, Option<String>, i32, Option<String>);

async fn history_result(pool: &TestPool, task_id: Uuid) -> Option<HistoryResult> {
    sql::query_as(
        "SELECT status::text, error_code, retry_count, convert_from(result_payload, 'UTF8')
         FROM horsies_task_history WHERE task_id = $1",
    )
    .bind(task_id)
    .fetch_optional(pool)
    .await
    .expect("read the history row")
}

async fn phase_two_record_waits(pool: &TestPool, task_id: Uuid) -> bool {
    sql::query_scalar("SELECT EXISTS (SELECT 1 FROM horsies_run_phase2_pending WHERE task_id = $1)")
        .bind(task_id)
        .fetch_one(pool)
        .await
        .expect("read the phase-2 record")
}

async fn remove_history(pool: &TestPool, task_id: Uuid) {
    sql::query("DELETE FROM horsies_task_history WHERE task_id = $1")
        .bind(task_id)
        .execute(pool)
        .await
        .expect("remove the history row");
}

/// A reported result that is valid JSON but not a result envelope
/// (`{"random": 1}`) fails the task with `WORKER_SERIALIZATION_ERROR`, with
/// no retry. A plain task owes no phase 2: the row moves to history and no
/// phase-2 record waits for it.
#[tokio::test]
async fn a_result_that_is_json_but_not_an_envelope_fails_the_task_as_a_serialization_error() {
    let pool = migrated_pool().await;
    let task_id = Uuid::new_v4();
    let generation = seed_running(&pool, task_id).await;
    let not_an_envelope = ResultEnvelopeText::new(r#"{"random": 1}"#.to_owned());

    let settled = writer(&pool)
        .settle(
            &dispatched(task_id, generation),
            reported_result(not_an_envelope),
        )
        .await;

    assert!(matches!(settled, Settlement::Written(_)), "{:?}", settled);
    let (status, error_code, retry_count, stored) = history_result(&pool, task_id)
        .await
        .expect("the task moved to history");
    assert_eq!(status, "FAILED");
    assert_eq!(error_code.as_deref(), Some("WORKER_SERIALIZATION_ERROR"));
    assert_eq!(retry_count, 0);
    let stored = stored.expect("the failure stores its error envelope");
    match read_task_result_text(&stored) {
        Ok(TaskResultText::Err(error)) => assert_eq!(
            error.error_code,
            TaskErrorCode::from(OperationalCode::WorkerSerializationError),
        ),
        other => panic!("the stored result is the worker's error envelope, got {other:?}"),
    }
    let live: Option<String> = sql::query_scalar("SELECT status FROM horsies_tasks WHERE id = $1")
        .bind(task_id)
        .fetch_optional(&pool)
        .await
        .expect("read the live row");
    assert_eq!(live, None);
    assert!(!phase_two_record_waits(&pool, task_id).await);
    remove_history(&pool, task_id).await;
}

/// Python `test_worker_helpers.py::TestFinalizeResultPayloadWarn::test_oversized_result_warns`:
/// a result over `payload.warn_bytes` gives one warning that names the task
/// and the result payload, and the result is still written. The warning is
/// logged once per task name and process, so the task name is this test's
/// own.
#[tokio::test]
async fn an_oversized_result_is_logged_once_and_written() {
    let pool = migrated_pool().await;
    let task_id = Uuid::new_v4();
    let generation = seed_running(&pool, task_id).await;
    let task_name = format!("big_result_task_{}", task_id.simple());
    let mut task = dispatched(task_id, generation);
    task.task_name = task_name.clone();
    let envelope = format!(
        r#"{{"__h_task_result__":true,"ok":{{"big":"{}"}},"err":null}}"#,
        "x".repeat(1024)
    );
    let capture = LogCapture::new();
    let _default = capture.set_default();

    let settled = writer_with_payload(
        &pool,
        PayloadPolicy {
            warn_bytes: Some(64),
            reject_bytes: None,
        },
    )
    .settle(&task, reported_result(ResultEnvelopeText::new(envelope)))
    .await;

    assert!(matches!(settled, Settlement::Written(_)), "{:?}", settled);
    let warnings: Vec<CapturedEvent> =
        capture.lines_starting(tracing::Level::WARN, "payload size guardrail");
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(warnings[0].field("task_name"), Some(task_name.as_str()));
    assert_eq!(warnings[0].field("kind"), Some("result"));
    let (status, ..) = history_result(&pool, task_id)
        .await
        .expect("the task moved to history");
    assert_eq!(status, "COMPLETED");
    remove_history(&pool, task_id).await;
}

/// The stored options of a task whose policy retries `START_REFUSED` twice,
/// 5 s apart.
const RETRY_ON_START_REFUSED: &str = r#"{"retry_policy": {
    "max_retries": 2, "intervals_seconds": [5, 5], "backoff_strategy": "fixed", "jitter": false,
    "max_delay_seconds": null, "retry_for": ["START_REFUSED"]}}"#;

/// Puts the row of `task_id` back in the CLAIMED state of a new claim of
/// `WORKER`, as a claim pass leaves it (no worker identity, one claim of
/// the attempt), whatever its `next_retry_at`. Returns the claim
/// generation.
async fn claim_again(pool: &TestPool, task_id: Uuid) -> DateTime<Utc> {
    sql::query_scalar(
        "UPDATE horsies_tasks
         SET status = 'CLAIMED', claimed_at = clock_timestamp(), claimed_by_worker_id = $2,
             claim_expires_at = clock_timestamp() + interval '1 minute',
             attempt_claims = 1, first_claimed_at = clock_timestamp()
         WHERE id = $1
         RETURNING claimed_at",
    )
    .bind(task_id)
    .bind(WORKER)
    .fetch_one(pool)
    .await
    .expect("claim the row again")
}

/// The claimed task of the dispatch at `generation` of a row with the stored
/// options `options`, `retry_count` and a retry budget of 2.
fn dispatched_with_policy(
    task_id: Uuid,
    generation: DateTime<Utc>,
    options: &str,
    retry_count: i32,
) -> ClaimedTask {
    ClaimedTask {
        retry: RetryFacts {
            retry_count,
            max_retries: 2,
        },
        options: read_stored_options(Some(options)),
        ..dispatched(task_id, generation)
    }
}

/// A start refused for good is charged `START_REFUSED` under the retry
/// policy of the task, from CLAIMED, and the loop is bounded: with
/// `max_retries` 2 and the code in `retry_for`, two refusals schedule a
/// retry each, not before the policy's backoff (5 s), and the third fails
/// the task. Each attempt row records the code, and the first one the
/// identity of the worker that holds the claim.
#[tokio::test]
async fn a_refused_start_is_charged_and_bounded_by_the_retry_budget() {
    let pool = migrated_pool().await;
    let task_id = Uuid::new_v4();
    let _seeded = seed_claimed(&pool, task_id).await;
    let _policy =
        sql::query("UPDATE horsies_tasks SET task_options = $2, max_retries = 2 WHERE id = $1")
            .bind(task_id)
            .bind(RETRY_ON_START_REFUSED)
            .execute(&pool)
            .await
            .expect("give the row its retry policy");
    let writer = writer(&pool);

    for retry_count in 0..2 {
        let generation = claim_again(&pool, task_id).await;
        let task = dispatched_with_policy(task_id, generation, RETRY_ON_START_REFUSED, retry_count);

        let settled = writer
            .settle(&task, stopped(StopReason::StartRefused))
            .await;

        let Settlement::Written(WrittenEnd::RetryScheduled {
            retry_count: scheduled,
            next_retry_at,
        }) = settled
        else {
            panic!("refusal {retry_count} schedules a retry: {settled:?}");
        };
        assert_eq!(scheduled, retry_count + 1);
        assert!(
            next_retry_at >= generation + ChronoDuration::milliseconds(4_900),
            "the retry waits for the backoff: {next_retry_at} after {generation}"
        );
        let row = snapshot(&pool, task_id).await;
        assert_eq!(row["status"], "PENDING");
        assert_eq!(row["retry_count"], retry_count + 1);
    }
    let first: (Option<String>, String, i32, String) = sql::query_as(
        "SELECT error_code, worker_hostname, worker_pid, worker_process_name
         FROM horsies_task_attempts WHERE task_id = $1 AND attempt = 1",
    )
    .bind(task_id)
    .fetch_one(&pool)
    .await
    .expect("read the first attempt row");
    assert_eq!(
        first,
        (
            Some("START_REFUSED".to_owned()),
            "test-host".to_owned(),
            4242,
            "worker-4242".to_owned(),
        )
    );

    let generation = claim_again(&pool, task_id).await;
    let task = dispatched_with_policy(task_id, generation, RETRY_ON_START_REFUSED, 2);
    let settled = writer
        .settle(&task, stopped(StopReason::StartRefused))
        .await;

    assert_eq!(
        settled,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Failed))
    );
    let ended: (String, Option<String>) =
        sql::query_as("SELECT status, error_code FROM horsies_task_history WHERE task_id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .expect("read the history row");
    assert_eq!(
        ended,
        ("FAILED".to_owned(), Some("START_REFUSED".to_owned()))
    );
}

/// A start refused for good whose charge the database refuses for good too
/// (a trigger on the attempt rows raises `P0001`) settles `WriteFailed` and
/// releases nothing: the row stays CLAIMED at its claim, with its lease, so
/// it waits for the claim lease and is never taken again at once.
#[tokio::test]
async fn a_refused_start_whose_charge_is_refused_waits_for_the_run_lease() {
    let pool = migrated_pool().await;
    let task_id = Uuid::new_v4();
    let generation = seed_claimed(&pool, task_id).await;
    let suffix = Uuid::new_v4().simple().to_string();
    let function = format!("outcome_refuse_charge_{suffix}");
    for statement in [
        format!(
            "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $body$
             BEGIN
                 RAISE EXCEPTION 'a charge refused for good in the test';
             END
             $body$"
        ),
        format!(
            "CREATE TRIGGER {function} BEFORE INSERT ON horsies_task_attempts
             FOR EACH ROW WHEN (NEW.task_id = '{task_id}'::uuid)
             EXECUTE FUNCTION {function}()"
        ),
    ] {
        let _created = sql::raw_sql(&statement)
            .execute(&pool)
            .await
            .expect("create the refusal of the charge");
    }
    let before = snapshot(&pool, task_id).await;

    let settled = writer(&pool)
        .settle(
            &dispatched(task_id, generation),
            stopped(StopReason::StartRefused),
        )
        .await;

    assert_eq!(settled, Settlement::WriteFailed);
    let row = snapshot(&pool, task_id).await;
    assert_eq!(row, before, "the row is not released");
    assert_eq!(row["status"], "CLAIMED");
    assert!(!row["claim_expires_at"].is_null(), "the claim lease holds");
    assert_eq!(attempts(&pool, task_id).await, 0);
    let _dropped = sql::raw_sql(&format!(
        "DROP TRIGGER {function} ON horsies_task_attempts; DROP FUNCTION {function}()"
    ))
    .execute(&pool)
    .await
    .expect("drop the refusal of the charge");
    remove(&pool, task_id).await;
}

/// An unconfirmed start (a fault that may clear) is not charged, and its
/// row is not claimed again before the reclaim wait: `next_retry_at` is
/// from the base wait to the reclaim window after the release, the retry
/// count stays 0, and no attempt row is written.
#[tokio::test]
async fn an_unconfirmed_start_is_not_charged_and_waits_before_the_next_claim() {
    use crate::worker::retry::RECLAIM_FLOOR;
    use crate::worker::unstarted_reclaim::UNSTARTED_RECLAIM_WINDOW;
    let pool = migrated_pool().await;
    let task_id = Uuid::new_v4();
    let generation = seed_claimed(&pool, task_id).await;

    let settled = writer(&pool)
        .settle(
            &dispatched(task_id, generation),
            stopped(StopReason::OwnershipUnconfirmed),
        )
        .await;

    assert_eq!(settled, Settlement::Written(WrittenEnd::ClaimReleased));
    let (retry_count, wait_s): (i32, f64) = sql::query_as(
        "SELECT retry_count, EXTRACT(EPOCH FROM next_retry_at - updated_at)::float8
         FROM horsies_tasks WHERE id = $1",
    )
    .bind(task_id)
    .fetch_one(&pool)
    .await
    .expect("read the released row");
    assert_eq!(retry_count, 0);
    assert!(
        wait_s >= RECLAIM_FLOOR.as_secs_f64() - 0.05
            && wait_s <= UNSTARTED_RECLAIM_WINDOW.as_secs_f64() + 0.05,
        "the next claim waits {wait_s} s"
    );
    assert_eq!(attempts(&pool, task_id).await, 0);
    remove(&pool, task_id).await;
}

/// The most wakes that the wake test reads.
const MAX_WAKES_READ: usize = 4;

/// The queue of released unstarted rows is woken once their reclaim wait
/// passed, and the releases of one queue share the wakes of one chain, at
/// most one wake per reclaim window: the first wake comes no sooner than
/// the base wait after the releases, with the payload of the first
/// release; a second wake (a row of the second release due after the
/// first wake) comes at least one window later; then the channel stays
/// quiet for two windows.
#[tokio::test]
async fn the_releases_of_one_queue_share_one_wake_per_reclaim_window() {
    use crate::test_support::sql::TestListener;
    use crate::worker::retry::RECLAIM_FLOOR;
    use crate::worker::unstarted_reclaim::UNSTARTED_RECLAIM_WINDOW;
    // Timer and delivery slack of one wake.
    const SLACK: std::time::Duration = std::time::Duration::from_millis(50);
    let pool = migrated_pool().await;
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let first_generation = seed_claimed(&pool, first).await;
    let second_generation = seed_claimed(&pool, second).await;
    let mut listener = TestListener::connect_with(&pool)
        .await
        .expect("open a listener");
    listener
        .listen("task_queue_default")
        .await
        .expect("listen on the queue channel");
    let writer = writer(&pool);
    let released_at = std::time::Instant::now();

    for (task_id, generation) in [(first, first_generation), (second, second_generation)] {
        let settled = writer
            .settle(
                &dispatched(task_id, generation),
                stopped(StopReason::OwnershipUnconfirmed),
            )
            .await;
        assert_eq!(settled, Settlement::Written(WrittenEnd::ClaimReleased));
    }
    let mut wakes: Vec<(std::time::Duration, String)> = Vec::new();
    for _ in 0..MAX_WAKES_READ {
        match tokio::time::timeout(UNSTARTED_RECLAIM_WINDOW * 2, listener.recv()).await {
            Ok(received) => {
                let wake = received.expect("receive a wake");
                wakes.push((released_at.elapsed(), wake.payload().to_owned()));
            }
            Err(_quiet) => break,
        }
    }

    let [(first_after, first_payload), rest @ ..] = wakes.as_slice() else {
        panic!("the queue is woken within two reclaim windows");
    };
    assert_eq!(*first_payload, first.to_string());
    assert!(
        *first_after >= RECLAIM_FLOOR,
        "the queue was woken {first_after:?} after the releases"
    );
    match rest {
        [] => {}
        [(second_after, second_payload)] => {
            assert_eq!(*second_payload, first.to_string());
            assert!(
                *second_after + SLACK >= *first_after + UNSTARTED_RECLAIM_WINDOW,
                "two wakes {first_after:?} and {second_after:?} after the releases, less than \
                 one window apart"
            );
        }
        more => panic!("two releases gave {} wakes: {wakes:?}", more.len() + 1),
    }
    remove(&pool, first).await;
    remove(&pool, second).await;
}
