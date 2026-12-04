//! An end write that a missing history leaf refuses (SQLSTATE `55H01`), on
//! the test database: the refusal requests the early coverage pass of the
//! worker, and the end is sent again within its span, held or not. Also the
//! request rule alone: only a missing leaf requests.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::outcome::request_early_pass_on_missing_leaf;
use super::*;
use crate::broker::PostgresBroker;
use crate::core::config::payload::PayloadPolicy;
use crate::core::history::errors::HistoryLeafRefusal;
use crate::events::AttemptStart;
use crate::test_support::sql::{self, TestPool};
use crate::worker::execution::{FinalizeError, FinalizeStage, WriteFailure};
use crate::worker::executor::protocol::ResultEnvelopeText;
use crate::worker::recovery::early_coverage::EarlyCoverageWake;
use crate::worker::retry::read_stored_options;

const WORKER: &str = "missing-leaf-worker";

/// How long the test waits for the request of the early pass: shorter than
/// the end-write span of the writer under test, so a request that never
/// comes fails the test before the span ends.
const REQUEST_WAIT_BOUND: Duration = Duration::from_secs(3);

/// A claimed plain task whose id is not a UUIDv7: the guard of its move
/// probes every leaf that the readers name.
fn claimed_now() -> ClaimedTask {
    ClaimedTask {
        task_id: Uuid::new_v4(),
        task_name: "missing_leaf_test".to_owned(),
        queue_name: "default".to_owned(),
        claimed_at: Utc::now(),
        execution: ExecutionClass::Isolated,
        task_origin: TaskOrigin::Plain,
        retry: RetryFacts {
            retry_count: 0,
            max_retries: 0,
        },
        options: read_stored_options(Some("{}")),
        trace: crate::events::TaskTrace::NoCarrier,
        trace_id: crate::telemetry::trace_carrier::StoredTraceId::NoTraceId,
    }
}

/// A RUNNING plain row of [`WORKER`] of the forever class at the claim
/// generation `claimed_at`.
async fn seed_running(pool: &TestPool, task_id: Uuid, claimed_at: DateTime<Utc>) {
    sql::query(
        "INSERT INTO horsies_tasks (
            id, task_name, queue_name, priority, input, task_options, execution,
            retention_class_key, sent_at, created_at, command_fingerprint_version,
            command_fingerprint, idempotency_key_digest, status, enqueued_at,
            claimed_at, claimed_by_worker_id, claim_expires_at, started_at,
            finalizing_at, finalizing_by_worker_id, worker_pid, worker_hostname,
            worker_process_name, retry_count, max_retries, next_retry_at, good_until,
            task_origin, updated_at, retain_rerun_input, rerun_of_task_id,
            rerun_root_task_id
        ) VALUES (
            $1, 'missing_leaf_test', 'default', 100, '{}', NULL, 'ISOLATED',
            'forever', NOW(), NOW(), 1,
            decode(repeat('00', 32), 'hex'), NULL, 'RUNNING', NOW(),
            $2, $3, NULL, NOW(),
            NULL, NULL, 1, 'host',
            'worker', 0, 0, NULL, NULL,
            'PLAIN', NOW(), FALSE, NULL,
            NULL
        )",
    )
    .bind(task_id)
    .bind(claimed_at)
    .bind(WORKER)
    .execute(pool)
    .await
    .expect("seed a RUNNING row");
}

fn reported_value() -> AttemptEnd {
    AttemptEnd::Result {
        envelope: ResultEnvelopeText::new(
            r#"{"__h_task_result__":true,"ok":3,"err":null}"#.to_owned(),
        ),
        start: AttemptStart::Reported {
            started_at: DateTime::<Utc>::UNIX_EPOCH,
        },
    }
}

/// The writer of [`WORKER`] with `holding`, whose refusals for a missing
/// leaf request on `wake`.
fn writer(
    pool: &TestPool,
    holding: crate::worker::end_write_span::EndHolding,
    wake: &EarlyCoverageWake,
) -> OutcomeWriter {
    let broker = Arc::new(PostgresBroker::from_test_url(
        pool.url(),
        crate::ClientFamily::Rust,
    ));
    let successes = super::outcome::test_successes(&broker, WORKER);
    OutcomeWriter::new(
        broker,
        crate::test_support::child_specs::no_child_specs(),
        WORKER.to_owned(),
        PayloadPolicy::default(),
        successes,
        holding,
        super::outcome::test_claim_holder(),
    )
    .with_coverage_wake(wake.clone())
}

/// The name of tomorrow's leaf of the default class, which the coverage pass
/// of the test database created and the readers name.
async fn tomorrows_leaf(pool: &TestPool) -> String {
    let leaf: String = sql::query_scalar(
        "SELECT horsies_history_leaf_name('standard_30d', \
         date_trunc('day', now(), 'UTC') + interval '1 day')",
    )
    .fetch_one(pool)
    .await
    .expect("the name of tomorrow's leaf");
    let present: bool = sql::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(leaf.as_str())
        .fetch_one(pool)
        .await
        .expect("read the relation");
    assert!(present, "setup failed: {leaf} does not exist");
    leaf
}

/// Drop `leaf` out of band; its catalog row and the readers that name it
/// stay.
async fn drop_leaf(pool: &TestPool, leaf: &str) {
    sql::query(&format!("DROP TABLE {leaf}"))
        .execute(pool)
        .await
        .expect("drop the leaf out of band");
}

/// Wait for one request on `wake` (at most [`REQUEST_WAIT_BOUND`]), then
/// create tomorrow's leaf of the default class again, as the early pass
/// does (`horsies_create_history_leaf` publishes the readers). Returns the
/// outcome of the create, or `None` when no request came.
async fn recreate_at_request(pool: TestPool, wake: EarlyCoverageWake) -> Option<String> {
    tokio::time::timeout(REQUEST_WAIT_BOUND, wake.requested())
        .await
        .ok()?;
    let outcome: String = sql::query_scalar(
        "SELECT outcome FROM horsies_create_history_leaf('standard_30d', \
         date_trunc('day', now(), 'UTC') + interval '1 day')",
    )
    .fetch_one(&pool)
    .await
    .expect("create the leaf again");
    Some(outcome)
}

async fn history_status(pool: &TestPool, task_id: Uuid) -> Option<String> {
    sql::query_scalar("SELECT status::text FROM horsies_task_history WHERE task_id = $1")
        .bind(task_id)
        .fetch_optional(pool)
        .await
        .expect("read the history row")
}

/// A held end whose send a missing leaf refuses: the refusal requests the
/// early pass; the leaf is created again inside the span; the next send
/// applies and the end settles as written, once.
#[tokio::test]
async fn a_held_end_refused_for_a_missing_leaf_requests_the_early_pass_and_applies_after_it() {
    let pool = crate::test_support::migrated_pool().await;
    let leaf = tomorrows_leaf(&pool).await;
    let task = claimed_now();
    seed_running(&pool, task.task_id, task.claimed_at).await;
    let wake = EarlyCoverageWake::new();
    let writer = writer(&pool, super::outcome::test_holding(), &wake);
    drop_leaf(&pool, &leaf).await;
    let recreate = tokio::spawn(recreate_at_request(pool.clone(), wake.clone()));

    let settled = writer.settle(&task, reported_value()).await;

    let recreated = recreate.await.expect("the recreate task ends");
    assert_eq!(
        recreated.as_deref(),
        Some("RECREATED_AFTER_LOSS"),
        "the refused send requested no early pass"
    );
    assert_eq!(
        settled,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
    );
    assert_eq!(
        history_status(&pool, task.task_id).await.as_deref(),
        Some("COMPLETED")
    );
}

/// An end that the worker does not hold (no held results budget) whose one
/// send a missing leaf refuses is sent again within the same span: the
/// refusal is definite and the database is up. The leaf is created again
/// at the request; the next send applies.
#[tokio::test]
async fn an_unheld_end_refused_for_a_missing_leaf_is_sent_again_within_its_span() {
    let pool = crate::test_support::migrated_pool().await;
    let leaf = tomorrows_leaf(&pool).await;
    let task = claimed_now();
    seed_running(&pool, task.task_id, task.claimed_at).await;
    let wake = EarlyCoverageWake::new();
    let writer = writer(&pool, super::outcome::test_holding_without_budget(), &wake);
    drop_leaf(&pool, &leaf).await;
    let recreate = tokio::spawn(recreate_at_request(pool.clone(), wake.clone()));

    let settled = writer.settle(&task, reported_value()).await;

    let recreated = recreate.await.expect("the recreate task ends");
    assert_eq!(recreated.as_deref(), Some("RECREATED_AFTER_LOSS"));
    assert_eq!(
        settled,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed)),
        "the unheld end was not sent again after the missing-leaf refusal"
    );
    assert_eq!(
        history_status(&pool, task.task_id).await.as_deref(),
        Some("COMPLETED")
    );
}

fn failed_send(leaf_refusal: HistoryLeafRefusal) -> Result<(), FinalizeError> {
    Err(FinalizeError {
        stage: FinalizeStage::Phase1Persist,
        task_id: Uuid::nil(),
        message: format!("scripted {leaf_refusal:?}"),
        failure: WriteFailure::RowUnchanged,
        leaf_refusal,
    })
}

/// Whether `wake` holds a request now. Takes it.
async fn requested_now(wake: &EarlyCoverageWake) -> bool {
    tokio::time::timeout(Duration::ZERO, wake.requested())
        .await
        .is_ok()
}

/// Only a send refused for a missing leaf requests the early pass: a send
/// refused for another cause (for example `23514` or `55P03`, which the
/// classifier reads as another cause) and an applied send request nothing.
#[tokio::test]
async fn only_a_refusal_for_a_missing_leaf_requests_the_early_pass() {
    let wake = EarlyCoverageWake::new();

    request_early_pass_on_missing_leaf(&wake, &failed_send(HistoryLeafRefusal::OtherCause));
    assert!(!requested_now(&wake).await, "another cause requested");
    request_early_pass_on_missing_leaf(&wake, &Ok::<(), FinalizeError>(()));
    assert!(!requested_now(&wake).await, "an applied send requested");
    request_early_pass_on_missing_leaf(&wake, &failed_send(HistoryLeafRefusal::LeafMissing));
    assert!(requested_now(&wake).await, "a missing leaf did not request");
}
