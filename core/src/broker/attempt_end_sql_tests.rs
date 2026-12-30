//! PostgreSQL 18 integration tests for `0004_task_functions.sql`.
//!
//! Exercises the unified `perennial_end_task_run` function, run-limit helpers,
//! state-7 refusal at arrival, and attempt lease helpers against a live
//! baseline-installed database.

use chrono::{DateTime, Utc};
use tokio_postgres::Client;
use uuid::Uuid;

use crate::broker::pools::core_pool_for_test_url;
use crate::history::identity::uuid7::mint_task_id;
use crate::test_support::partitions::{covered_task_range, CoveredTaskRange};
use crate::test_support::TestDatabase;
use perennial_core_model::core::lifecycle::attempt::{AttemptEndOutcome, AttemptQueueState};

/// Seed minimal registry rows + one task-family retention class (class 1) with
/// partition-manager-provisioned open leaves covering now.
async fn seed_task_fixtures(database: &TestDatabase) -> CoveredTaskRange {
    let client = database.client();
    client
        .batch_execute(
            "
            INSERT INTO perennial.perennial_workers (
                worker_id, beat_count, booted_at, alive_at, dead_at, reaped_at,
                drain_requested_at, drain_command_id, pid, hostname, process_name, capabilities,
                schema_version, death_span, settle_span, claim_lease
            )
            VALUES (
                1, 0, perennial.perennial_now(), perennial.perennial_now(), NULL, NULL,
                NULL, NULL, 1001, 'test-host', 'test-worker', '\\x00', 1, interval '185 seconds', interval '35 seconds', interval '60 seconds'
            );

            INSERT INTO perennial.perennial_retention_classes (retention_class_id, family, kind, period_days, leaf_days)
            VALUES (1, 1, 1, 30, 2);

            INSERT INTO perennial.perennial_queues (queue_id, priority, permit_cap_kind, name)
            VALUES (1, 50, 2, 'default');

            INSERT INTO perennial.perennial_queue_permit_pools (pool_id, permit_limit, queue_id, kind, stripe_count)
            VALUES (1, 4, 1, 1, 1),
                   (2, 8, NULL, 2, 1);

            INSERT INTO perennial.perennial_queue_permit_stripes (pool_id, stripe, capacity, free)
            VALUES (1, 0, 4, 4),
                   (2, 0, 8, 8);

            INSERT INTO perennial.perennial_claim_routes (route_id, workflow_version_id, queue_id, kind, execution_mode)
            VALUES (1, NULL, 1, 1, 2),
                   (2, NULL, 1, 1, 1);

            INSERT INTO perennial.perennial_route_priorities (route_id, priority)
            VALUES (1, 50), (2, 50);

            INSERT INTO perennial.perennial_task_options (options_id, options_digest, options)
            VALUES (1, '00000000-0000-0000-0000-000000000001', '\\x00');

            INSERT INTO perennial.perennial_run_limits (run_limit_id, max_open, place_reuse_after, place_reuse_from, when_full, name, initial_max_open)
            VALUES (1, 1, NULL, NULL, 1, 'wait-one', 1),
                   (2, 1, NULL, NULL, 2, 'refuse-one', 1),
                   (3, 1, interval '5 seconds', 1, 1, 'wait-reuse', 1);

            INSERT INTO perennial.perennial_task_names (
                task_name_id, options_id, registered_by, run_limit_id, queue_id,
                kind, execution_mode, run_limit_scope, name, retention_class_id
            )
            VALUES (1, 1, 1, NULL, 1, 1, 2, NULL, 'app.plain', 1),
                   (2, 1, 1, 1, 1, 1, 2, 1, 'app.limited_wait', 1),
                   (3, 1, 1, 2, 1, 1, 2, 1, 'app.limited_refuse', 1);

            INSERT INTO perennial.perennial_error_codes (error_code_id, code)
            VALUES (1, 'TASK_CANCELLED'),
                   (2, 'CANCELLED_BY_RUN'),
                   (3, 'REFUSED_BY_RUN_LIMIT'),
                   (4, 'DEADLINE_PASSED_BEFORE_ATTEMPT'),
                   (5, 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS'),
                   (6, 'ATTEMPT_LOST_WITH_WORKER'),
                   (7, 'DECLARED_FAILURE');
            ",
        )
        .await
        .expect("seed task fixtures");

    let pool = core_pool_for_test_url(database.url());
    let covered = covered_task_range(&pool, 1, Utc::now()).await;
    pool.close();
    covered
}

fn new_covered_task_id() -> Uuid {
    mint_task_id().expect("mint UUIDv7 task id")
}

async fn insert_plain_task_run(
    client: &Client,
    covered: CoveredTaskRange,
    task_run_id: Uuid,
    max_attempts: i16,
    key_digest: Option<Uuid>,
) {
    assert_eq!(covered.retention_class_id, 1);
    let key_text: Option<&[u8]> = key_digest.map(|_| b"\x00idem-key".as_slice());
    client
        .execute(
            "INSERT INTO perennial.perennial_task_runs (
                id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest,
                request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id,
                fire_command_id, trace_id, sent_at, due_at, deadline, task_name_id,
                route_id, options_id, step_seq, sent_by_step_seq, run_limit_id,
                schedule_name_id, skipped_before, priority, max_attempts,
                retention_class_id, origin, hook_index, fired_by, deadline_scope,
                invocation, input, trace_carrier, key_text
            ) VALUES (
                $1, NULL, NULL, NULL,
                $1, $2, NULL, NULL,
                NULL, NULL, perennial.perennial_now(), perennial.perennial_now(), NULL, 1,
                1, 1, NULL, NULL, NULL,
                NULL, NULL, 50, $3,
                1, 1, NULL, NULL, NULL,
                1, '\\x00', NULL, $4
            )",
            &[&task_run_id, &key_digest, &max_attempts, &key_text],
        )
        .await
        .expect("insert task run");
}

async fn insert_begun_attempt(
    client: &Client,
    task_run_id: Uuid,
    worker_id: i32,
    generation: i64,
    state: AttemptQueueState,
    stop_cause: Option<i16>,
    hold_permits: bool,
) {
    let (q_stripe, c_stripe) = if hold_permits {
        client
            .batch_execute(
                "UPDATE perennial.perennial_queue_permit_stripes SET free = free - 1 WHERE (pool_id = 1 AND stripe = 0) OR (pool_id = 2 AND stripe = 0);",
            )
            .await
            .expect("take permits");
        (Some(0_i16), Some(0_i16))
    } else {
        (None, None)
    };

    let state_code = state.to_db_code();
    client
        .execute(
            "INSERT INTO perennial.perennial_attempt_queue (
                task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at,
                lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq,
                begun_at, stop_requested_at, deadline, route_id, worker_id,
                task_name_id, run_limit_id, priority, state, attempt, claims,
                origin, suspect_count, stop_cause, retention_class_id,
                queue_stripe, cluster_stripe
            ) VALUES (
                $1, NULL, NULL, perennial.perennial_now() - interval '2 seconds', NULL,
                perennial.perennial_now() + interval '30 seconds', perennial.perennial_now() - interval '2 seconds', NULL, $2, NULL,
                perennial.perennial_now() - interval '1 second',
                CASE WHEN $3::smallint = 5 THEN perennial.perennial_now() END,
                NULL, 1, $4,
                1, NULL, 50, $3::smallint, 1, 1,
                1, 0, $5, 1,
                $6, $7
            )",
            &[
                &task_run_id,
                &generation,
                &state_code,
                &worker_id,
                &stop_cause,
                &q_stripe,
                &c_stripe,
            ],
        )
        .await
        .expect("insert begun attempt");
}

#[tokio::test]
async fn end_task_run_success_returns_permits_writes_feed_updates_key_and_notifies_waiter() {
    let database = crate::test_support::installed_database().await;
    let covered = seed_task_fixtures(&database).await;
    let client = database.client();

    let task_id = new_covered_task_id();
    let key_digest = Uuid::new_v4();
    let waiter_run = Uuid::new_v4();
    insert_plain_task_run(client, covered, task_id, 3, Some(key_digest)).await;
    client
        .execute(
            "INSERT INTO perennial.perennial_idempotency_keys (
                key_digest, subject_id, request_digest, expires_at, keep, subject_kind, state, end_kind
            ) VALUES ($1, $2, $2, NULL, interval '1 hour', 1, 1, NULL)",
            &[&key_digest, &task_id],
        )
        .await
        .expect("insert idempotency key");
    client
        .execute(
            "INSERT INTO perennial.perennial_run_change_waiters (
                target_id, waiter_run_id, waiter_step_seq, value_name_id,
                seen_publish_count, waiter_retention_class_id,
                target_kind, fact_kind
            ) VALUES ($1, $2, 1, 0, NULL, 1, 1, 1)",
            &[&task_id, &waiter_run],
        )
        .await
        .expect("insert change waiter");
    insert_begun_attempt(
        client,
        task_id,
        10,
        100,
        AttemptQueueState::Begun,
        None,
        true,
    )
    .await;

    let result_bytes: &[u8] = b"\x00{\"ok\":42}";
    let row = client
        .query_one(
            "SELECT write_status, ended_at, next_attempt, retry_due_at
             FROM perennial.perennial_end_task_run(
                 p_task_run_id => $1,
                 p_retention_class_id => 1::smallint,
                 p_ended_by => 1::smallint,
                 p_outcome => 1::smallint,
                 p_worker_id => 10,
                 p_claim_generation => 100::bigint,
                 p_attempt => 1::smallint,
                 p_ended_how => 19::smallint,
                 p_result => $2
             )",
            &[&task_id, &result_bytes],
        )
        .await
        .expect("call perennial_end_task_run");

    let outcome = AttemptEndOutcome::from_raw(
        row.get::<_, String>(0).as_str(),
        row.get(1),
        row.get(2),
        row.get(3),
    )
    .expect("decode end outcome");
    assert!(matches!(
        outcome,
        AttemptEndOutcome::Applied {
            next_attempt: None,
            retry_due_at: None,
            ..
        }
    ));

    // Queue entry removed.
    let in_queue: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&task_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(in_queue, 0);

    // Permits returned to full capacity (4 and 8).
    let permits: Vec<(i16, i32)> = client
        .query(
            "SELECT pool_id, free FROM perennial.perennial_queue_permit_stripes ORDER BY pool_id",
            &[],
        )
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(permits, vec![(1, 4), (2, 8)]);

    // Task run end written with result and feed event kind 2.
    let end_row = client
        .query_one(
            "SELECT outcome, ended_by, final_attempt, ended_how, result
             FROM perennial.perennial_task_run_ends WHERE task_run_id = $1 AND retention_class_id = 1",
            &[&task_id],
        )
        .await
        .unwrap();
    assert_eq!(end_row.get::<_, i16>(0), 1);
    assert_eq!(end_row.get::<_, i16>(1), 1);
    assert_eq!(end_row.get::<_, Option<i16>>(2), Some(1));
    assert_eq!(end_row.get::<_, Option<i16>>(3), Some(19));
    assert_eq!(
        end_row.get::<_, Option<Vec<u8>>>(4).as_deref(),
        Some(result_bytes)
    );

    let feed_count: i64 = client
        .query_one("SELECT count(*) FROM perennial.perennial_feed_pending", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(feed_count, 1);

    // Idempotency key transitioned to ended (state = 2, end_kind = 1, expires_at set).
    let key_row = client
        .query_one(
            "SELECT state, end_kind, expires_at IS NOT NULL FROM perennial.perennial_idempotency_keys WHERE key_digest = $1",
            &[&key_digest],
        )
        .await
        .unwrap();
    assert_eq!(key_row.get::<_, i16>(0), 2);
    assert_eq!(key_row.get::<_, Option<i16>>(1), Some(1));
    assert!(key_row.get::<_, bool>(2));

    // Change notice inserted for the waiting run.
    let notice_count: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_run_change_notices WHERE target_id = $1 AND fact_kind = 1",
            &[&task_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(notice_count, 1);

    // Repeating the same fenced worker end returns ALREADY_APPLIED.
    let repeat_row = client
        .query_one(
            "SELECT write_status, ended_at, next_attempt, retry_due_at
             FROM perennial.perennial_end_task_run(
                 p_task_run_id => $1,
                 p_retention_class_id => 1::smallint,
                 p_ended_by => 1::smallint,
                 p_outcome => 1::smallint,
                 p_worker_id => 10,
                 p_claim_generation => 100::bigint,
                 p_attempt => 1::smallint,
                 p_ended_how => 19::smallint
             )",
            &[&task_id],
        )
        .await
        .unwrap();
    assert_eq!(repeat_row.get::<_, String>(0), "ALREADY_APPLIED");

    // Wrong generation returns LOST_CLAIM.
    let stale_row = client
        .query_one(
            "SELECT write_status
             FROM perennial.perennial_end_task_run(
                 p_task_run_id => $1,
                 p_retention_class_id => 1::smallint,
                 p_ended_by => 1::smallint,
                 p_outcome => 1::smallint,
                 p_worker_id => 10,
                 p_claim_generation => 99::bigint,
                 p_attempt => 1::smallint,
                 p_ended_how => 19::smallint
             )",
            &[&task_id],
        )
        .await
        .unwrap();
    assert_eq!(stale_row.get::<_, String>(0), "LOST_CLAIM");

    // Nonexistent task returns TASK_ABSENT.
    let absent_id = new_covered_task_id();
    let absent_row = client
        .query_one(
            "SELECT write_status
             FROM perennial.perennial_end_task_run(
                 p_task_run_id => $1,
                 p_retention_class_id => 1::smallint,
                 p_ended_by => 1::smallint,
                 p_outcome => 1::smallint,
                 p_worker_id => 10,
                 p_claim_generation => 1::bigint,
                 p_attempt => 1::smallint,
                 p_ended_how => 19::smallint
             )",
            &[&absent_id],
        )
        .await
        .unwrap();
    assert_eq!(absent_row.get::<_, String>(0), "TASK_ABSENT");
}

#[tokio::test]
async fn end_task_run_state_5_overrides_outcome_error_code_and_blocks_retry() {
    let database = crate::test_support::installed_database().await;
    let covered = seed_task_fixtures(&database).await;
    let client = database.client();

    for (stop_cause, expected_code) in [(3_i16, "TASK_CANCELLED"), (7_i16, "CANCELLED_BY_RUN")] {
        let task_id = new_covered_task_id();
        insert_plain_task_run(client, covered, task_id, 3, None).await;
        insert_begun_attempt(
            client,
            task_id,
            11,
            200 + i64::from(stop_cause),
            AttemptQueueState::StopRequested,
            Some(stop_cause),
            false,
        )
        .await;

        let payload: &[u8] = b"\x00{\"ignored\":true}";
        let row = client
            .query_one(
                "SELECT write_status, next_attempt
                 FROM perennial.perennial_end_task_run(
                     p_task_run_id => $1,
                     p_retention_class_id => 1::smallint,
                     p_ended_by => 1::smallint,
                     p_outcome => 2::smallint,
                     p_worker_id => 11,
                     p_claim_generation => $2,
                     p_attempt => 1::smallint,
                     p_ended_how => 19::smallint,
                     p_error_code => 'DECLARED_FAILURE',
                     p_error_message => 'dropped',
                     p_result => NULL,
                     p_error_data => $3,
                     p_retry => true,
                     p_retry_delay => interval '1 second'
                 )",
                &[&task_id, &(200 + i64::from(stop_cause)), &payload],
            )
            .await
            .unwrap();
        assert_eq!(row.get::<_, String>(0), "APPLIED");
        assert_eq!(
            row.get::<_, Option<i16>>(1),
            None,
            "state 5 must never retry"
        );

        let end_row = client
            .query_one(
                "SELECT e.outcome, e.ended_by, c.code, e.result IS NULL, e.error_message IS NULL, e.error_data IS NULL
                 FROM perennial.perennial_task_run_ends e
                 JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id
                 WHERE e.task_run_id = $1 AND e.retention_class_id = 1",
                &[&task_id],
            )
            .await
            .unwrap();
        assert_eq!(end_row.get::<_, i16>(0), 3);
        assert_eq!(end_row.get::<_, i16>(1), stop_cause);
        assert_eq!(end_row.get::<_, String>(2), expected_code);
        assert!(end_row.get::<_, bool>(3));
        assert!(end_row.get::<_, bool>(4));
        assert!(end_row.get::<_, bool>(5));
    }
}

#[tokio::test]
async fn end_task_run_retry_writes_superseded_attempt_and_requeues_waiting_entry() {
    let database = crate::test_support::installed_database().await;
    let covered = seed_task_fixtures(&database).await;
    let client = database.client();

    let task_id = new_covered_task_id();
    insert_plain_task_run(client, covered, task_id, 3, None).await;
    insert_begun_attempt(
        client,
        task_id,
        12,
        300,
        AttemptQueueState::Begun,
        None,
        true,
    )
    .await;

    let row = client
        .query_one(
            "SELECT write_status, ended_at, next_attempt, retry_due_at
             FROM perennial.perennial_end_task_run(
                 p_task_run_id => $1,
                 p_retention_class_id => 1::smallint,
                 p_ended_by => 1::smallint,
                 p_outcome => 2::smallint,
                 p_worker_id => 12,
                 p_claim_generation => 300::bigint,
                 p_attempt => 1::smallint,
                 p_ended_how => 11::smallint,
                 p_exit_kind => 1::smallint,
                 p_exit_value => 9,
                 p_error_code => 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS',
                 p_retry => true,
                 p_retry_delay => interval '5 seconds',
                 p_retry_route_id => 2,
                 p_next_suspect_count => 1::smallint
             )",
            &[&task_id],
        )
        .await
        .unwrap();

    assert_eq!(row.get::<_, String>(0), "APPLIED");
    assert_eq!(row.get::<_, Option<i16>>(2), Some(2));
    assert!(row.get::<_, Option<DateTime<Utc>>>(3).is_some());

    // Superseded attempt row written; no task_run_ends row yet.
    let sup_count: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts WHERE task_run_id = $1 AND attempt = 1",
            &[&task_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(sup_count, 1);

    let end_count: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
            &[&task_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(end_count, 0);

    // Waiting retry entry moved to isolated route 2 with attempt=2, suspect_count=1.
    let next_row = client
        .query_one(
            "SELECT state, attempt, claims, route_id, suspect_count FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&task_id],
        )
        .await
        .unwrap();
    assert_eq!(next_row.get::<_, i16>(0), 1);
    assert_eq!(next_row.get::<_, i16>(1), 2);
    assert_eq!(next_row.get::<_, i16>(2), 0);
    assert_eq!(next_row.get::<_, i32>(3), 2);
    assert_eq!(next_row.get::<_, i16>(4), 1);

    // Replaying the same attempt 1 end reports ALREADY_APPLIED with next_attempt=2.
    let replay_row = client
        .query_one(
            "SELECT write_status, next_attempt
             FROM perennial.perennial_end_task_run(
                 p_task_run_id => $1,
                 p_retention_class_id => 1::smallint,
                 p_ended_by => 1::smallint,
                 p_outcome => 2::smallint,
                 p_worker_id => 12,
                 p_claim_generation => 300::bigint,
                 p_attempt => 1::smallint,
                 p_ended_how => 11::smallint,
                 p_exit_kind => 1::smallint,
                 p_exit_value => 9,
                 p_error_code => 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS',
                 p_retry => true
             )",
            &[&task_id],
        )
        .await
        .unwrap();
    assert_eq!(replay_row.get::<_, String>(0), "ALREADY_APPLIED");
    assert_eq!(replay_row.get::<_, Option<i16>>(1), Some(2));
    let events = crate::feed::support::assert_pending_events_known(database.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            crate::feed::event::FeedEvent::TaskRun(
                crate::feed::event::TaskRunEvent::AttemptSuperseded {
                    code: crate::feed::event::AttemptFailureCode::BuiltIn(_),
                    ..
                }
            )
        )),
        "a superseded attempt packs its failure code: {events:?}"
    );
}

/// A place is free again one hour after its take. A holder that ends before it may
/// use the place costs the next one no further hour.
#[tokio::test]
async fn a_limit_place_that_was_never_used_is_free_from_its_old_time() {
    const ARRIVE: &str = "SELECT due_at FROM perennial.perennial_run_limit_arrive_locked( \
                              4, $1, $2, 1::smallint, 1::smallint)";
    const END: &str = "SELECT perennial.perennial_run_limit_move_place_locked(4, $1, $2)";
    let database = crate::test_support::installed_database().await;
    let _covered = seed_task_fixtures(&database).await;
    let client = database.client();
    client
        .batch_execute(
            "INSERT INTO perennial.perennial_run_limits \
                 (run_limit_id, max_open, place_reuse_after, place_reuse_from, when_full, name, \
                  initial_max_open) \
             VALUES (4, 1, interval '1 hour', 1, 1, 'lim.rate', 1)",
        )
        .await
        .expect("a limit with a reuse delay");
    let key = Uuid::new_v4();
    let used = new_covered_task_id();
    let _now = client
        .query_one(ARRIVE, &[&key, &used])
        .await
        .expect("holds");
    let _ended = client.query_one(END, &[&key, &used]).await.expect("ends");

    let mut free_from: Vec<Option<DateTime<Utc>>> = Vec::new();
    for _never_used in 0..3 {
        let member = new_covered_task_id();
        let arrival = client.query_one(ARRIVE, &[&key, &member]).await;
        free_from.push(arrival.expect("holds from later").get(0));
        let _ended = client.query_one(END, &[&key, &member]).await.expect("ends");
    }

    let first = free_from[0].expect("the place is in its reuse delay");
    assert_eq!(free_from, vec![Some(first); 3]);
}

#[tokio::test]
async fn run_limit_wait_move_grow_and_state_7_refuse_work_end_to_end() {
    let database = crate::test_support::installed_database().await;
    let _covered = seed_task_fixtures(&database).await;
    let client = database.client();

    // 1. WAIT limit (id 1, max_open 1): t1 holds, t2 waits (state 6), t1 ends -> t2 promoted to state 1.
    let key = Uuid::new_v4();
    let t1 = new_covered_task_id();
    let t2 = new_covered_task_id();

    let st1: String = client
        .query_one(
            "SELECT status FROM perennial.perennial_run_limit_arrive_locked(1, $1, $2, 1::smallint, 1::smallint)",
            &[&key, &t1],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(st1, "HELD");

    let wait_row = client
        .query_one(
            "SELECT status, wait_seq FROM perennial.perennial_run_limit_arrive_locked(1, $1, $2, 1::smallint, 1::smallint)",
            &[&key, &t2],
        )
        .await
        .unwrap();
    assert_eq!(wait_row.get::<_, String>(0), "WAITING");
    let wait_seq: i64 = wait_row.get::<_, Option<i64>>(1).unwrap();

    // Insert queue rows for t1 (state 3 begun) and t2 (state 6 waiting for place).
    client
        .execute(
            "INSERT INTO perennial.perennial_attempt_queue (
                task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at,
                lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq,
                begun_at, stop_requested_at, deadline, route_id, worker_id,
                task_name_id, run_limit_id, priority, state, attempt, claims,
                origin, suspect_count, stop_cause, retention_class_id,
                queue_stripe, cluster_stripe
            ) VALUES (
                $1, NULL, $2, perennial.perennial_now() - interval '2 seconds', NULL,
                perennial.perennial_now() + interval '30 seconds', perennial.perennial_now() - interval '2 seconds', NULL, 400, NULL,
                perennial.perennial_now() - interval '1 second', NULL, NULL, 1, 15,
                2, 1, 50, 3, 1, 1,
                1, 0, NULL, 1,
                NULL, NULL
            ), (
                $3, NULL, $2, perennial.perennial_now(), NULL,
                NULL, NULL, perennial.perennial_now(), NULL, $4,
                NULL, NULL, NULL, 1, NULL,
                2, 1, 50, 6, 1, 0,
                1, 0, NULL, 1,
                NULL, NULL
            )",
            &[&t1, &key, &t2, &wait_seq],
        )
        .await
        .unwrap();

    // Ending t1 via perennial_end_task_run transfers the limit place to t2 and promotes t2 -> state 1.
    let end1: String = client
        .query_one(
            "SELECT write_status FROM perennial.perennial_end_task_run(
                 p_task_run_id => $1,
                 p_retention_class_id => 1::smallint,
                 p_ended_by => 1::smallint,
                 p_outcome => 1::smallint,
                 p_worker_id => 15,
                 p_claim_generation => 400::bigint,
                 p_attempt => 1::smallint,
                 p_ended_how => 19::smallint
             )",
            &[&t1],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(end1, "APPLIED");

    let t2_state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&t2],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(t2_state, 1);

    let holder: Uuid = client
        .query_one(
            "SELECT holder_id FROM perennial.perennial_run_limit_places WHERE run_limit_id = 1 AND key_digest = $1",
            &[&key],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(holder, t2);

    // 2. REFUSE limit (id 2, max_open 1): r1 holds, r2 arrives from state 7 -> ended cancelled with ended_by 8.
    let r_key = Uuid::new_v4();
    let r1 = new_covered_task_id();
    let r2 = new_covered_task_id();

    let r1_st: String = client
        .query_one(
            "SELECT status FROM perennial.perennial_run_limit_arrive_locked(2, $1, $2, 1::smallint, 1::smallint)",
            &[&r_key, &r1],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(r1_st, "HELD");

    client
        .execute(
            "INSERT INTO perennial.perennial_attempt_queue (
                task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at,
                lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq,
                begun_at, stop_requested_at, deadline, route_id, worker_id,
                task_name_id, run_limit_id, priority, state, attempt, claims,
                origin, suspect_count, stop_cause, retention_class_id,
                queue_stripe, cluster_stripe
            ) VALUES (
                $1, NULL, $2, perennial.perennial_now(), perennial.perennial_now(),
                NULL, NULL, perennial.perennial_now(), NULL, NULL,
                NULL, NULL, NULL, 1, NULL,
                3, 2, 50, 7, 1, 0,
                1, 0, NULL, 1,
                NULL, NULL
            )",
            &[&r2, &r_key],
        )
        .await
        .unwrap();

    let r2_res: String = client
        .query_one(
            "SELECT perennial.perennial_run_limit_arrive_attempt_locked($1)",
            &[&r2],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(r2_res, "REFUSED");

    let r2_end = client
        .query_one(
            "SELECT e.outcome, e.ended_by, e.final_attempt IS NULL, c.code
             FROM perennial.perennial_task_run_ends e
             JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id
             WHERE e.task_run_id = $1 AND e.retention_class_id = 1",
            &[&r2],
        )
        .await
        .unwrap();
    assert_eq!(r2_end.get::<_, i16>(0), 3);
    assert_eq!(r2_end.get::<_, i16>(1), 8);
    assert!(r2_end.get::<_, bool>(2));
    assert_eq!(r2_end.get::<_, String>(3), "REFUSED_BY_RUN_LIMIT");
}

#[tokio::test]
async fn release_renew_and_lease_expiry_pass_manage_claimed_attempts_without_ending_tasks() {
    let database = crate::test_support::installed_database().await;
    let _covered = seed_task_fixtures(&database).await;
    let client = database.client();

    let t_release = new_covered_task_id();
    let t_renew = new_covered_task_id();
    let t_expire = new_covered_task_id();
    let t_begun = new_covered_task_id();

    // Take 3 permits (for t_release, t_expire, t_begun).
    client
        .batch_execute(
            "UPDATE perennial.perennial_queue_permit_stripes SET free = free - 3 WHERE (pool_id = 1 AND stripe = 0) OR (pool_id = 2 AND stripe = 0);",
        )
        .await
        .unwrap();

    client
        .execute(
            "INSERT INTO perennial.perennial_attempt_queue (
                task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at,
                lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq,
                begun_at, stop_requested_at, deadline, route_id, worker_id,
                task_name_id, run_limit_id, priority, state, attempt, claims,
                origin, suspect_count, stop_cause, retention_class_id,
                queue_stripe, cluster_stripe
            ) VALUES
            ($1, NULL, NULL, perennial.perennial_now() - interval '10 seconds', NULL,
             perennial.perennial_now() + interval '30 seconds', perennial.perennial_now() - interval '5 seconds', NULL, 501, NULL,
             NULL, NULL, NULL, 1, 20, 1, NULL, 50, 2, 1, 1, 1, 0, NULL, 1, 0, 0),
            ($2, NULL, NULL, perennial.perennial_now() - interval '10 seconds', NULL,
             perennial.perennial_now() + interval '5 seconds', perennial.perennial_now() - interval '5 seconds', NULL, 502, NULL,
             NULL, NULL, NULL, 1, 20, 1, NULL, 50, 2, 1, 1, 1, 0, NULL, 1, NULL, NULL),
            ($3, NULL, NULL, perennial.perennial_now() - interval '10 seconds', NULL,
             perennial.perennial_now() - interval '1 second', perennial.perennial_now() - interval '5 seconds', NULL, 503, NULL,
             NULL, NULL, NULL, 1, 20, 1, NULL, 50, 2, 1, 1, 1, 0, NULL, 1, 0, 0),
            ($4, NULL, NULL, perennial.perennial_now() - interval '10 seconds', NULL,
             perennial.perennial_now() - interval '1 second', perennial.perennial_now() - interval '5 seconds', NULL, 504, NULL,
             perennial.perennial_now() - interval '4 seconds', NULL, NULL, 1, 20, 1, NULL, 50, 3, 1, 1, 1, 0, NULL, 1, 0, 0)",
            &[&t_release, &t_renew, &t_expire, &t_begun],
        )
        .await
        .unwrap();

    // 1. Release t_release with a 10s delay.
    let rel: String = client
        .query_one(
            "SELECT perennial.perennial_release_attempt($1, 20, 501::bigint, interval '10 seconds')",
            &[&t_release],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(rel, "RELEASED");

    // Releasing begun attempt t_begun with matching fence fails with SOURCE_STATE_CONFLICT.
    let rel_begun: String = client
        .query_one(
            "SELECT perennial.perennial_release_attempt($1, 20, 504::bigint, NULL)",
            &[&t_begun],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(rel_begun, "SOURCE_STATE_CONFLICT");

    // 2. Renew lease for [t_renew, t_begun]: only state=2 (t_renew) is renewed.
    let ids = vec![t_renew, t_begun];
    let gens = vec![502_i64, 504_i64];
    let renewed: i32 = client
        .query_one(
            "SELECT perennial.perennial_renew_attempt_leases(20, $1, $2, interval '60 seconds')",
            &[&ids, &gens],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(renewed, 1);

    // 3. Lease expiry pass returns ONLY t_expire (state 2, lease_until <= now); t_begun (state 3) untouched.
    let expired: i32 = client
        .query_one("SELECT perennial.perennial_lease_expiry_pass(100)", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(expired, 1);

    let expire_state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&t_expire],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(expire_state, 1);

    let begun_state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&t_begun],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(begun_state, 3);

    // Zero rows in perennial_task_run_ends — lease expiry NEVER ends a task run.
    let ends: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_run_ends",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(ends, 0);

    // 2 permits returned (t_release + t_expire), 1 still held by t_begun -> free = (3, 7).
    let permits: Vec<(i16, i32)> = client
        .query(
            "SELECT pool_id, free FROM perennial.perennial_queue_permit_stripes ORDER BY pool_id",
            &[],
        )
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(permits, vec![(1, 3), (2, 7)]);
}
