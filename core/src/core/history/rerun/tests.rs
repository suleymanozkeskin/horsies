use chrono::{DateTime, Duration, DurationRound, Utc};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::operations::{
    rerun_task_in_transaction, NotEligibleReason, RegisteredTaskCodes, RerunCommand,
    RerunEnqueuePolicy, RerunError, RerunOutcome,
};
use super::provenance::RERUN_FIELD_PROVENANCE;
use crate::broker::client_family::ClientFamily;
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::core_pool_for_test_url;
use crate::broker::terminalization::on_test_pool::terminalize;
use crate::broker::PostgresBroker;
use crate::core::config::EnqueueRetention;
use crate::core::history::identity::fingerprint::EnqueueCommandV1;
use crate::core::history::identity::keys::{ScopedIdempotencyKey, IDEMPOTENCY_SCOPE_VERSION};
use crate::core::history::identity::reservations::{claim_key_reservation, ReservationClaim};
use crate::core::history::periods::RetentionDays;
use crate::core::history::reads::detail::TaskAbsenceReason;
use crate::core::history::reads::publisher::StagedLoaderPublisher;
use crate::core::lifecycle::{TerminalizationCommand, TerminalizationOutcome, WorkerOwned};
use crate::core::{OperationalCode, TaskError, TaskResult, TaskStatus};
use crate::db::{
    CheckoutClass, IsolationLevel, ParameterType, RollbackOutcome, SqlScript, StatementFailure,
    TypedStatement,
};
use crate::test_support::history::register_period_class;
use crate::test_support::sql::{self, TestPool};
use crate::test_support::terminal_writes::{self, TerminalFailure};
use crate::worker::executor::protocol::TaskOrigin;

mod ports;

/// Drops the shape check of the rerun input columns, in a test transaction
/// that rolls back, so a row can hold a shape the check refuses.
static DROP_RERUN_INPUT_SHAPE: SqlScript = SqlScript::new(
    "drop_rerun_input_shape",
    "ALTER TABLE horsies_task_history
     DROP CONSTRAINT horsies_task_history_rerun_input_shape",
);

/// An INLINE input with a payload that does not decode, on each history row
/// of `$1`.
static STORE_CORRUPT_INLINE_INPUT: TypedStatement = TypedStatement::new(
    "store_corrupt_inline_input",
    "UPDATE horsies_task_history
     SET rerun_input_disposition = 'INLINE', rerun_input_version = 1,
         rerun_input_digest = decode(repeat('00', 32), 'hex'),
         rerun_input_inline = 'corrupt'::bytea
     WHERE task_id = ANY($1)",
    &[ParameterType::UuidArray],
);

/// An INLINE disposition with no envelope version on the history row `$1`,
/// with the digest `$2` and the payload `$3`.
static STORE_INCOMPLETE_INLINE_INPUT: TypedStatement = TypedStatement::new(
    "store_incomplete_inline_input",
    "UPDATE horsies_task_history
     SET rerun_input_disposition = 'INLINE', rerun_input_version = NULL,
         rerun_input_digest = $2, rerun_input_inline = $3
     WHERE task_id = $1",
    &[
        ParameterType::Uuid,
        ParameterType::Bytea,
        ParameterType::Bytea,
    ],
);

/// The record of a period-class leaf that retention removed: a detached and
/// dropped catalog row of `standard_30d` that ended a day ago.
static RECORD_REMOVED_LEAF: SqlScript = SqlScript::new(
    "record_removed_leaf",
    "INSERT INTO horsies_task_history_leaf_catalog (
         leaf_name, class_key, lower_bound_kind, lower_anchor, upper_anchor,
         index_schema_version, created_at, detached_at, dropped_at
     ) VALUES (
         'p8_removed_standard_30d_leaf', 'standard_30d', 'AT',
         date_trunc('day', NOW(), 'UTC') - interval '2 days',
         date_trunc('day', NOW(), 'UTC') - interval '1 day',
         1, NOW(), NOW(), NOW()
     )",
);

/// Drops the staged detail reader that the rerun source read calls.
static DROP_DETAIL_READER: SqlScript = SqlScript::new(
    "drop_detail_reader",
    "DROP FUNCTION horsies_task_detail_staged(uuid)",
);

/// Whether a test transaction rolled back and kept its connection.
fn rolled_back(outcome: &RollbackOutcome) -> bool {
    matches!(outcome, RollbackOutcome::RolledBack)
}

const WORKER: &str = "p8-rerun-worker";
const SOURCE_CLASS: &str = "forever";
const CURRENT_POLICY_CLASS: &str = "standard_14d";
/// A period class that no test registers.
const UNREGISTERED_CLASS: &str = "standard_1823d";
const PAYLOAD_INPUT: &str = "{\"k\":\"v\"}";
const PAYLOAD_OPTIONS: &str = "{\"timeout_ms\":5}";

/// The stored envelope of a raw result record, parsed for a comparison.
fn envelope_value(record: &crate::broker::RawResultRecord) -> Option<serde_json::Value> {
    record
        .raw_result
        .as_ref()
        .map(|text| serde_json::from_str(text.as_str()).expect("a stored envelope text is JSON"))
}

fn digest_hex(payload: &[u8]) -> String {
    Sha256::digest(payload)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[derive(Clone, Copy)]
enum TerminalSource {
    Failed,
    Cancelled,
    Expired,
    Completed,
}

fn policy(class_key: &str, retain: bool) -> RerunEnqueuePolicy {
    let retention = EnqueueRetention::from_class_key(class_key).unwrap();
    RerunEnqueuePolicy::new(retention, retain, Duration::hours(24)).unwrap()
}

fn terminal_result(kind: TerminalSource) -> String {
    match kind {
        TerminalSource::Completed => {
            serde_json::to_string(&TaskResult::Ok(serde_json::json!({"value": 7}))).unwrap()
        }
        TerminalSource::Failed | TerminalSource::Expired | TerminalSource::Cancelled => {
            serde_json::to_string(&TaskResult::<serde_json::Value>::Err(TaskError::built_in(
                OperationalCode::TaskException,
                "p8 terminal source",
            )))
            .unwrap()
        }
    }
}

async fn seed_source(
    pool: &TestPool,
    kind: TerminalSource,
    origin: TaskOrigin,
    rerun_root: Option<Uuid>,
) -> (Uuid, Option<Uuid>) {
    let task_id = Uuid::new_v4();
    let (status, worker, started_at, claimed_at, good_until) = match kind {
        TerminalSource::Failed | TerminalSource::Completed => (
            "RUNNING",
            Some(WORKER),
            Some(Utc::now()),
            Some(Utc::now()),
            None,
        ),
        TerminalSource::Cancelled => ("PENDING", None, None, None, None),
        TerminalSource::Expired => (
            "CLAIMED",
            Some(WORKER),
            None,
            Some(Utc::now()),
            Some(Utc::now() - Duration::minutes(1)),
        ),
    };
    sql::query(
        "INSERT INTO horsies_tasks (
             id, task_name, queue_name, priority, input, task_options, execution,
             status, sent_at, enqueued_at, started_at, claimed_at,
             claimed_by_worker_id, claim_expires_at, good_until, task_origin,
             worker_pid, worker_hostname, worker_process_name,
             retry_count, max_retries,
             command_fingerprint_version, command_fingerprint,
             retention_class_key, rerun_of_task_id,
             rerun_root_task_id, retain_rerun_input,
             created_at, updated_at
         ) VALUES (
             $1, 'p8.rerun', 'default', 50, $2, $3, 'ISOLATED',
             $4, NOW(), NOW(), $5, $6, $7,
             CASE WHEN $4 = 'CLAIMED' THEN NOW() + interval '1 hour' END, $8, $9,
             CASE WHEN $4 = 'RUNNING' THEN 81 END,
             CASE WHEN $4 = 'RUNNING' THEN 'p8-host' END,
             CASE WHEN $4 = 'RUNNING' THEN 'p8-process' END,
             0, 3, CASE WHEN $9 = 'GRAPH_NODE' THEN NULL ELSE 1 END,
             CASE WHEN $9 = 'GRAPH_NODE' THEN NULL ELSE $10 END, $11, $12, $13, TRUE,
             NOW(), NOW()
         )",
    )
    .bind(task_id)
    .bind(PAYLOAD_INPUT)
    .bind(PAYLOAD_OPTIONS)
    .bind(status)
    .bind(started_at)
    .bind(claimed_at)
    .bind(worker)
    .bind(good_until)
    .bind(origin.as_str())
    .bind(vec![9_u8; 32])
    .bind(SOURCE_CLASS)
    .bind(rerun_root.map(|_| Uuid::new_v4()))
    .bind(rerun_root)
    .execute(pool)
    .await
    .unwrap();

    let workflow_id = match origin {
        TaskOrigin::Plain => None,
        TaskOrigin::GraphNode => {
            let workflow_id = Uuid::new_v4();
            sql::query(
                "INSERT INTO horsies_runs (
                 id, name, status, on_error, definition_key, depth,
                 root_run_id, sent_at, created_at, started_at, updated_at, form, build_stage
             ) VALUES ($1, 'p8_rerun', 'ACTIVE', 'fail', $2, 0, $1,
                       NOW(), NOW(), NOW(), NOW(), 'GRAPH', 'BUILT')",
            )
            .bind(workflow_id)
            .bind(format!("test.p8.rerun.{workflow_id}"))
            .execute(pool)
            .await
            .unwrap();
            sql::query(
                "INSERT INTO horsies_graph_nodes (
                 downstream_child_graph, id, run_id, node_index, node_id, task_name, input,
                 queue_name, priority, dependencies,
                 allow_failed_dependencies, join_type, status, node_kind,
                 max_retries, execution, retention_class_key,
                 task_id, created_at
             ) VALUES ('NONE', $1, $2, 0, 'root', 'p8.rerun', $3, 'default',
                       50, '{}', 'NONE', 'all', 'RUNNING', 'TASK',
                       3, 'ISOLATED', 'forever', $4, NOW())",
            )
            .bind(Uuid::new_v4())
            .bind(workflow_id)
            .bind(PAYLOAD_INPUT)
            .bind(task_id)
            .execute(pool)
            .await
            .unwrap();
            Some(workflow_id)
        }
    };

    // The cancel and the expiry write no attempt row: the attempt they
    // archive is an earlier one. The failure and the success write the row of
    // their own attempt.
    match kind {
        TerminalSource::Cancelled | TerminalSource::Expired => {
            sql::query(
                "INSERT INTO horsies_task_attempts (
                     task_id, attempt, outcome, will_retry, started_at, finished_at,
                     error_code, error_message, failed_reason, worker_id,
                     worker_hostname, worker_pid, worker_process_name
                 ) VALUES ($1, 1, 'FAILED', FALSE, NOW() - interval '1 second', NOW(),
                           'P8', 'p8 attempt', 'p8 failure', $2, 'p8-host', 81,
                           'p8-process')",
            )
            .bind(task_id)
            .bind(WORKER)
            .execute(pool)
            .await
            .unwrap();
        }
        TerminalSource::Failed | TerminalSource::Completed => {}
    }

    let result_json = terminal_result(kind);
    let outcomes = match (kind, origin) {
        (TerminalSource::Failed, _) => terminal_writes::fail_running_task(
            pool,
            task_id,
            WORKER,
            &TerminalFailure::of_task(&result_json, Some("P8"), Some("p8 failure")),
        )
        .await
        .unwrap(),
        (TerminalSource::Cancelled, _) => terminal_writes::cancel_live_task(pool, task_id, false)
            .await
            .unwrap(),
        (TerminalSource::Expired, _) => terminalize(
            pool,
            &TerminalizationCommand::ExpireOwnedClaim {
                task_id,
                fence: WorkerOwned {
                    worker_id: WORKER.to_owned(),
                },
                result_json,
                error_code: "TASK_EXPIRED".to_owned(),
            },
        )
        .await
        .unwrap(),
        (TerminalSource::Completed, TaskOrigin::Plain) => {
            terminal_writes::complete_plain_task(pool, task_id, WORKER, &result_json)
                .await
                .unwrap()
        }
        (TerminalSource::Completed, TaskOrigin::GraphNode) => {
            terminal_writes::complete_workflow_task(pool, task_id, WORKER, &result_json)
                .await
                .unwrap()
        }
    };
    assert!(matches!(
        outcomes.as_slice(),
        [TerminalizationOutcome::Applied { .. }]
    ));
    (task_id, workflow_id)
}

async fn cleanup(pool: &TestPool, task_ids: &[Uuid], workflow_ids: &[Uuid]) {
    sql::query("DELETE FROM horsies_run_phase2_pending WHERE task_id = ANY($1)")
        .bind(task_ids)
        .execute(pool)
        .await
        .ok();
    sql::query("DELETE FROM horsies_key_reservations WHERE task_id = ANY($1)")
        .bind(task_ids)
        .execute(pool)
        .await
        .ok();
    // The attempt rows first: their foreign key refuses the task delete.
    sql::query("DELETE FROM horsies_task_attempts WHERE task_id = ANY($1)")
        .bind(task_ids)
        .execute(pool)
        .await
        .ok();
    sql::query("DELETE FROM horsies_tasks WHERE id = ANY($1)")
        .bind(task_ids)
        .execute(pool)
        .await
        .ok();
    sql::query("DELETE FROM horsies_task_history WHERE task_id = ANY($1)")
        .bind(task_ids)
        .execute(pool)
        .await
        .ok();
    sql::query("DELETE FROM horsies_graph_nodes WHERE run_id = ANY($1)")
        .bind(workflow_ids)
        .execute(pool)
        .await
        .ok();
    sql::query("DELETE FROM horsies_runs WHERE id = ANY($1)")
        .bind(workflow_ids)
        .execute(pool)
        .await
        .ok();
}

#[tokio::test]
async fn failed_cancelled_and_expired_sources_enqueue_fresh_lineage() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let mut registration = pool.acquire().await.unwrap();
    let _registered = register_period_class(
        &mut registration,
        RetentionDays::parse_period(Duration::days(14)).unwrap(),
    )
    .await;
    drop(registration);
    let deadline = (Utc::now() + Duration::hours(2))
        .duration_trunc(Duration::microseconds(1))
        .expect("truncate PostgreSQL timestamp expectation to microseconds");
    let mut ids = Vec::new();
    for (index, kind) in [
        TerminalSource::Failed,
        TerminalSource::Cancelled,
        TerminalSource::Expired,
    ]
    .into_iter()
    .enumerate()
    {
        let target_class = if index == 0 {
            CURRENT_POLICY_CLASS
        } else {
            SOURCE_CLASS
        };
        let retain_rerun_input = index != 2;
        let (source, _) = seed_source(&pool, kind, TaskOrigin::Plain, None).await;
        let before: serde_json::Value =
            sql::query_scalar("SELECT to_jsonb(h) FROM horsies_task_history h WHERE task_id = $1")
                .bind(source)
                .fetch_one(&pool)
                .await
                .unwrap();
        let outcome = broker
            .rerun_task(
                RerunCommand::new(source, Some(deadline), None),
                policy(target_class, retain_rerun_input),
                &RegisteredTaskCodes::NONE,
            )
            .await
            .unwrap();
        let RerunOutcome::Enqueued {
            new_task_id,
            source_task_id,
            rerun_root_task_id,
        } = outcome
        else {
            panic!("expected enqueue");
        };
        assert_eq!(source_task_id, source);
        assert_eq!(rerun_root_task_id, source);
        assert_ne!(new_task_id, source);
        assert_eq!(new_task_id.get_version_num(), 7);
        let row = sql::query(
            "SELECT task_name, queue_name, priority, input, task_options, execution,
                    status, retry_count, max_retries, good_until,
                    retention_class_key, rerun_of_task_id, rerun_root_task_id,
                    retain_rerun_input, command_fingerprint, claimed_at,
                    claimed_by_worker_id, claim_expires_at, next_retry_at,
                    started_at, finalizing_at, finalizing_by_worker_id, worker_pid,
                    worker_hostname, worker_process_name
             FROM horsies_tasks WHERE id = $1",
        )
        .bind(new_task_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(row.get::<_, String>("task_name"), "p8.rerun");
        assert_eq!(row.get::<_, String>("queue_name"), "default");
        assert_eq!(row.get::<_, i32>("priority"), 50);
        assert_eq!(row.get::<_, String>("input"), PAYLOAD_INPUT);
        assert_eq!(row.get::<_, String>("task_options"), PAYLOAD_OPTIONS);
        assert_eq!(row.get::<_, String>("execution"), "ISOLATED");
        assert_eq!(row.get::<_, String>("status"), "PENDING");
        assert_eq!(row.get::<_, i32>("retry_count"), 0);
        assert_eq!(row.get::<_, i32>("max_retries"), 3);
        assert_eq!(row.get::<_, DateTime<Utc>>("good_until"), deadline);
        assert_eq!(row.get::<_, String>("retention_class_key"), target_class);
        assert_eq!(row.get::<_, Uuid>("rerun_of_task_id"), source);
        assert_eq!(row.get::<_, Uuid>("rerun_root_task_id"), source);
        assert_eq!(row.get::<_, bool>("retain_rerun_input"), retain_rerun_input);
        let expected_fingerprint = EnqueueCommandV1::new(
            "p8.rerun",
            "default",
            50,
            None,
            Some(PAYLOAD_INPUT.to_owned()),
            Some(deadline),
            None,
            Some(PAYLOAD_OPTIONS.to_owned()),
            target_class,
            retain_rerun_input,
            Some(source),
            Some(source),
        )
        .unwrap()
        .fingerprint()
        .unwrap();
        assert_eq!(
            row.get::<_, Vec<u8>>("command_fingerprint"),
            expected_fingerprint
        );
        for field in [
            "claimed_at",
            "claim_expires_at",
            "next_retry_at",
            "started_at",
            "finalizing_at",
        ] {
            assert!(
                row.get::<_, Option<DateTime<Utc>>>(field).is_none(),
                "{field}"
            );
        }
        for field in [
            "claimed_by_worker_id",
            "finalizing_by_worker_id",
            "worker_hostname",
            "worker_process_name",
        ] {
            assert!(row.get::<_, Option<String>>(field).is_none(), "{field}");
        }
        assert!(row.get::<_, Option<i32>>("worker_pid").is_none());
        let after: serde_json::Value =
            sql::query_scalar("SELECT to_jsonb(h) FROM horsies_task_history h WHERE task_id = $1")
                .bind(source)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(after, before, "rerun must not mutate the source record");
        ids.extend([source, new_task_id]);
    }
    cleanup(&pool, &ids, &[]).await;
}

#[tokio::test]
async fn root_lineage_is_preserved_across_multiple_reruns() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let original = Uuid::new_v4();
    let (source, _) = seed_source(
        &pool,
        TerminalSource::Failed,
        TaskOrigin::Plain,
        Some(original),
    )
    .await;
    let outcome = broker
        .rerun_task(
            RerunCommand::new(source, None, None),
            policy(SOURCE_CLASS, true),
            &RegisteredTaskCodes::NONE,
        )
        .await
        .unwrap();
    let RerunOutcome::Enqueued {
        new_task_id,
        rerun_root_task_id,
        ..
    } = outcome
    else {
        panic!("expected enqueue");
    };
    assert_eq!(rerun_root_task_id, original);
    cleanup(&pool, &[source, new_task_id], &[]).await;
}

#[tokio::test]
async fn python_float_exponent_bytes_drive_rerun_input_and_fingerprint() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    let python_payload = br#"{"input":{"v":1e-06},"options":{"nested":[1e+20,0.0001,-0.0]}}"#;
    assert_eq!(
        digest_hex(python_payload),
        "b1f1429240dc21f6584df5cd92073ea0b620826459b8b2624cd54f7bb74b6a4e"
    );
    sql::query(
        "UPDATE horsies_task_history
         SET rerun_input_inline = $2, rerun_input_digest = sha256($2)
         WHERE task_id = $1",
    )
    .bind(source)
    .bind(python_payload.as_slice())
    .execute(&pool)
    .await
    .unwrap();

    let outcome = broker
        .rerun_task(
            RerunCommand::new(source, None, None),
            policy(SOURCE_CLASS, true),
            &RegisteredTaskCodes::NONE,
        )
        .await
        .unwrap();
    let RerunOutcome::Enqueued { new_task_id, .. } = outcome else {
        panic!("expected enqueue");
    };
    let row = sql::query(
        "SELECT input, task_options, command_fingerprint
         FROM horsies_tasks WHERE id = $1",
    )
    .bind(new_task_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row.get::<_, String>("input"), r#"{"v":1e-06}"#);
    assert_eq!(
        row.get::<_, String>("task_options"),
        r#"{"nested":[1e+20,0.0001,-0.0]}"#
    );
    let expected_fingerprint = EnqueueCommandV1::new(
        "p8.rerun",
        "default",
        50,
        None,
        Some(r#"{"v":1e-06}"#.to_owned()),
        None,
        None,
        Some(r#"{"nested":[1e+20,0.0001,-0.0]}"#.to_owned()),
        SOURCE_CLASS,
        true,
        Some(source),
        Some(source),
    )
    .unwrap()
    .fingerprint()
    .unwrap();
    assert_eq!(
        row.get::<_, Vec<u8>>("command_fingerprint"),
        expected_fingerprint
    );
    cleanup(&pool, &[source, new_task_id], &[]).await;
}

#[tokio::test]
async fn eligibility_live_absence_and_purged_floor_are_typed_before_input() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (completed, _) =
        seed_source(&pool, TerminalSource::Completed, TaskOrigin::Plain, None).await;
    let (workflow_task, workflow_id) =
        seed_source(&pool, TerminalSource::Failed, TaskOrigin::GraphNode, None).await;
    let core = core_pool_for_test_url(pool.url());
    let mut connection = core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut corrupt_eligibility = connection
        .begin(
            IsolationLevel::ServerDefault,
            crate::test_support::test_deadline(),
        )
        .await
        .unwrap();
    // The baseline keeps the eligibility rule (no INLINE input on a completed
    // or workflow row) in the shape check (0001_tables.sql,
    // horsies_task_history_rerun_input_shape).
    corrupt_eligibility
        .run_script(
            &DROP_RERUN_INPUT_SHAPE,
            crate::test_support::test_deadline(),
        )
        .await
        .unwrap();
    let corrupted = vec![completed, workflow_task];
    corrupt_eligibility
        .execute(
            &STORE_CORRUPT_INLINE_INPUT.bind().value(&corrupted).finish(),
            crate::test_support::test_deadline(),
        )
        .await
        .unwrap();
    assert_eq!(
        rerun_task_in_transaction(
            &mut corrupt_eligibility,
            crate::test_support::test_deadline(),
            StatementLog::Off,
            &RerunCommand::new(completed, None, None),
            &policy(SOURCE_CLASS, true),
            &RegisteredTaskCodes::NONE,
            ClientFamily::Rust,
        )
        .await
        .unwrap(),
        RerunOutcome::NotEligible {
            source_task_id: completed,
            reason: NotEligibleReason::CompletedSource,
        }
    );
    assert_eq!(
        rerun_task_in_transaction(
            &mut corrupt_eligibility,
            crate::test_support::test_deadline(),
            StatementLog::Off,
            &RerunCommand::new(workflow_task, None, None),
            &policy(SOURCE_CLASS, true),
            &RegisteredTaskCodes::NONE,
            ClientFamily::Rust,
        )
        .await
        .unwrap(),
        RerunOutcome::NotEligible {
            source_task_id: workflow_task,
            reason: NotEligibleReason::NotAPlainTask,
        }
    );
    let deadline = crate::test_support::test_deadline();
    assert!(rolled_back(&corrupt_eligibility.rollback(deadline).await));
    let live = Uuid::new_v4();
    sql::query(
        "INSERT INTO horsies_tasks (
            id, task_name, queue_name, priority, input, status, sent_at, enqueued_at,
            retry_count, max_retries, command_fingerprint_version, command_fingerprint,
            retention_class_key, retain_rerun_input, created_at, updated_at, execution,
            task_origin
        ) VALUES (
            $1, 'p8.live', 'default', 50, 'null', 'PENDING', NOW(), NOW(), 0, 0, 1, $2,
            'forever', FALSE, NOW(), NOW(), 'ISOLATED', 'PLAIN'
        )",
    )
    .bind(live)
    .bind(vec![4_u8; 32])
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        broker
            .rerun_task(
                RerunCommand::new(live, None, None),
                policy(SOURCE_CLASS, true),
                &RegisteredTaskCodes::NONE,
            )
            .await
            .unwrap(),
        RerunOutcome::SourceLive {
            source_task_id: live
        }
    );
    let live_snapshot = broker
        .get_raw_result_record(live, Some(std::time::Duration::ZERO))
        .await
        .unwrap()
        .expect_found();
    assert_eq!(live_snapshot.task_id, live);
    assert_eq!(live_snapshot.task_name, "p8.live");
    assert_eq!(live_snapshot.status, TaskStatus::Pending);
    assert!(live_snapshot.raw_result.is_none());
    // The worker identity columns are NOT NULL in the baseline attempt
    // table.
    sql::query(
        "INSERT INTO horsies_task_attempts (
             task_id, attempt, outcome, will_retry, started_at, finished_at,
             worker_id, worker_hostname, worker_pid, worker_process_name
         ) VALUES ($1, 1, 'WORKER_FAILURE', TRUE,
                   NOW() - interval '1 second', NOW(),
                   $2, 'rerun-test-host', 4242, 'rerun-test-process')",
    )
    .bind(live)
    .bind(WORKER)
    .execute(&pool)
    .await
    .unwrap();
    let live_info = broker
        .get_task_info_with_attempts(live, false, false, true)
        .await
        .unwrap()
        .expect_found();
    assert_eq!(live_info.task_id, live);
    assert_eq!(live_info.status, TaskStatus::Pending);
    assert_eq!(
        live_info.execution,
        crate::core::ExecutionClass::Live(crate::core::Execution::Isolated)
    );
    let live_attempts = live_info.attempts.unwrap();
    assert_eq!(live_attempts.len(), 1);
    assert_eq!(
        live_attempts[0].outcome,
        crate::TaskAttemptOutcome::WorkerFailure
    );

    // A live row stores no result (0001_tables.sql): the stored result of a
    // terminal task is in history. A stored result that is not a task result
    // is INVALID_JSON_PAYLOAD.
    let non_object = b"[]".to_vec();
    sql::query(
        "UPDATE horsies_task_history
         SET result_payload = $2, result_digest = sha256($2)
         WHERE task_id = $1",
    )
    .bind(completed)
    .bind(&non_object)
    .execute(&pool)
    .await
    .unwrap();
    let history_error = broker
        .get_task_info(completed, true, false)
        .await
        .unwrap_err();
    assert_eq!(
        history_error.code(),
        crate::DatabaseErrorCode::InvalidJsonPayload
    );
    let absent = Uuid::new_v4();
    assert!(matches!(
        broker
            .rerun_task(
                RerunCommand::new(absent, None, None),
                policy(SOURCE_CLASS, true),
                &RegisteredTaskCodes::NONE,
            )
            .await
            .unwrap(),
        RerunOutcome::SourceAbsent {
            source_task_id: task_id,
            reason: TaskAbsenceReason::NotClassified,
        } if task_id == absent
    ));

    let old_birth = Utc::now() - Duration::days(3650);
    let milliseconds = old_birth.timestamp_millis() as u128;
    let raw = (milliseconds << 80) | (0x7_u128 << 76) | (0b10_u128 << 62) | 1;
    let old_absent = Uuid::from_u128(raw);
    // Retention removed a period-class leaf that ended after the id's birth:
    // the record of that removal is a detached catalog row.
    let mut transaction = connection
        .begin(
            IsolationLevel::ServerDefault,
            crate::test_support::test_deadline(),
        )
        .await
        .unwrap();
    transaction
        .run_script(&RECORD_REMOVED_LEAF, crate::test_support::test_deadline())
        .await
        .unwrap();
    let outcome = rerun_task_in_transaction(
        &mut transaction,
        crate::test_support::test_deadline(),
        StatementLog::Off,
        &RerunCommand::new(old_absent, None, None),
        &policy(SOURCE_CLASS, true),
        &RegisteredTaskCodes::NONE,
        ClientFamily::Rust,
    )
    .await
    .unwrap();
    assert_eq!(
        outcome,
        RerunOutcome::SourceAbsent {
            source_task_id: old_absent,
            reason: TaskAbsenceReason::PredatesRetainedHistory,
        }
    );
    let deadline = crate::test_support::test_deadline();
    assert!(rolled_back(&transaction.rollback(deadline).await));
    drop(connection);
    core.close();

    cleanup(
        &pool,
        &[completed, workflow_task, live],
        &workflow_id.into_iter().collect::<Vec<_>>(),
    )
    .await;
}

/// A history row of an origin that the history CHECK admits and that is not
/// `PLAIN` belongs to a run: its rerun answers not eligible with
/// `NOT_A_PLAIN_TASK`, as a graph node row does, and writes no task. The
/// core writes no row of this origin yet, so the seed moves a graph node
/// task to history and gives the row `origin`; its run link stays set, as
/// the history CHECK asks.
async fn a_history_row_of_origin_answers_not_a_plain_task(origin: &str) {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (source, workflow_id) =
        seed_source(&pool, TerminalSource::Failed, TaskOrigin::GraphNode, None).await;
    sql::query("UPDATE horsies_task_history SET task_origin = $2 WHERE task_id = $1")
        .bind(source)
        .bind(origin)
        .execute(&pool)
        .await
        .unwrap();

    assert_eq!(
        broker
            .rerun_task(
                RerunCommand::new(source, None, None),
                policy(SOURCE_CLASS, true),
                &RegisteredTaskCodes::NONE,
            )
            .await
            .unwrap(),
        RerunOutcome::NotEligible {
            source_task_id: source,
            reason: NotEligibleReason::NotAPlainTask,
        }
    );
    let written: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies_tasks WHERE rerun_of_task_id = $1")
            .bind(source)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(written, 0);
    cleanup(
        &pool,
        &[source],
        &workflow_id.into_iter().collect::<Vec<_>>(),
    )
    .await;
}

#[tokio::test]
async fn a_history_row_of_a_run_action_answers_not_a_plain_task() {
    a_history_row_of_origin_answers_not_a_plain_task("RUN_ACTION").await;
}

#[tokio::test]
async fn a_history_row_of_a_run_reaction_answers_not_a_plain_task() {
    a_history_row_of_origin_answers_not_a_plain_task("RUN_REACTION").await;
}

#[tokio::test]
async fn a_history_row_of_a_queued_step_answers_not_a_plain_task() {
    a_history_row_of_origin_answers_not_a_plain_task("QUEUED_STEP").await;
}

#[tokio::test]
async fn non_inline_and_corrupt_input_shapes_fail_without_writes() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    for disposition in ["DECLINED_BY_POLICY", "OVER_BOUND", "NEVER_ELIGIBLE"] {
        sql::query(
            "UPDATE horsies_task_history
             SET rerun_input_disposition = $2,
                 rerun_input_version = NULL,
                 rerun_input_digest = NULL,
                 rerun_input_inline = NULL
             WHERE task_id = $1",
        )
        .bind(source)
        .bind(disposition)
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(
            broker
                .rerun_task(
                    RerunCommand::new(source, None, None),
                    policy(SOURCE_CLASS, true),
                    &RegisteredTaskCodes::NONE,
                )
                .await
                .unwrap(),
            RerunOutcome::InputUnavailable {
                source_task_id: source,
                disposition: disposition.to_owned(),
            }
        );
    }

    let valid_payload =
        format!("{{\"input\":{PAYLOAD_INPUT},\"options\":{PAYLOAD_OPTIONS}}}").into_bytes();
    let valid_digest = Sha256::digest(&valid_payload).to_vec();

    let core = core_pool_for_test_url(pool.url());
    let mut connection = core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut incomplete = connection
        .begin(
            IsolationLevel::ServerDefault,
            crate::test_support::test_deadline(),
        )
        .await
        .unwrap();
    incomplete
        .run_script(
            &DROP_RERUN_INPUT_SHAPE,
            crate::test_support::test_deadline(),
        )
        .await
        .unwrap();
    incomplete
        .execute(
            &STORE_INCOMPLETE_INLINE_INPUT
                .bind()
                .value(&source)
                .value(&valid_digest)
                .value(&valid_payload)
                .finish(),
            crate::test_support::test_deadline(),
        )
        .await
        .unwrap();
    assert!(matches!(
        rerun_task_in_transaction(
            &mut incomplete,
            crate::test_support::test_deadline(),
            StatementLog::Off,
            &RerunCommand::new(source, None, None),
            &policy(SOURCE_CLASS, true),
            &RegisteredTaskCodes::NONE,
            ClientFamily::Rust,
        )
        .await
        .unwrap(),
        RerunOutcome::InputCorrupt { source_task_id: task_id, ref detail }
            if task_id == source && detail.contains("incomplete")
    ));
    let deadline = crate::test_support::test_deadline();
    assert!(rolled_back(&incomplete.rollback(deadline).await));
    drop(connection);
    core.close();

    sql::query(
        "UPDATE horsies_task_history
         SET rerun_input_disposition = 'INLINE', rerun_input_version = 2,
             rerun_input_digest = $2, rerun_input_inline = $3
         WHERE task_id = $1",
    )
    .bind(source)
    .bind(&valid_digest)
    .bind(&valid_payload)
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        broker
            .rerun_task(
                RerunCommand::new(source, None, None),
                policy(SOURCE_CLASS, true),
                &RegisteredTaskCodes::NONE,
            )
            .await
            .unwrap(),
        RerunOutcome::InputCorrupt { source_task_id: task_id, ref detail }
            if task_id == source && detail.contains("version 2")
    ));

    for payload in [b"not-json".to_vec(), br#"{"args":[],"kwargs":{}}"#.to_vec()] {
        let digest = Sha256::digest(&payload).to_vec();
        sql::query(
            "UPDATE horsies_task_history
             SET rerun_input_disposition = 'INLINE', rerun_input_version = 1,
                 rerun_input_digest = $2, rerun_input_inline = $3
             WHERE task_id = $1",
        )
        .bind(source)
        .bind(digest)
        .bind(payload)
        .execute(&pool)
        .await
        .unwrap();
        assert!(matches!(
            broker
                .rerun_task(
                    RerunCommand::new(source, None, None),
                    policy(SOURCE_CLASS, true),
                    &RegisteredTaskCodes::NONE,
                )
                .await
                .unwrap(),
            RerunOutcome::InputCorrupt { source_task_id: task_id, .. } if task_id == source
        ));
    }
    sql::query(
        "UPDATE horsies_task_history SET rerun_input_inline = 'tampered'::bytea
         WHERE task_id = $1",
    )
    .bind(source)
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        broker
            .rerun_task(
                RerunCommand::new(source, None, None),
                policy(SOURCE_CLASS, true),
                &RegisteredTaskCodes::NONE,
            )
            .await
            .unwrap(),
        RerunOutcome::InputCorrupt { source_task_id: task_id, ref detail }
            if task_id == source && detail.contains("digest")
    ));
    let new_count: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies_tasks WHERE rerun_of_task_id = $1")
            .bind(source)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(new_count, 0);
    cleanup(&pool, &[source], &[]).await;
}

/// Store a valid version-1 inline envelope with `options_json` as the source's
/// rerun input.
async fn store_inline_input(pool: &TestPool, source: Uuid, options_json: &str) {
    let payload = format!("{{\"input\":{PAYLOAD_INPUT},\"options\":{options_json}}}").into_bytes();
    let digest = Sha256::digest(&payload).to_vec();
    sql::query(
        "UPDATE horsies_task_history
         SET rerun_input_disposition = 'INLINE', rerun_input_version = 1,
             rerun_input_digest = $2, rerun_input_inline = $3
         WHERE task_id = $1",
    )
    .bind(source)
    .bind(digest)
    .bind(payload)
    .execute(pool)
    .await
    .unwrap();
}

async fn rerun_count(pool: &TestPool, source: Uuid) -> i64 {
    sql::query_scalar("SELECT count(*) FROM horsies_tasks WHERE rerun_of_task_id = $1")
        .bind(source)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn an_unknown_stored_status_is_source_corrupt() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    sql::query("UPDATE horsies_task_history SET status = 'BOGUS' WHERE task_id = $1")
        .bind(source)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        broker
            .rerun_task(
                RerunCommand::new(source, None, None),
                policy(SOURCE_CLASS, true),
                &RegisteredTaskCodes::NONE,
            )
            .await
            .unwrap(),
        RerunOutcome::SourceCorrupt { source_task_id: task_id, ref detail }
            if task_id == source && detail.contains("BOGUS")
    ));
    assert_eq!(rerun_count(&pool, source).await, 0);
    cleanup(&pool, &[source], &[]).await;
}

#[tokio::test]
async fn a_rerun_keeps_the_execution_class_of_the_request() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    store_inline_input(&pool, source, "{\"execution\":\"SHARED_THREAD\"}").await;
    let RerunOutcome::Enqueued { new_task_id, .. } = broker
        .rerun_task(
            RerunCommand::new(source, None, None),
            policy(SOURCE_CLASS, true),
            &RegisteredTaskCodes::NONE,
        )
        .await
        .unwrap()
    else {
        panic!("a source with a stored execution class must enqueue");
    };
    let execution: String = sql::query_scalar("SELECT execution FROM horsies_tasks WHERE id = $1")
        .bind(new_task_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(execution, "SHARED_THREAD");
    cleanup(&pool, &[source, new_task_id], &[]).await;
}

#[tokio::test]
async fn an_invalid_stored_execution_is_input_corrupt() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    store_inline_input(&pool, source, "{\"execution\":\"PARALLEL\"}").await;
    assert!(matches!(
        broker
            .rerun_task(
                RerunCommand::new(source, None, None),
                policy(SOURCE_CLASS, true),
                &RegisteredTaskCodes::NONE,
            )
            .await
            .unwrap(),
        RerunOutcome::InputCorrupt { source_task_id: task_id, ref detail }
            if task_id == source && detail.starts_with("stored task options: ")
    ));
    assert_eq!(rerun_count(&pool, source).await, 0);
    cleanup(&pool, &[source], &[]).await;
}

/// The stored retry list of the source is checked against the codes of the
/// calling app through the broker's own transaction: a custom code of a
/// task that the app does not register is `TaskNotRegistered`, a custom code
/// that the task does not declare is `RetryCodeNotDeclared`, and neither
/// writes a task; a declared code reruns.
#[tokio::test]
async fn a_stored_custom_retry_code_is_checked_against_the_calling_app() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    let stored_options = "{\"retry_policy\":{\"max_retries\":1,\"intervals_seconds\":[1],\
                          \"backoff_strategy\":\"fixed\",\"jitter\":true,\
                          \"retry_for\":[\"WORKER_CRASHED\",\"TRANSIENT\"]}}";
    store_inline_input(&pool, source, stored_options).await;
    let codes_declaring = |custom: &[&str]| {
        let declared = crate::core::task::DeclaredErrorCodes::parse(custom).unwrap();
        RegisteredTaskCodes::new(std::collections::BTreeMap::from([(
            "p8.rerun".to_owned(),
            declared,
        )]))
    };
    let rerun = |codes: RegisteredTaskCodes| {
        let broker = &broker;
        async move {
            broker
                .rerun_task(
                    RerunCommand::new(source, None, None),
                    policy(SOURCE_CLASS, true),
                    &codes,
                )
                .await
        }
    };

    assert!(matches!(
        rerun(RegisteredTaskCodes::NONE).await,
        Err(RerunError::TaskNotRegistered { ref task_name }) if task_name == "p8.rerun"
    ));
    assert!(matches!(
        rerun(codes_declaring(&["RATE_LIMITED"])).await,
        Err(RerunError::RetryCodeNotDeclared { ref task_name, ref retry_code })
            if task_name == "p8.rerun" && retry_code == "TRANSIENT"
    ));
    assert_eq!(rerun_count(&pool, source).await, 0);

    let RerunOutcome::Enqueued { new_task_id, .. } =
        rerun(codes_declaring(&["TRANSIENT"])).await.unwrap()
    else {
        panic!("a declared custom retry code must rerun");
    };
    cleanup(&pool, &[source, new_task_id], &[]).await;
}

/// A rerun of a stored request of a shared class with no `timeout_ms`
/// writes the new task with the stored options as before: only a new send
/// refuses such options. The worker refuses the run.
#[tokio::test]
async fn a_rerun_of_a_stored_shared_request_without_a_timeout_is_enqueued() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    let stored_options = "{\"execution\":\"SHARED_ASYNC\",\"cancel_grace_ms\":1000}";
    store_inline_input(&pool, source, stored_options).await;
    let RerunOutcome::Enqueued { new_task_id, .. } = broker
        .rerun_task(
            RerunCommand::new(source, None, None),
            policy(SOURCE_CLASS, true),
            &RegisteredTaskCodes::NONE,
        )
        .await
        .unwrap()
    else {
        panic!("a stored shared request without a timeout must enqueue");
    };
    let (execution, task_options): (String, Option<String>) =
        sql::query_as("SELECT execution, task_options FROM horsies_tasks WHERE id = $1")
            .bind(new_task_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(execution, "SHARED_ASYNC");
    assert_eq!(task_options.as_deref(), Some(stored_options));
    cleanup(&pool, &[source, new_task_id], &[]).await;
}

#[tokio::test]
async fn keyed_replay_and_source_owned_key_conflict_are_exact() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    let command = || RerunCommand::new(source, None, Some("p8-replay".to_owned()));
    let first = broker
        .rerun_task(
            command(),
            policy(SOURCE_CLASS, true),
            &RegisteredTaskCodes::NONE,
        )
        .await
        .unwrap();
    let RerunOutcome::Enqueued { new_task_id, .. } = first else {
        panic!("expected keyed enqueue");
    };
    assert_eq!(
        broker
            .rerun_task(
                command(),
                policy(SOURCE_CLASS, true),
                &RegisteredTaskCodes::NONE
            )
            .await
            .unwrap(),
        RerunOutcome::KeyReplay {
            existing_task_id: new_task_id,
        }
    );
    let count: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies_tasks WHERE rerun_of_task_id = $1")
            .bind(source)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(count, 1);

    let (conflict_source, _) =
        seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    let scoped = ScopedIdempotencyKey::new("p8.rerun", "p8-source-key").unwrap();
    let mut connection = pool.acquire().await.unwrap();
    let claim = claim_key_reservation(
        &mut connection,
        &scoped.digest(),
        IDEMPOTENCY_SCOPE_VERSION,
        86_400_000_000,
        1,
        &EnqueueCommandV1::new(
            "p8.rerun",
            "default",
            50,
            None,
            Some(PAYLOAD_INPUT.to_owned()),
            None,
            None,
            Some(PAYLOAD_OPTIONS.to_owned()),
            SOURCE_CLASS,
            true,
            None,
            None,
        )
        .unwrap()
        .fingerprint()
        .unwrap(),
        conflict_source,
    )
    .await
    .unwrap();
    assert!(matches!(claim, ReservationClaim::Applied { .. }));
    drop(connection);
    assert_eq!(
        broker
            .rerun_task(
                RerunCommand::new(conflict_source, None, Some("p8-source-key".to_owned())),
                policy(SOURCE_CLASS, true),
                &RegisteredTaskCodes::NONE,
            )
            .await
            .unwrap(),
        RerunOutcome::KeyConflict {
            source_task_id: conflict_source,
            owner_task_id: conflict_source,
        }
    );
    cleanup(&pool, &[source, new_task_id, conflict_source], &[]).await;
}

#[tokio::test]
async fn broker_rolls_back_an_applied_reservation_when_the_live_insert_fails() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    let idempotency_key = "p8-post-claim-insert-failure";
    let key_digest = ScopedIdempotencyKey::new("p8.rerun", idempotency_key)
        .unwrap()
        .digest();

    sql::query(
        "CREATE OR REPLACE FUNCTION horsies_p8_reject_rerun_insert()
         RETURNS trigger LANGUAGE plpgsql AS $function$
         BEGIN
             RAISE EXCEPTION 'p8 injected post-reservation insert failure';
         END
         $function$",
    )
    .execute(&pool)
    .await
    .unwrap();
    sql::query(
        "CREATE TRIGGER horsies_p8_reject_rerun_insert_trigger
         BEFORE INSERT ON horsies_tasks
         FOR EACH ROW
         WHEN (NEW.rerun_of_task_id IS NOT NULL
               AND NEW.idempotency_key_digest IS NOT NULL)
         EXECUTE FUNCTION horsies_p8_reject_rerun_insert()",
    )
    .execute(&pool)
    .await
    .unwrap();

    let error = broker
        .rerun_task(
            RerunCommand::new(source, None, Some(idempotency_key.to_owned())),
            policy(SOURCE_CLASS, true),
            &RegisteredTaskCodes::NONE,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            RerunError::Statement(StatementFailure::StatementRefused { .. })
        ),
        "{error:?}"
    );

    sql::query("DROP TRIGGER horsies_p8_reject_rerun_insert_trigger ON horsies_tasks")
        .execute(&pool)
        .await
        .unwrap();
    sql::query("DROP FUNCTION horsies_p8_reject_rerun_insert()")
        .execute(&pool)
        .await
        .unwrap();

    let reservation_count: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies_key_reservations
             WHERE idempotency_key_digest = $1",
    )
    .bind(key_digest.as_slice())
    .fetch_one(&pool)
    .await
    .unwrap();
    let row_count: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies_tasks WHERE rerun_of_task_id = $1")
            .bind(source)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!((reservation_count, row_count), (0, 0));
    cleanup(&pool, &[source], &[]).await;
}

#[tokio::test]
async fn unregistered_class_refuses_before_source_or_reservation_writes() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    let before: (i64, i64) = sql::query_as(
        "SELECT (SELECT count(*) FROM horsies_tasks),
                (SELECT count(*) FROM horsies_key_reservations)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let error = broker
        .rerun_task(
            RerunCommand::new(source, None, Some("must-not-claim".to_owned())),
            policy(UNREGISTERED_CLASS, true),
            &RegisteredTaskCodes::NONE,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, RerunError::UnknownRetentionClass(ref key) if key == UNREGISTERED_CLASS)
    );
    let after: (i64, i64) = sql::query_as(
        "SELECT (SELECT count(*) FROM horsies_tasks),
                (SELECT count(*) FROM horsies_key_reservations)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(after, before);
    // The class check and the detail read are one statement, which calls the
    // published detail reader (Python `read_rerun_source`): a missing reader
    // is the server's `42883` for the whole read, whatever the class.
    let core = core_pool_for_test_url(pool.url());
    let mut connection = core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut missing_reader = connection
        .begin(
            IsolationLevel::ServerDefault,
            crate::test_support::test_deadline(),
        )
        .await
        .unwrap();
    missing_reader
        .run_script(&DROP_DETAIL_READER, crate::test_support::test_deadline())
        .await
        .unwrap();
    let error = rerun_task_in_transaction(
        &mut missing_reader,
        crate::test_support::test_deadline(),
        StatementLog::Off,
        &RerunCommand::new(source, None, None),
        &policy(UNREGISTERED_CLASS, true),
        &RegisteredTaskCodes::NONE,
        ClientFamily::Rust,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            RerunError::Statement(StatementFailure::StatementRefused { ref cause, .. })
                if cause.server_error().code().code() == "42883"
        ),
        "{error:?}"
    );
    let deadline = crate::test_support::test_deadline();
    assert!(rolled_back(&missing_reader.rollback(deadline).await));
    drop(connection);
    core.close();
    cleanup(&pool, &[source], &[]).await;
}

#[tokio::test]
async fn public_history_reads_verify_result_and_use_attempt_snapshot() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (completed, _) =
        seed_source(&pool, TerminalSource::Completed, TaskOrigin::Plain, None).await;
    let raw = broker
        .get_raw_result_record(completed, None)
        .await
        .unwrap()
        .expect_found();
    assert_eq!(raw.task_id, completed);
    assert_eq!(raw.task_name, "p8.rerun");
    assert_eq!(raw.status, TaskStatus::Completed);
    assert_eq!(
        envelope_value(&raw),
        Some(serde_json::json!({"__h_task_result__": true, "ok": {"value": 7}, "err": null}))
    );
    let info = broker
        .get_task_info_with_attempts(completed, true, true, true)
        .await
        .unwrap()
        .expect_found();
    assert_eq!(info.status, TaskStatus::Completed);
    assert_eq!(
        info.execution,
        crate::core::ExecutionClass::NotKeptInHistory
    );
    let attempts = info.attempts.unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].task_id, completed);
    assert_eq!(attempts[0].attempt, 1);
    assert_eq!(attempts[0].worker_hostname.as_deref(), Some("p8-host"));

    let (failed, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    let failed_raw = broker
        .get_raw_result_record(failed, None)
        .await
        .unwrap()
        .expect_found();
    assert_eq!(failed_raw.status, TaskStatus::Failed);
    let expected_error = TaskError::built_in(OperationalCode::TaskException, "p8 terminal source");
    let expected_error_envelope =
        serde_json::to_value(TaskResult::<serde_json::Value>::Err(expected_error.clone())).unwrap();
    assert_eq!(
        envelope_value(&failed_raw),
        Some(expected_error_envelope.clone())
    );

    let (expired, _) = seed_source(&pool, TerminalSource::Expired, TaskOrigin::Plain, None).await;
    let expired_raw = broker
        .get_raw_result_record(expired, None)
        .await
        .unwrap()
        .expect_found();
    assert_eq!(expired_raw.status, TaskStatus::Expired);
    assert_eq!(envelope_value(&expired_raw), Some(expected_error_envelope));

    let (cancelled, _) =
        seed_source(&pool, TerminalSource::Cancelled, TaskOrigin::Plain, None).await;
    let cancelled_raw = broker
        .get_raw_result_record(cancelled, None)
        .await
        .unwrap()
        .expect_found();
    assert_eq!(cancelled_raw.status, TaskStatus::Cancelled);
    assert!(cancelled_raw.raw_result.is_none());
    assert!(broker
        .get_raw_result_record(Uuid::new_v4(), None)
        .await
        .unwrap()
        .is_absent());

    sql::query(
        "UPDATE horsies_task_history SET result_digest = decode(repeat('00', 32), 'hex')
         WHERE task_id = $1",
    )
    .bind(completed)
    .execute(&pool)
    .await
    .unwrap();
    let history_info_error = broker
        .get_task_info_with_attempts(completed, true, false, true)
        .await
        .unwrap_err();
    assert_eq!(
        history_info_error.code(),
        crate::DatabaseErrorCode::InvalidJsonPayload
    );
    let raw_error = broker
        .get_raw_result_record(completed, None)
        .await
        .unwrap_err();
    assert_eq!(
        raw_error.code(),
        crate::DatabaseErrorCode::InvalidJsonPayload
    );

    let non_object = b"[]".to_vec();
    sql::query(
        "UPDATE horsies_task_history
         SET result_payload = $2, result_digest = sha256($2)
         WHERE task_id = $1",
    )
    .bind(completed)
    .bind(&non_object)
    .execute(&pool)
    .await
    .unwrap();
    let shape_error = broker
        .get_raw_result_record(completed, None)
        .await
        .unwrap_err();
    assert_eq!(
        shape_error.code(),
        crate::DatabaseErrorCode::InvalidJsonPayload
    );

    // The baseline stores no result content type: format version 1 implies
    // it, so a stored content type cannot disagree with the version.

    let attempt_payload: Vec<u8> =
        sql::query_scalar("SELECT attempt_snapshot FROM horsies_task_history WHERE task_id = $1")
            .bind(failed)
            .fetch_one(&pool)
            .await
            .unwrap();
    let mut attempt_rows: serde_json::Value = serde_json::from_slice(&attempt_payload).unwrap();
    // Archive version 2: the outcome of the first attempt of `[attempts, open]`.
    attempt_rows[0][0][1] = serde_json::json!("FOREIGN_OUTCOME");
    let corrupt_attempt_payload = serde_json::to_vec(&attempt_rows).unwrap();
    sql::query(
        "UPDATE horsies_task_history
         SET attempt_snapshot = $2, attempt_snapshot_digest = sha256($2)
         WHERE task_id = $1",
    )
    .bind(failed)
    .bind(&corrupt_attempt_payload)
    .execute(&pool)
    .await
    .unwrap();
    let attempt_error = broker
        .get_task_info_with_attempts(failed, false, false, true)
        .await
        .unwrap_err();
    // Python's code: only a stored result that fails its check is
    // INVALID_JSON_PAYLOAD; an attempt snapshot that does not decode is
    // TASK_INFO_QUERY_FAILED, not retryable.
    assert_eq!(
        attempt_error.code(),
        crate::DatabaseErrorCode::TaskInfoQueryFailed
    );
    assert!(!attempt_error.retryable());

    cleanup(&pool, &[completed, failed, expired, cancelled], &[]).await;

    // A detail reader removed out of band refuses the history read
    // (SQLSTATE 42883, TASK_INFO_QUERY_FAILED); the next publication of the
    // readers makes the read answer again.
    sql::query("DROP FUNCTION horsies_task_detail_staged(uuid)")
        .execute(&pool)
        .await
        .unwrap();
    let refused = broker
        .get_raw_result_record(Uuid::new_v4(), None)
        .await
        .expect_err("a removed detail reader refuses the history read");
    assert_eq!(
        refused.code(),
        crate::DatabaseErrorCode::TaskInfoQueryFailed
    );
    assert!(!refused.retryable());
    assert!(refused.message().contains("42883"), "{}", refused.message());
    let mut publication = pool.begin().await.unwrap();
    StagedLoaderPublisher
        .republish(&mut publication)
        .await
        .unwrap();
    publication.commit().await.unwrap();
    assert!(broker
        .get_raw_result_record(Uuid::new_v4(), None)
        .await
        .unwrap()
        .is_absent());
}

#[tokio::test]
async fn provenance_table_is_exhaustive_over_the_live_schema() {
    let pool = crate::test_support::migrated_pool().await;
    let actual: std::collections::BTreeSet<String> = sql::query_scalar(
        "SELECT column_name FROM information_schema.columns
         WHERE table_schema = 'public' AND table_name = 'horsies_tasks'",
    )
    .fetch_all(&pool)
    .await
    .unwrap()
    .into_iter()
    // This raw-migration column belongs only to the database-owned terminal
    // move. Python's canonical model and provenance table intentionally do
    // not treat it as enqueue-visible.
    .filter(|column| column != "terminalization_kind")
    .collect();
    let classified: std::collections::BTreeSet<String> = RERUN_FIELD_PROVENANCE
        .iter()
        .map(|(field, _)| (*field).to_owned())
        .collect();
    assert_eq!(classified, actual);
}

#[test]
fn public_facade_exports_the_complete_typed_surface() {
    let command = crate::RerunCommand::new(Uuid::nil(), None, None);
    assert_eq!(command.source_task_id(), Uuid::nil());
    let _: crate::RerunOutcome = crate::RerunOutcome::SourceLive {
        source_task_id: Uuid::nil(),
    };
    let _: crate::NotEligibleReason = crate::NotEligibleReason::CompletedSource;
    let _: crate::NotEligibleReason = crate::NotEligibleReason::NotAPlainTask;
    let _: Option<crate::RawResultRecord> = None;

    fn exhaustive(outcome: &crate::RerunOutcome) {
        match outcome {
            crate::RerunOutcome::Enqueued { .. }
            | crate::RerunOutcome::SourceLive { .. }
            | crate::RerunOutcome::SourceAbsent { .. }
            | crate::RerunOutcome::SourceCorrupt { .. }
            | crate::RerunOutcome::NotEligible { .. }
            | crate::RerunOutcome::InputUnavailable { .. }
            | crate::RerunOutcome::InputCorrupt { .. }
            | crate::RerunOutcome::KeyConflict { .. }
            | crate::RerunOutcome::KeyReplay { .. } => {}
        }
    }
    exhaustive(&crate::RerunOutcome::SourceLive {
        source_task_id: Uuid::nil(),
    });
}

/// A handle of another client family is refused before the rerun reads or
/// writes anything: no new task row and no key reservation.
#[tokio::test]
async fn a_handle_of_another_client_family_reruns_nothing() {
    use crate::broker::client_family::{ClientFamily, RecordedFamily};

    let pool = crate::test_support::migrated_pool().await;
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Python);
    let before: (i64, i64) = sql::query_as(
        "SELECT (SELECT count(*) FROM horsies_tasks),
                (SELECT count(*) FROM horsies_key_reservations)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let refused = broker
        .rerun_task(
            RerunCommand::new(source, None, Some("family-refused".to_owned())),
            policy(SOURCE_CLASS, true),
            &RegisteredTaskCodes::NONE,
        )
        .await
        .expect_err("a handle of another family must not rerun");
    assert!(matches!(
        refused,
        RerunError::ClientFamilyMismatch {
            stored: RecordedFamily::Recorded(ClientFamily::Rust),
            own: ClientFamily::Python,
        }
    ));
    let after: (i64, i64) = sql::query_as(
        "SELECT (SELECT count(*) FROM horsies_tasks),
                (SELECT count(*) FROM horsies_key_reservations)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(after, before);
    cleanup(&pool, &[source], &[]).await;
}

/// The prepared write of a rerun, from its read on `transaction`.
async fn prepared_write(
    transaction: &mut crate::db::Transaction<'_>,
    command: &RerunCommand,
    policy: &RerunEnqueuePolicy,
) -> super::steps::RerunWrite {
    use super::caller::CallerTransaction;
    use super::steps::{prepare_rerun_write, rerun_read, RerunPreparation};

    let read = rerun_read(command, policy);
    let row = super::caller::OwnTransaction::new(transaction, crate::test_support::test_deadline())
        .query_one(&read)
        .await
        .unwrap();
    match prepare_rerun_write(
        &read,
        &row,
        command,
        policy,
        &RegisteredTaskCodes::NONE,
        ClientFamily::Rust,
        Utc::now(),
    )
    .unwrap()
    {
        RerunPreparation::Write(write) => write,
        other => panic!("expected a write, got {other:?}"),
    }
}

/// The same prepared rerun write run twice in one transaction gives one
/// task: the second run answers `SAME_COMMAND`, which is the enqueued rerun.
#[tokio::test]
async fn the_same_prepared_rerun_write_run_twice_gives_one_task() {
    use super::caller::CallerTransaction;
    use super::steps::{decode_rerun_write, RerunWriteOutcome};

    let pool = crate::test_support::migrated_pool().await;
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    let core = core_pool_for_test_url(pool.url());
    let mut connection = core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut transaction = connection
        .begin(
            IsolationLevel::ServerDefault,
            crate::test_support::test_deadline(),
        )
        .await
        .unwrap();
    let command = RerunCommand::new(source, None, None);
    let policy = policy(SOURCE_CLASS, true);
    let write = prepared_write(&mut transaction, &command, &policy).await;
    for _ in 0..2 {
        let row = super::caller::OwnTransaction::new(
            &mut transaction,
            crate::test_support::test_deadline(),
        )
        .query_one(write.statement())
        .await
        .unwrap();
        assert!(matches!(
            decode_rerun_write(&write, &row).unwrap(),
            RerunWriteOutcome::Enqueued { new_task_id, .. } if new_task_id == write.new_task_id()
        ));
    }
    let deadline = crate::test_support::test_deadline();
    transaction.commit(deadline).await.unwrap();
    drop(connection);
    let tasks: i64 = sql::query_scalar("SELECT count(*) FROM horsies_tasks WHERE id = $1")
        .bind(write.new_task_id())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(tasks, 1);
    core.close();
    cleanup(&pool, &[source, write.new_task_id()], &[]).await;
}

/// A keyed rerun that the caller's transaction rolls back leaves no task and
/// no key reservation.
#[tokio::test]
async fn a_rerun_rolls_back_with_the_callers_transaction() {
    use super::caller::CallerTransaction;
    use super::steps::{decode_rerun_write, RerunWriteOutcome};

    let pool = crate::test_support::migrated_pool().await;
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    let core = core_pool_for_test_url(pool.url());
    let mut connection = core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut transaction = connection
        .begin(
            IsolationLevel::ServerDefault,
            crate::test_support::test_deadline(),
        )
        .await
        .unwrap();
    let command = RerunCommand::new(source, None, Some("p8-rollback-key".to_owned()));
    let policy = policy(SOURCE_CLASS, true);
    let write = prepared_write(&mut transaction, &command, &policy).await;
    let row =
        super::caller::OwnTransaction::new(&mut transaction, crate::test_support::test_deadline())
            .query_one(write.statement())
            .await
            .unwrap();
    assert!(matches!(
        decode_rerun_write(&write, &row).unwrap(),
        RerunWriteOutcome::Enqueued { .. }
    ));
    let deadline = crate::test_support::test_deadline();
    assert!(rolled_back(&transaction.rollback(deadline).await));
    drop(connection);
    let (tasks, reservations): (i64, i64) = sql::query_as(
        "SELECT (SELECT count(*) FROM horsies_tasks WHERE id = $1),
                (SELECT count(*) FROM horsies_key_reservations WHERE task_id = $1)",
    )
    .bind(write.new_task_id())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((tasks, reservations), (0, 0));
    core.close();
    cleanup(&pool, &[source], &[]).await;
}

/// The core's own transaction: a missing function is 42883, a missing table
/// 42P01, and a row that does not decode is no server reply.
#[tokio::test]
async fn own_transaction_driver_errors_are_classified_by_sqlstate() {
    use super::caller::{CallerTransaction, OwnTransaction};
    use super::{CallerColumn, CallerStatement, CallerType, SqlStateCode, SqlStateOf};
    use crate::db::TypedStatement;

    static COLUMNS: [CallerColumn; 1] = [CallerColumn {
        name: "value",
        value_type: CallerType::Int4,
    }];
    static MISSING_FUNCTION: TypedStatement = TypedStatement::new(
        "missing_function",
        "SELECT horsies_no_such_function() AS value",
        &[],
    );
    static MISSING_TABLE: TypedStatement = TypedStatement::new(
        "missing_table",
        "SELECT count(*)::int4 AS value FROM horsies_no_such_table",
        &[],
    );
    static WRONG_COLUMN_TYPE: TypedStatement =
        TypedStatement::new("wrong_column_type", "SELECT 'text'::text AS value", &[]);
    let database = |text: &str| SqlStateOf::Database(SqlStateCode::parse(text).unwrap());

    let pool = crate::test_support::migrated_pool().await;
    let core = core_pool_for_test_url(pool.url());
    let cases = [
        (&MISSING_FUNCTION, database("42883")),
        (&MISSING_TABLE, database("42P01")),
        (&WRONG_COLUMN_TYPE, SqlStateOf::NotADatabaseError),
    ];
    for (statement, expected) in cases {
        let mut connection = core.checkout(CheckoutClass::Batch).await.unwrap();
        let mut transaction = connection
            .begin(
                IsolationLevel::ServerDefault,
                crate::test_support::test_deadline(),
            )
            .await
            .unwrap();
        let caller_statement = CallerStatement::new(statement, Vec::new(), &COLUMNS).unwrap();
        let error = OwnTransaction::new(&mut transaction, crate::test_support::test_deadline())
            .query_one(&caller_statement)
            .await
            .expect_err("the statement must fail");
        assert_eq!(
            <OwnTransaction<'_, '_> as CallerTransaction>::sql_state(&error),
            expected,
            "{}",
            statement.name()
        );
        drop(transaction);
        drop(connection);
    }
    core.close();
}

/// A rerun in the handle's own transaction whose write meets the send
/// function that an advance dropped is `ReleaseLineAdvanced`: the
/// transaction is discarded and one read of the line, within the deadline of
/// the rerun, finds the database past this build's line. Nothing committed.
#[tokio::test]
async fn a_rerun_that_meets_a_dropped_function_after_the_advance_is_release_line_advanced() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    crate::test_support::begin_advance_past_this_build(&pool).await;
    sql::raw_sql("ALTER FUNCTION horsies_enqueue_task RENAME TO horsies_enqueue_task_of_next_line")
        .execute(&pool)
        .await
        .expect("drop this build's signature, as an advance migration would");

    let refused = broker
        .rerun_task(
            RerunCommand::new(source, None, None),
            policy(SOURCE_CLASS, true),
            &RegisteredTaskCodes::NONE,
        )
        .await
        .expect_err("the send function is gone");

    let RerunError::ReleaseLineAdvanced {
        past,
        own_line: own,
        cause,
    } = &refused
    else {
        panic!("expected ReleaseLineAdvanced, got {refused:?}");
    };
    assert_eq!(*own, crate::broker::release_line::RELEASE_LINE);
    assert_eq!(
        *past,
        crate::broker::release_line::PastLine::Superseded {
            to_line: crate::broker::release_line::ReleaseLine::from_stored(own.as_sql() + 1)
                .expect("the next line"),
        }
    );
    assert!(
        crate::broker::release_line::names_a_missing_object(cause),
        "{cause}"
    );
    let reruns: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies_tasks WHERE rerun_of_task_id = $1")
            .bind(source)
            .fetch_one(&pool)
            .await
            .expect("count the reruns of the source");
    assert_eq!(reruns, 0);
}

/// A rerun whose write meets a missing send function while the database is
/// settled at this build's line keeps the server's refusal.
#[tokio::test]
async fn a_rerun_that_meets_a_dropped_function_with_no_advance_keeps_the_refusal() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let (source, _) = seed_source(&pool, TerminalSource::Failed, TaskOrigin::Plain, None).await;
    sql::raw_sql("ALTER FUNCTION horsies_enqueue_task RENAME TO horsies_enqueue_task_elsewhere")
        .execute(&pool)
        .await
        .expect("drop the send function");

    let refused = broker
        .rerun_task(
            RerunCommand::new(source, None, None),
            policy(SOURCE_CLASS, true),
            &RegisteredTaskCodes::NONE,
        )
        .await
        .expect_err("the send function is gone");

    let RerunError::Statement(StatementFailure::StatementRefused { cause, .. }) = &refused else {
        panic!("expected a refused statement, got {refused:?}");
    };
    assert_eq!(cause.server_error().code().code(), "42883");
}

/// The mint failure of the plain rerun is the send's `ValidationFailed`: a
/// refusal by a check of the core, with the rule's text, the text of the
/// rerun in the caller's transaction for the same failure.
#[test]
fn a_mint_failure_of_the_plain_rerun_is_validation_failed() {
    let refused = crate::core::history::identity::uuid7::Uuid7Error::ClockOutOfRange;
    let error = RerunError::of_mint_refused(&refused);
    let in_caller_transaction: super::RerunInError<std::io::Error> =
        super::RerunInError::of_mint_refused(&refused);
    let rule = "task identity mint failed: millisecond clock is outside the 48-bit range";
    match (&error, &in_caller_transaction) {
        (
            RerunError::ValidationFailed { message, cause },
            super::RerunInError::ValidationFailed {
                message: in_message,
                cause: in_cause,
            },
        ) => {
            assert_eq!(message, rule);
            assert_eq!(in_message, rule);
            assert_eq!(*cause, crate::broker::BrokerRefusalCause::Check);
            assert_eq!(in_cause, cause);
        }
        other => panic!("expected ValidationFailed from both reruns, got {other:?}"),
    }
    assert_eq!(
        error.to_string(),
        format!("the rerun was refused before its write: {rule}")
    );
}
